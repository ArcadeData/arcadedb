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
package com.arcadedb.server.http;

import com.arcadedb.network.HttpClientLifecycle;
import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.remote.RemoteDatabase;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static com.arcadedb.server.http.HttpSessionManager.ARCADEDB_SESSION_ID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end lifecycle of an HTTP transaction session over {@code /begin}, {@code /commit} and {@code /rollback}, a session id
 * sent to another database than its own, and the transaction-control statements sent as a command outside any session.
 */
class HttpTransactionSessionIT {
  // Regression: #10164 /commit of an unknown session answered 204
  /**
   * Regression test for GitHub issue #10164: {@code POST /api/v1/commit} naming a session the server does not hold
   * answered 204, the same answer as a real commit, although nothing was committed. It now answers 404, like any other
   * call on that session, while a retried commit of a session that DID commit stays an idempotent 204 (issue #5026).
   */
  @Nested
  class CommitUnknownSession extends BaseGraphServerTest {
    private static final String DATABASE_NAME = "graph";

    private String baseUrl(final int serverIndex) {
      return "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1";
    }

    private static String basicAuth(final String user, final String password) {
      return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes());
    }

    private static String rootAuth() {
      return basicAuth("root", DEFAULT_PASSWORD_FOR_TESTS);
    }

    private String begin(final int serverIndex, final String auth) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl(serverIndex) + "/begin/" + DATABASE_NAME).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization", auth);
      connection.connect();
      try {
        readResponse(connection);
        assertThat(connection.getResponseCode()).isEqualTo(204);
        return connection.getHeaderField(HttpSessionManager.ARCADEDB_SESSION_ID).trim();
      } finally {
        connection.disconnect();
      }
    }

    private int insert(final int serverIndex, final String auth, final String sessionId, final String name) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl(serverIndex) + "/command/" + DATABASE_NAME).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization", auth);
      connection.setRequestProperty(HttpSessionManager.ARCADEDB_SESSION_ID, sessionId);
      formatPayload(connection, "sql", "INSERT INTO Person SET name = '" + name + "'", null, new HashMap<>());
      connection.connect();
      try {
        final int code = connection.getResponseCode();
        if (code == 200)
          readResponse(connection);
        else
          readError(connection);
        return code;
      } finally {
        connection.disconnect();
      }
    }

    /** Answers the status code, and the error body into {@code error[0]} when there is one. */
    private int post(final int serverIndex, final String verb, final String auth, final String sessionId, final String[] error)
        throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl(serverIndex) + "/" + verb + "/" + DATABASE_NAME).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization", auth);
      if (sessionId != null)
        connection.setRequestProperty(HttpSessionManager.ARCADEDB_SESSION_ID, sessionId);
      connection.connect();
      try {
        final int code = connection.getResponseCode();
        if (code >= 400) {
          final String body = readError(connection);
          if (error != null)
            error[0] = body;
        } else
          readResponse(connection);
        return code;
      } finally {
        connection.disconnect();
      }
    }

    private int post(final int serverIndex, final String verb, final String auth, final String sessionId) throws Exception {
      return post(serverIndex, verb, auth, sessionId, null);
    }

    private String terminateTransaction(final int serverIndex, final String sessionId) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl(serverIndex) + "/server").openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization", rootAuth());
      formatPayload(connection, new JSONObject().put("command", "terminate transaction " + sessionId));
      connection.connect();
      try {
        assertThat(connection.getResponseCode()).isEqualTo(200);
        return new JSONObject(readResponse(connection)).getJSONObject("result").getString("status");
      } finally {
        connection.disconnect();
      }
    }

    private long countPersons(final int serverIndex, final String name) {
      final Database db = getServerDatabase(serverIndex, DATABASE_NAME);
      return db.query("sql", "SELECT count(*) AS c FROM Person WHERE name = ?", name).next().<Long>getProperty("c");
    }

    @Test
    void commitOfATerminatedTransactionAnswers404() throws Exception {
      testEachServer(serverIndex -> {
        final String sessionId = begin(serverIndex, rootAuth());
        assertThat(insert(serverIndex, rootAuth(), sessionId, "terminated10164")).isEqualTo(200);

        assertThat(terminateTransaction(serverIndex, sessionId)).isEqualTo("terminated");

        final String[] error = new String[1];
        assertThat(post(serverIndex, "commit", rootAuth(), sessionId, error)).as("commit of a terminated transaction").isEqualTo(404);
        assertThat(error[0]).contains("not found or expired");
        assertThat(countPersons(serverIndex, "terminated10164")).as("the insert was rolled back by the terminate").isZero();

        // Rollback answering 204 stays: the outcome the caller asked for holds
        assertThat(post(serverIndex, "rollback", rootAuth(), sessionId)).isEqualTo(204);
      });
    }

    @Test
    void commitOfASessionTheServerNeverIssuedAnswers404() throws Exception {
      testEachServer(serverIndex -> {
        final String[] error = new String[1];
        assertThat(post(serverIndex, "commit", rootAuth(), "AS-nonexistent", error)).isEqualTo(404);
        assertThat(error[0]).contains("not found or expired");
      });
    }

    @Test
    void commitAfterRollbackAnswers404() throws Exception {
      testEachServer(serverIndex -> {
        final String sessionId = begin(serverIndex, rootAuth());
        assertThat(insert(serverIndex, rootAuth(), sessionId, "rolledback10164")).isEqualTo(200);
        assertThat(post(serverIndex, "rollback", rootAuth(), sessionId)).isEqualTo(204);

        assertThat(post(serverIndex, "commit", rootAuth(), sessionId)).as("commit of a rolled-back transaction").isEqualTo(404);
        assertThat(countPersons(serverIndex, "rolledback10164")).isZero();
      });
    }

    @Test
    void commitOfAnExpiredSessionAnswers404() throws Exception {
      testEachServer(serverIndex -> {
        final String sessionId = begin(serverIndex, rootAuth());
        assertThat(insert(serverIndex, rootAuth(), sessionId, "expired10164")).isEqualTo(200);

        // What the idle sweep does to a session past its timeout: roll it back and forget it
        final HttpSessionManager manager = getServer(serverIndex).getHttpServer().getSessionManager();
        manager.removeSession(sessionId).cancel();

        assertThat(post(serverIndex, "commit", rootAuth(), sessionId)).as("commit of an expired session").isEqualTo(404);
        assertThat(countPersons(serverIndex, "expired10164")).isZero();
      });
    }

    @Test
    void retriedCommitOfACommittedSessionStays204() throws Exception {
      testEachServer(serverIndex -> {
        final String sessionId = begin(serverIndex, rootAuth());
        assertThat(insert(serverIndex, rootAuth(), sessionId, "committed10164")).isEqualTo(200);
        assertThat(post(serverIndex, "commit", rootAuth(), sessionId)).isEqualTo(204);

        // The first answer may have been lost on the way back: the retry must not tell the client its work is gone
        assertThat(post(serverIndex, "commit", rootAuth(), sessionId)).as("retried commit").isEqualTo(204);
        assertThat(countPersons(serverIndex, "committed10164")).isEqualTo(1L);
      });
    }

    @Test
    void retryOfAFailedCommitAnswers404() throws Exception {
      testEachServer(serverIndex -> {
        final Database database = getServerDatabase(serverIndex, DATABASE_NAME);
        if (!database.getSchema().existsType("Unique10164")) {
          database.getSchema().createDocumentType("Unique10164").createProperty("k", Type.INTEGER);
          database.getSchema().getType("Unique10164").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "k");
        }
        database.transaction(() -> database.newDocument("Unique10164").set("k", serverIndex).save());

        final String sessionId = begin(serverIndex, rootAuth());
        final HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl(serverIndex) + "/command/" + DATABASE_NAME).openConnection();
        connection.setRequestMethod("POST");
        connection.setRequestProperty("Authorization", rootAuth());
        connection.setRequestProperty(HttpSessionManager.ARCADEDB_SESSION_ID, sessionId);
        formatPayload(connection, "sql", "INSERT INTO Unique10164 SET k = " + serverIndex, null, new HashMap<>());
        connection.connect();
        try {
          // The unique key is checked when the transaction commits, so the insert itself may be accepted
          if (connection.getResponseCode() == 200)
            readResponse(connection);
          else
            readError(connection);
        } finally {
          connection.disconnect();
        }

        final int first = post(serverIndex, "commit", rootAuth(), sessionId);
        assertThat(first).as("the commit breaks the unique key, or the session was already refused").isGreaterThanOrEqualTo(400);

        // A failed commit is not remembered as one: its retry must not answer 204
        assertThat(post(serverIndex, "commit", rootAuth(), sessionId)).as("retry of a failed commit").isEqualTo(404);
      });
    }

    @Test
    void anotherUserCannotLearnACommittedSessionByRetryingIt() throws Exception {
      testEachServer(serverIndex -> {
        getServer(serverIndex).getSecurity().createUser("other10164", "other10164pwd");
        try {
          final String sessionId = begin(serverIndex, rootAuth());
          assertThat(post(serverIndex, "commit", rootAuth(), sessionId)).isEqualTo(204);

          // The committed-session memory is owner-gated like the sessions themselves
          assertThat(post(serverIndex, "commit", basicAuth("other10164", "other10164pwd"), sessionId)).isEqualTo(404);
        } finally {
          getServer(serverIndex).getSecurity().dropUser("other10164");
        }
      });
    }

    @Test
    void commitWithoutASessionStays204() throws Exception {
      testEachServer(serverIndex -> assertThat(post(serverIndex, "commit", rootAuth(), null)).isEqualTo(204));
    }
  }

  // Regression: #10171 a /commit retry racing the first commit answered 404
  /**
   * Issue #10171: a {@code /commit} retry that arrives while the first commit of the same session is still running waits for the
   * session lock, then finds the session ended. It answered 404 although the first commit succeeded; a retry arriving after the
   * first commit ended already answered 204 (issue #10164). Both now answer the same.
   * <p>
   * The first commit is played by the test holding the session lock and doing what {@code PostCommitHandler} does once the
   * commit succeeded - remember it, then end the session - only after the retry is known to be waiting for the lock, so the retry
   * cannot take the after-the-commit path by arriving late.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ConcurrentCommitRetry extends BaseGraphServerTest {
    private static final String DATABASE_NAME = "graph";

    private String baseUrl(final int serverIndex) {
      return "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1";
    }

    private static String rootAuth() {
      return "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes());
    }

    private String begin(final int serverIndex) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl(serverIndex) + "/begin/" + DATABASE_NAME).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization", rootAuth());
      connection.connect();
      try {
        readResponse(connection);
        assertThat(connection.getResponseCode()).isEqualTo(204);
        return connection.getHeaderField(HttpSessionManager.ARCADEDB_SESSION_ID).trim();
      } finally {
        connection.disconnect();
      }
    }

    private int commit(final int serverIndex, final String sessionId) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl(serverIndex) + "/commit/" + DATABASE_NAME).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization", rootAuth());
      connection.setRequestProperty(HttpSessionManager.ARCADEDB_SESSION_ID, sessionId);
      connection.connect();
      try {
        final int code = connection.getResponseCode();
        if (code >= 400)
          readError(connection);
        else
          readResponse(connection);
        return code;
      } finally {
        connection.disconnect();
      }
    }

    /**
     * Holds the session lock as a running first request does, sends the retry, and once the retry waits for the lock ends the
     * session, remembering it as committed when {@code committed} is true.
     *
     * @return the status the retry was answered
     */
    private int retryWhileTheFirstRequestEndsTheSession(final int serverIndex, final boolean committed) throws Exception {
      final String sessionId = begin(serverIndex);
      final HttpSessionManager manager = getServer(serverIndex).getHttpServer().getSessionManager();
      final HttpSession session = manager.getSessionById(null, sessionId);
      assertThat(session).isNotNull();

      final CompletableFuture<Integer>[] retry = new CompletableFuture[1];
      session.execute(session.user, () -> {
        retry[0] = CompletableFuture.supplyAsync(() -> {
          try {
            return commit(serverIndex, sessionId);
          } catch (final Exception e) {
            throw new RuntimeException(e);
          }
        });
        await().atMost(10, TimeUnit.SECONDS).until(session::hasWaitingRequests);

        if (committed)
          manager.recordCommitted(session.id, session.user);
        manager.removeSession(session.id);
        return null;
      }, false, true);
      // What the first request leaves behind is no business of the retry
      session.cancel();

      return retry[0].get(30, TimeUnit.SECONDS);
    }

    @Test
    void aRetryWaitingOnTheFirstCommitAnswers204() throws Exception {
      testEachServer(serverIndex -> assertThat(retryWhileTheFirstRequestEndsTheSession(serverIndex, true)).isEqualTo(204));
    }

    @Test
    void aCommitWaitingOnARequestThatEndedTheSessionWithoutCommittingAnswers404() throws Exception {
      testEachServer(serverIndex -> assertThat(retryWhileTheFirstRequestEndsTheSession(serverIndex, false)).isEqualTo(404));
    }
  }

  // Regression: #5026 /commit and /rollback left the session resolvable
  /**
   * End-to-end regression tests for GitHub issue #5026 (server audit, HTTP transaction-session lifecycle).
   *
   * <p>Defect 1: REST {@code /commit} and {@code /rollback} must remove the server-side session so a stale
   * session id is no longer resolvable - a follow-up write must be rejected instead of silently auto-committing,
   * and a retried commit/rollback must be idempotent (HTTP 204, never 500).
   *
   * <p>Defect 3: dropping (or changing the password of) a user must invalidate that principal's live HTTP
   * transaction sessions, so a recreated same-name principal cannot adopt the prior principal's open session.
   *
   * @see <a href="https://github.com/ArcadeData/arcadedb/issues/5026">GitHub Issue #5026</a>
   */
  @Nested
  class TransactionSessionLifecycle extends BaseGraphServerTest {
    private static final String DATABASE_NAME = "graph";

    private String baseUrl(final int serverIndex) {
      return "http://127.0.0.1:" + getServerHttpPort(serverIndex) + "/api/v1";
    }

    private static String rootAuth() {
      return "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes());
    }

    private String beginSession(final int serverIndex, final String auth) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl(serverIndex) + "/begin/" + DATABASE_NAME).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization", auth);
      connection.connect();
      try {
        readResponse(connection);
        assertThat(connection.getResponseCode()).isEqualTo(204);
        final String sessionId = connection.getHeaderField(HttpSessionManager.ARCADEDB_SESSION_ID).trim();
        assertThat(sessionId).isNotNull();
        return sessionId;
      } finally {
        connection.disconnect();
      }
    }

    private int insert(final int serverIndex, final String auth, final String sessionId, final String name) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl(serverIndex) + "/command/" + DATABASE_NAME).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization", auth);
      if (sessionId != null)
        connection.setRequestProperty(HttpSessionManager.ARCADEDB_SESSION_ID, sessionId);
      formatPayload(connection, "sql", "INSERT INTO Person SET name = '" + name + "'", null, new HashMap<>());
      connection.connect();
      try {
        final int code = connection.getResponseCode();
        if (code == 200)
          readResponse(connection);
        else
          readError(connection);
        return code;
      } finally {
        connection.disconnect();
      }
    }

    private int post(final int serverIndex, final String verb, final String auth, final String sessionId) throws Exception {
      final HttpURLConnection connection = (HttpURLConnection) new URL(baseUrl(serverIndex) + "/" + verb + "/" + DATABASE_NAME).openConnection();
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization", auth);
      if (sessionId != null)
        connection.setRequestProperty(HttpSessionManager.ARCADEDB_SESSION_ID, sessionId);
      connection.connect();
      try {
        final int code = connection.getResponseCode();
        if (code >= 400)
          readError(connection);
        else
          readResponse(connection);
        return code;
      } finally {
        connection.disconnect();
      }
    }

    // Returns the HTTP status code of a GET /query, capturing the response body into out[0] on success.
    private int getQuery(final int serverIndex, final String auth, final String sessionId, final String sql, final String[] out)
        throws Exception {
      final String encoded = URLEncoder.encode(sql, StandardCharsets.UTF_8).replace("+", "%20");
      final HttpURLConnection connection = (HttpURLConnection) new URL(
          baseUrl(serverIndex) + "/query/" + DATABASE_NAME + "/sql/" + encoded).openConnection();
      connection.setRequestMethod("GET");
      connection.setRequestProperty("Authorization", auth);
      if (sessionId != null)
        connection.setRequestProperty(HttpSessionManager.ARCADEDB_SESSION_ID, sessionId);
      connection.connect();
      try {
        final int code = connection.getResponseCode();
        if (code == 200)
          out[0] = readResponse(connection);
        else
          readError(connection);
        return code;
      } finally {
        connection.disconnect();
      }
    }

    private long countPersons(final int serverIndex, final String name) {
      final Database db = getServerDatabase(serverIndex, DATABASE_NAME);
      return db.query("sql", "SELECT count(*) AS c FROM Person WHERE name = ?", name).next().<Long>getProperty("c");
    }

    @Test
    void commitRemovesSessionAndRejectsStaleWrite() throws Exception {
      testEachServer(serverIndex -> {
        final String auth = rootAuth();
        final String sessionId = beginSession(serverIndex, auth);

        assertThat(insert(serverIndex, auth, sessionId, "commit-visible")).isEqualTo(200);
        assertThat(post(serverIndex, "commit", auth, sessionId)).isEqualTo(204);

        // The committed row is durable.
        assertThat(countPersons(serverIndex, "commit-visible")).isEqualTo(1L);

        // A follow-up WRITE reusing the now-removed session id must be rejected (explicit 4xx), never silently
        // auto-committed and never a 500.
        final int staleWrite = insert(serverIndex, auth, sessionId, "must-not-persist");
        assertThat(staleWrite).as("stale-session write rejected").isEqualTo(404);
        assertThat(countPersons(serverIndex, "must-not-persist")).as("stale write must not persist").isEqualTo(0L);
      });
    }

    @Test
    void rollbackRemovesSessionAndRejectsStaleWrite() throws Exception {
      testEachServer(serverIndex -> {
        final String auth = rootAuth();
        final String sessionId = beginSession(serverIndex, auth);

        assertThat(insert(serverIndex, auth, sessionId, "rolledback")).isEqualTo(200);
        assertThat(post(serverIndex, "rollback", auth, sessionId)).isEqualTo(204);

        assertThat(countPersons(serverIndex, "rolledback")).as("rolled-back row is not durable").isEqualTo(0L);

        final int staleWrite = insert(serverIndex, auth, sessionId, "after-rollback");
        assertThat(staleWrite).as("stale-session write rejected").isEqualTo(404);
        assertThat(countPersons(serverIndex, "after-rollback")).isEqualTo(0L);
      });
    }

    @Test
    void retriedRollbackIsIdempotent() throws Exception {
      testEachServer(serverIndex -> {
        final String auth = rootAuth();
        final String sessionId = beginSession(serverIndex, auth);

        assertThat(post(serverIndex, "rollback", auth, sessionId)).isEqualTo(204);
        assertThat(post(serverIndex, "rollback", auth, sessionId)).as("retried rollback idempotent").isEqualTo(204);
      });
    }

    @Test
    void staleSessionOnReadDegradesToSessionlessRead() throws Exception {
      testEachServer(serverIndex -> {
        final String auth = rootAuth();
        final String sessionId = beginSession(serverIndex, auth);
        assertThat(insert(serverIndex, auth, sessionId, "read-degrade")).isEqualTo(200);
        assertThat(post(serverIndex, "commit", auth, sessionId)).isEqualTo(204);

        // A read (GET /query) carrying the now-removed session id must NOT 404: read-only handlers degrade to a
        // session-less request and still return the committed row (read-after-commit preserved). Writes, by
        // contrast, are rejected (asserted in commitRemovesSessionAndRejectsStaleWrite).
        final String[] body = new String[1];
        final int code = getQuery(serverIndex, auth, sessionId, "SELECT name FROM Person WHERE name = 'read-degrade'", body);
        assertThat(code).as("stale session on a read degrades to a session-less 200").isEqualTo(200);
        assertThat(body[0]).contains("read-degrade");
      });
    }

    @Test
    void commitWithAnotherUsersSessionDoesNotOrphanIt() throws Exception {
      testEachServer(serverIndex -> {
        getServer(serverIndex).getSecurity().createUser("other5026", "other5026pwd");
        final String otherAuth = "Basic " + Base64.getEncoder().encodeToString("other5026:other5026pwd".getBytes());

        // root opens a session.
        final String rootSessionId = beginSession(serverIndex, rootAuth());
        final HttpSessionManager manager = getServer(serverIndex).getHttpServer().getSessionManager();
        assertThat(manager.isSessionRegistered(rootSessionId)).isTrue();

        // A different authenticated principal tries to /commit root's session id. It must NOT evict (and orphan) root's
        // session - removal is ownership-gated - and is answered 404 like any session it does not hold (issue #10164).
        assertThat(post(serverIndex, "commit", otherAuth, rootSessionId)).isEqualTo(404);
        assertThat(manager.isSessionRegistered(rootSessionId)).as("another user's commit must not remove root's session").isTrue();

        // root can still use and then commit its own session normally.
        assertThat(insert(serverIndex, rootAuth(), rootSessionId, "owner-still-usable")).isEqualTo(200);
        assertThat(post(serverIndex, "commit", rootAuth(), rootSessionId)).isEqualTo(204);
        assertThat(manager.isSessionRegistered(rootSessionId)).isFalse();
        assertThat(countPersons(serverIndex, "owner-still-usable")).isEqualTo(1L);

        getServer(serverIndex).getSecurity().dropUser("other5026");
      });
    }

    @Test
    void droppingUserInvalidatesItsHttpSessions() throws Exception {
      testEachServer(serverIndex -> {
        getServer(serverIndex).getSecurity().createUser("sess5026", "sess5026pwd");
        final String userAuth = "Basic " + Base64.getEncoder().encodeToString("sess5026:sess5026pwd".getBytes());

        final String sessionId = beginSession(serverIndex, userAuth);
        final HttpSessionManager manager = getServer(serverIndex).getHttpServer().getSessionManager();
        assertThat(manager.getActiveSessions()).isGreaterThanOrEqualTo(1);

        // Drop the principal: its live HTTP transaction session must be invalidated.
        getServer(serverIndex).getSecurity().dropUser("sess5026");

        // A recreated same-name principal must not be able to adopt the prior principal's session id.
        getServer(serverIndex).getSecurity().createUser("sess5026", "sess5026pwd");
        final int staleWrite = insert(serverIndex, userAuth, sessionId, "adopted");
        assertThat(staleWrite).as("recreated same-name user cannot adopt prior session").isEqualTo(404);
        assertThat(countPersons(serverIndex, "adopted")).isEqualTo(0L);

        getServer(serverIndex).getSecurity().dropUser("sess5026");
      });
    }
  }

  // Regression: #12810
  // A request that carried a session id and named another database than the session was begun on attached the session's
  // transaction to that other database, and the engine refused it with an InvalidDatabaseInstanceException: a 500, and a failed command
  // that rolled the session back, so the work the client wrote before was lost. The request is refused without touching the session.
  @Nested
  class SessionOnAnotherDatabase extends BaseGraphServerTest {
    private static final String OTHER_DATABASE = "Issue12810Other";

    /**
     * The other face of the same binding: the session's own database was closed and opened again, so the URL names the right
     * database but another instance of it. The session's transaction can run nowhere any more: the session is ended on the first
     * request that finds it, which is answered as one naming an id that no longer resolves, a {@code /rollback} with 204.
     */
    @Test
    void aSessionWhoseDatabaseWasClosedIsEndedAndItsRollbackAnswered() throws Exception {
      createOtherDatabase();
      try {
        final String session = beginAndWriteOnOtherDatabaseThenReopenIt();

        final HttpResponse<String> rollback = post("/api/v1/rollback/" + OTHER_DATABASE, "", session);
        assertThat(rollback.statusCode()).as("body=%s", rollback.body()).isEqualTo(204);
        assertThat(getServer(0).getHttpServer().getSessionManager().hasSessionOnDatabase(OTHER_DATABASE)).isFalse();
        assertThat(count(OTHER_DATABASE)).isEqualTo(0);
      } finally {
        dropOtherDatabase();
      }
    }

    @Test
    void aSessionWhoseDatabaseWasClosedRefusesACommandAndACommit() throws Exception {
      createOtherDatabase();
      try {
        String session = beginAndWriteOnOtherDatabaseThenReopenIt();

        // a write is refused as for any id that no longer resolves, never run outside the transaction the client believes it is in
        final HttpResponse<String> command = sql(OTHER_DATABASE, "INSERT INTO Issue12810 SET v = 2", session);
        assertThat(command.statusCode()).as("body=%s", command.body()).isEqualTo(404);
        assertThat(command.body()).doesNotContain("InvalidDatabaseInstanceException");
        assertThat(getServer(0).getHttpServer().getSessionManager().hasSessionOnDatabase(OTHER_DATABASE)).isFalse();

        // and a commit is told that nothing was committed
        session = beginAndWriteOnOtherDatabaseThenReopenIt();
        final HttpResponse<String> commit = post("/api/v1/commit/" + OTHER_DATABASE, "", session);
        assertThat(commit.statusCode()).as("body=%s", commit.body()).isEqualTo(404);
        assertThat(getServer(0).getHttpServer().getSessionManager().hasSessionOnDatabase(OTHER_DATABASE)).isFalse();

        assertThat(count(OTHER_DATABASE)).isEqualTo(0);
      } finally {
        dropOtherDatabase();
      }
    }

    @Test
    void aSessionNamedWithAnotherDatabaseIsRefusedAndKeepsItsWork() throws Exception {
      createOtherDatabase();
      try {
        final String database = getDatabaseName();
        assertThat(sql(database, "CREATE DOCUMENT TYPE Issue12810 IF NOT EXISTS", null).statusCode()).isEqualTo(200);

        final HttpResponse<String> begun = post("/api/v1/begin/" + database, "{}", null);
        assertThat(begun.statusCode()).isEqualTo(204);
        final String session = begun.headers().firstValue(ARCADEDB_SESSION_ID).orElseThrow();
        assertThat(sql(database, "INSERT INTO Issue12810 SET v = 1", session).statusCode()).isEqualTo(200);

        // the id of a session of one database, the URL of another
        final HttpResponse<String> wrong = sql(OTHER_DATABASE, "INSERT INTO Issue12810 SET v = 2", session);
        assertThat(wrong.statusCode()).as("body=%s", wrong.body()).isEqualTo(404);
        assertThat(wrong.body()).doesNotContain("InvalidDatabaseInstanceException");
        // the answer says what is wrong with the id, in the terms of the request
        assertThat(wrong.body()).contains("was not begun on database '" + OTHER_DATABASE + "'");
        assertThat(get("/api/v1/query/" + OTHER_DATABASE + "/sql/select%20from%20Issue12810", session).statusCode()).isEqualTo(404);
        // the routes that end a session refuse too: answered from outside the session, they would end it without committing anything
        assertThat(post("/api/v1/commit/" + OTHER_DATABASE, "", session).statusCode()).isEqualTo(404);
        assertThat(post("/api/v1/rollback/" + OTHER_DATABASE, "", session).statusCode()).isEqualTo(404);

        // the session was not touched: it still sees its own write, and it commits
        final HttpResponse<String> inside = sql(database, "SELECT count(*) AS c FROM Issue12810", session);
        assertThat(inside.statusCode()).as("body=%s", inside.body()).isEqualTo(200);
        assertThat(new JSONObject(inside.body()).getJSONArray("result").getJSONObject(0).getInt("c")).isEqualTo(1);
        assertThat(post("/api/v1/commit/" + database, "", session).statusCode()).isEqualTo(204);

        assertThat(count(database)).isEqualTo(1);
        assertThat(count(OTHER_DATABASE)).isEqualTo(0);
      } finally {
        dropOtherDatabase();
      }
    }

    private String beginAndWriteOnOtherDatabaseThenReopenIt() throws Exception {
      final HttpResponse<String> begun = post("/api/v1/begin/" + OTHER_DATABASE, "{}", null);
      assertThat(begun.statusCode()).isEqualTo(204);
      final String session = begun.headers().firstValue(ARCADEDB_SESSION_ID).orElseThrow();
      assertThat(sql(OTHER_DATABASE, "INSERT INTO Issue12810 SET v = 1", session).statusCode()).isEqualTo(200);

      assertThat(serverCommand("close database " + OTHER_DATABASE).statusCode()).isEqualTo(200);
      assertThat(serverCommand("open database " + OTHER_DATABASE).statusCode()).isEqualTo(200);
      return session;
    }

    private void createOtherDatabase() throws Exception {
      serverCommand("drop database " + OTHER_DATABASE);
      assertThat(serverCommand("create database " + OTHER_DATABASE).statusCode()).isEqualTo(200);
      assertThat(sql(OTHER_DATABASE, "CREATE DOCUMENT TYPE Issue12810 IF NOT EXISTS", null).statusCode()).isEqualTo(200);
    }

    private void dropOtherDatabase() throws Exception {
      serverCommand("drop database " + OTHER_DATABASE);
    }

    private HttpResponse<String> serverCommand(final String command) throws Exception {
      return post("/api/v1/server", new JSONObject().put("command", command).toString(), null);
    }

    private int count(final String database) throws Exception {
      final HttpResponse<String> response = sql(database, "SELECT count(*) AS c FROM Issue12810", null);
      assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(200);
      return new JSONObject(response.body()).getJSONArray("result").getJSONObject(0).getInt("c");
    }

    private HttpResponse<String> sql(final String database, final String command, final String session) throws Exception {
      return post("/api/v1/command/" + database, new JSONObject().put("language", "sql").put("command", command).toString(), session);
    }

    private HttpResponse<String> get(final String path, final String session) throws Exception {
      final HttpRequest.Builder request = HttpRequest.newBuilder().uri(new URI(getServerHttpUrl(path))).GET()
          .setHeader("Authorization", authorization());
      if (session != null)
        request.setHeader(ARCADEDB_SESSION_ID, session);
      return send(request.build());
    }

    private HttpResponse<String> post(final String path, final String body, final String session) throws Exception {
      final HttpRequest.Builder request = HttpRequest.newBuilder().uri(new URI(getServerHttpUrl(path)))
          .POST(HttpRequest.BodyPublishers.ofString(body)).setHeader("Authorization", authorization());
      if (session != null)
        request.setHeader(ARCADEDB_SESSION_ID, session);
      return send(request.build());
    }

    /** A client per request, closed with it: a client kept in a field leaves its selector thread behind for every test instance. */
    private static HttpResponse<String> send(final HttpRequest request) throws Exception {
      final HttpClient client = HttpClient.newHttpClient();
      try {
        return client.send(request, BodyHandlers.ofString());
      } finally {
        HttpClientLifecycle.close(client);
      }
    }

    private static String authorization() {
      return "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes());
    }
  }

  // Regression: #12202
  // A SQL {@code BEGIN}, {@code COMMIT} or {@code ROLLBACK} sent as a command of its own outside a session was answered
  // OK and did nothing; issue #12232: so was an openCypher {@code START TRANSACTION}, {@code COMMIT} or {@code ROLLBACK}. The server
  // runs such a command in a transaction of that one request, so a {@code BEGIN} opened nothing the next command joined and a later
  // {@code ROLLBACK} undid nothing. It is refused now with a client error that names the transaction API. A {@code sqlscript}
  // holding the whole block, and a statement inside a session, run as before.
  @Nested
  class StandaloneTransactionControl extends BaseGraphServerTest {
    /** The words of the refusal that no other answer carries. */
    private static final String REFUSAL = "cannot run as a command of its own";

    @ParameterizedTest
    @ValueSource(strings = { "begin", "BEGIN", "  commit", "rollback", "/* tx */ ROLLBACK", "begin isolation repeatable_read" })
    void aTransactionControlOutsideASessionIsAClientError(final String statement) throws Exception {
      final HttpResponse<String> response = command("sql", statement, null);

      assertThat(response.statusCode()).isEqualTo(400);
      assertThat(response.body()).contains("CommandSemanticException").contains("RemoteDatabase.begin()").contains("sqlscript");
    }

    /** The openCypher spelling has the same gap (issue #12232). */
    @ParameterizedTest
    @ValueSource(strings = { "START TRANSACTION", "start transaction isolation read_committed", "COMMIT", "rollback" })
    void anOpenCypherTransactionControlOutsideASessionIsAClientError(final String statement) throws Exception {
      final HttpResponse<String> response = command("opencypher", statement, null);

      assertThat(response.statusCode()).isEqualTo(400);
      assertThat(response.body()).contains("CommandSemanticException").contains("RemoteDatabase.begin()");
    }

    /**
     * Behind a prefix that still runs the statement (SQL PROFILE, openCypher PROFILE and EXPLAIN), the transaction control is refused
     * too (review of PR #12230).
     */
    @ParameterizedTest
    @CsvSource({ "opencypher,PROFILE START TRANSACTION", "opencypher,PROFILE COMMIT", "opencypher,PROFILE ROLLBACK",
        "opencypher,EXPLAIN START TRANSACTION", "sql,PROFILE BEGIN", "sql,profile rollback" })
    void aTransactionControlBehindAnExecutingPrefixIsAClientError(final String language, final String statement) throws Exception {
      final HttpResponse<String> response = command(language, statement, null);

      assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
      assertThat(response.body()).contains("CommandSemanticException").contains("RemoteDatabase.begin()");
    }

    /**
     * The text probe in front of the parse has to let through every spelling the engines read as a transaction control: one behind
     * an openCypher {@code //} line comment, and one behind more than one SQL PROFILE, were answered OK and did nothing.
     */
    @ParameterizedTest
    @CsvSource({ "opencypher,'// undo the batch\nROLLBACK'", "opencypher,'// open\nSTART TRANSACTION'",
        "opencypher,'/* a */ // b\nPROFILE // c\n COMMIT'", "sql,PROFILE PROFILE BEGIN", "sql,'profile /* a */ PROFILE -- b\n rollback'" })
    void aTransactionControlBehindCommentsOrRepeatedPrefixesIsAClientError(final String language, final String statement)
        throws Exception {
      final HttpResponse<String> response = command(language, statement, null);

      assertThat(response.statusCode()).as(response.body()).isEqualTo(400);
      assertThat(response.body()).contains("CommandSemanticException").contains(REFUSAL);
    }

    /**
     * A level the engine cannot provide keeps the error of its own (issue #10386), which says more: the statement is not answered
     * with the refusal of a standalone transaction control, in either language.
     */
    @ParameterizedTest
    @CsvSource({ "sql,BEGIN ISOLATION SERIALIZABLE", "opencypher,START TRANSACTION ISOLATION SERIALIZABLE" })
    void anUnsupportedIsolationLevelKeepsItsOwnError(final String language, final String statement) throws Exception {
      final HttpResponse<String> response = command(language, statement, null);

      assertThat(response.statusCode()).as(response.body()).isBetween(400, 499);
      assertThat(response.body()).contains("SERIALIZABLE").contains("REPEATABLE_READ").doesNotContain(REFUSAL);
    }

    /** The probe lets a text through that merely starts like a transaction control: the parser decides, and nothing is refused. */
    @ParameterizedTest
    @CsvSource({ "sql,beginning of nothing", "sql,committed", "opencypher,started" })
    void aTextThatOnlyStartsLikeATransactionControlIsNotRefusedAsOne(final String language, final String statement) throws Exception {
      final HttpResponse<String> response = command(language, statement, null);

      assertThat(response.statusCode()).as(response.body()).isNotEqualTo(200);
      assertThat(response.body()).doesNotContain(REFUSAL);
    }

    /** A SQL EXPLAIN only plans the statement it wraps, so it is not refused. */
    @Test
    void aSqlExplainOfATransactionControlIsNotRefused() throws Exception {
      final HttpResponse<String> response = command("sql", "EXPLAIN BEGIN", null);

      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    }

    @Test
    void anOpenCypherCommitInsideASessionRunsAsBefore() throws Exception {
      final HttpResponse<String> begin = post("/api/v1/begin/" + getDatabaseName(), "", null);
      assertThat(begin.statusCode()).isEqualTo(204);
      final String session = begin.headers().firstValue(HttpSessionManager.ARCADEDB_SESSION_ID).orElseThrow();

      assertThat(command("opencypher", "CREATE (:C12232 {k: 1})", session).statusCode()).isEqualTo(200);
      assertThat(command("opencypher", "COMMIT", session).statusCode()).isEqualTo(200);
    }

    @Test
    void theJavaClientRaisesTheRefusalAndNothingIsRolledBackBehindTheCallersBack() {
      try (final RemoteDatabase db = new RemoteDatabase("localhost", getServerHttpPort(), getDatabaseName(), "root",
          DEFAULT_PASSWORD_FOR_TESTS)) {
        db.command("sql", "CREATE DOCUMENT TYPE D12202");

        assertThatThrownBy(() -> db.command("sql", "begin")).isInstanceOf(CommandSemanticException.class)
            .hasMessageContaining("RemoteDatabase.begin()");
        assertThatThrownBy(() -> db.command("sql", "rollback")).isInstanceOf(CommandSemanticException.class);

        // THE TRANSACTION API STILL ROLLS BACK
        db.begin();
        db.command("sql", "INSERT INTO D12202 SET k = 'rolledBack'");
        db.rollback();
        assertThat(db.query("sql", "SELECT count(@rid) AS c FROM D12202").next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    @Test
    void aScriptHoldingTheWholeBlockStillRuns() throws Exception {
      assertThat(command("sql", "CREATE DOCUMENT TYPE S12202", null).statusCode()).isEqualTo(200);

      assertThat(command("sqlscript", "BEGIN; INSERT INTO S12202 SET k = 1; ROLLBACK;", null).statusCode()).isEqualTo(200);
      assertThat(command("sqlscript", "BEGIN; INSERT INTO S12202 SET k = 2; COMMIT;", null).statusCode()).isEqualTo(200);

      final HttpResponse<String> count = command("sql", "SELECT count(@rid) AS c FROM S12202", null);
      assertThat(new JSONObject(count.body()).getJSONArray("result").getJSONObject(0).getLong("c")).isEqualTo(1L);
    }

    @Test
    void aTransactionControlInsideASessionRunsAsBefore() throws Exception {
      assertThat(command("sql", "CREATE DOCUMENT TYPE T12202", null).statusCode()).isEqualTo(200);

      final HttpResponse<String> begin = post("/api/v1/begin/" + getDatabaseName(), "", null);
      assertThat(begin.statusCode()).isEqualTo(204);
      final String session = begin.headers().firstValue(HttpSessionManager.ARCADEDB_SESSION_ID).orElseThrow();

      assertThat(command("sql", "INSERT INTO T12202 SET k = 1", session).statusCode()).isEqualTo(200);
      assertThat(command("sql", "COMMIT", session).statusCode()).isEqualTo(200);
    }

    private HttpResponse<String> command(final String language, final String command, final String session) throws Exception {
      return post("/api/v1/command/" + getDatabaseName(), new JSONObject().put("language", language).put("command", command).toString(),
          session);
    }

    private HttpResponse<String> post(final String path, final String body, final String session) throws Exception {
      final HttpRequest.Builder request = HttpRequest.newBuilder()
          .uri(URI.create(getServerHttpUrl(path)))
          .header("Authorization",
              "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
          .header("Content-Type", "application/json")
          .POST(HttpRequest.BodyPublishers.ofString(body));
      if (session != null)
        request.header(HttpSessionManager.ARCADEDB_SESSION_ID, session);
      final HttpClient client = HttpClient.newHttpClient();
      try {
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
      } finally {
        HttpClientLifecycle.close(client);
      }
    }
  }
}
