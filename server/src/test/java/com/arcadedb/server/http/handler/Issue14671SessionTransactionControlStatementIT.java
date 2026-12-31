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
package com.arcadedb.server.http.handler;

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.http.HttpSession;
import com.arcadedb.server.http.HttpSessionManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

// Regression: #14671
/**
 * Issue #14671: a {@code COMMIT} or {@code ROLLBACK} statement inside an HTTP session ended the transaction of the session, and
 * the session went on with no transaction. Each later write committed on its own, other clients saw it at once, and
 * {@code /rollback} answered 204 and undid nothing. The session now goes on in a new transaction after such a statement.
 */
class Issue14671SessionTransactionControlStatementIT extends BaseGraphServerTest {

  @ParameterizedTest
  @CsvSource({ "sql,COMMIT,true", "sql,ROLLBACK,false", "opencypher,COMMIT,true", "opencypher,ROLLBACK,false" })
  void theWritesAfterTheStatementStayInTheSessionAndRollBack(final String language, final String statement,
      final boolean commits) throws Exception {
    final String type = "R14671" + language + statement;
    final String session = beginWith(type);

    assertThat(command("sql", "INSERT INTO " + type + " SET k = 'before'", session).statusCode()).isEqualTo(200);
    assertThat(command(language, statement, session).statusCode()).isEqualTo(200);
    assertThat(command("sql", "INSERT INTO " + type + " SET k = 'after'", session).statusCode()).isEqualTo(200);

    final List<String> expected = commits ? List.of("before") : List.of();
    // the write after the statement is in the new transaction of the session: no other client sees it yet
    assertThat(keys(type)).isEqualTo(expected);

    assertThat(post("/api/v1/rollback/" + getDatabaseName(), "", session).statusCode()).isEqualTo(204);
    assertThat(keys(type)).isEqualTo(expected);
  }

  @ParameterizedTest
  @CsvSource({ "sql,COMMIT", "sql,ROLLBACK", "opencypher,COMMIT" })
  void theWritesAfterTheStatementAreStoredByTheCommit(final String language, final String statement) throws Exception {
    final String type = "C14671" + language + statement;
    final String session = beginWith(type);

    assertThat(command(language, statement, session).statusCode()).isEqualTo(200);
    assertThat(command("sql", "INSERT INTO " + type + " SET k = 'after'", session).statusCode()).isEqualTo(200);
    assertThat(keys(type)).isEmpty();

    assertThat(post("/api/v1/commit/" + getDatabaseName(), "", session).statusCode()).isEqualTo(204);
    assertThat(keys(type)).containsExactly("after");
  }

  /**
   * {@code SESSION CLOSE} unregisters the session and rolls its transaction back: no new transaction is begun on it, since
   * nothing would ever end one.
   */
  @Test
  void aSessionTheCommandClosedGetsNoNewTransaction() throws Exception {
    final String type = "S14671";
    final String sessionId = beginWith(type);
    final HttpSessionManager manager = getServer(0).getHttpServer().getSessionManager();
    final HttpSession session = manager.getSessionById(null, sessionId);
    assertThat(session).isNotNull();

    assertThat(command("sql", "INSERT INTO " + type + " SET k = 'before'", sessionId).statusCode()).isEqualTo(200);
    assertThat(command("opencypher", "SESSION CLOSE", sessionId).statusCode()).isEqualTo(200);

    assertThat(manager.isSessionRegistered(sessionId)).isFalse();
    assertThat(session.transaction.isActive()).isFalse();
    assertThat(keys(type)).isEmpty();
  }

  /** The transaction a COMMIT or ROLLBACK statement made the session go on in is the client's, as the one before it. */
  @ParameterizedTest
  @CsvSource({ "sql,COMMIT", "sql,ROLLBACK", "opencypher,COMMIT", "opencypher,ROLLBACK" })
  void theNewTransactionIsClientManaged(final String language, final String statement) throws Exception {
    final String sessionId = beginWith("M14671" + language + statement);
    final HttpSession session = getServer(0).getHttpServer().getSessionManager().getSessionById(null, sessionId);
    assertThat(session).isNotNull();

    assertThat(command(language, statement, sessionId).statusCode()).isEqualTo(200);
    assertThat(session.transaction.isActive()).isTrue();
    assertThat(session.transaction.isClientManaged()).isTrue();

    assertThat(post("/api/v1/rollback/" + getDatabaseName(), "", sessionId).statusCode()).isEqualTo(204);
  }

  private String beginWith(final String type) throws Exception {
    assertThat(command("sql", "CREATE DOCUMENT TYPE " + type, null).statusCode()).isEqualTo(200);
    final HttpResponse<String> begin = post("/api/v1/begin/" + getDatabaseName(), "", null);
    assertThat(begin.statusCode()).isEqualTo(204);
    return begin.headers().firstValue(HttpSessionManager.ARCADEDB_SESSION_ID).orElseThrow();
  }

  private List<String> keys(final String type) throws Exception {
    final HttpResponse<String> response = command("sql", "SELECT k FROM " + type + " ORDER BY k", null);
    assertThat(response.statusCode()).isEqualTo(200);
    final JSONArray result = new JSONObject(response.body()).getJSONArray("result");
    final List<String> keys = new ArrayList<>(result.length());
    for (int i = 0; i < result.length(); i++)
      keys.add(result.getJSONObject(i).getString("k"));
    return keys;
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
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }
  }
}
