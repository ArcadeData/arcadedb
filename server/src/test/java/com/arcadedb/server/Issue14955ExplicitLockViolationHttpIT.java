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

import com.arcadedb.exception.ExplicitLockViolationException;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.Base64;

import static com.arcadedb.server.http.HttpSessionManager.ARCADEDB_SESSION_ID;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14955, over the wire: a transaction that takes an explicit lock and then writes a type the lock did not name must answer
 * 400 at commit, as the other refusals of an explicit lock do since issue #11893, not 500 "Error on transaction commit". Both
 * the script's own COMMIT and the commit of an HTTP transaction session.
 * <p>
 * The engine half is {@code Issue14955ExplicitLockViolationTest}.
 */
class Issue14955ExplicitLockViolationHttpIT extends BaseGraphServerTest {

  private static final String MESSAGE = "not all the modified resources were locked: [B14955_0]";

  @Test
  void aScriptWritingATypeItDidNotLockReturns400() throws Exception {
    testEachServer(serverIndex -> {
      createTypes(serverIndex);
      final JSONObject json = post(serverIndex, "/api/v1/command/graph", null,
          command("sqlscript", "BEGIN; LOCK TYPE A14955; INSERT INTO B14955 SET x = 1; COMMIT;"), 400);
      assertThat(json.getString("exception")).isEqualTo(ExplicitLockViolationException.class.getName());
      assertThat(json.getString("detail")).contains(MESSAGE);
    });
  }

  @Test
  void aSessionWritingATypeItDidNotLockReturns400OnCommit() throws Exception {
    testEachServer(serverIndex -> {
      createTypes(serverIndex);
      final String sessionId = begin(serverIndex);
      post(serverIndex, "/api/v1/command/graph", sessionId, command("sql", "LOCK TYPE A14955"), 200);
      post(serverIndex, "/api/v1/command/graph", sessionId, command("sql", "INSERT INTO B14955 SET x = 2"), 200);

      final JSONObject json = post(serverIndex, "/api/v1/commit/graph", sessionId, null, 400);
      assertThat(json.getString("exception")).isEqualTo(ExplicitLockViolationException.class.getName());
      assertThat(json.getString("detail")).contains(MESSAGE);
    });
  }

  /** The counter-case: a lock that names every type written still commits, so the 400 is the lock check's verdict. */
  @Test
  void aScriptLockingEveryWrittenTypeStillReturns200() throws Exception {
    testEachServer(serverIndex -> {
      createTypes(serverIndex);
      post(serverIndex, "/api/v1/command/graph", null,
          command("sqlscript", "BEGIN; LOCK TYPE A14955, B14955; INSERT INTO B14955 SET x = 3; COMMIT; RETURN 1;"), 200);
    });
  }

  private void createTypes(final int serverIndex) throws Exception {
    post(serverIndex, "/api/v1/command/graph", null,
        command("sqlscript", "CREATE DOCUMENT TYPE A14955 IF NOT EXISTS; CREATE DOCUMENT TYPE B14955 IF NOT EXISTS BUCKETS 1;"), 200);
  }

  private static JSONObject command(final String language, final String text) {
    return new JSONObject().put("language", language).put("command", text);
  }

  private String begin(final int serverIndex) throws Exception {
    final HttpURLConnection connection = open(serverIndex, "/api/v1/begin/graph", null);
    try {
      connection.connect();
      assertThat(connection.getResponseCode()).isEqualTo(204);
      return connection.getHeaderField(ARCADEDB_SESSION_ID).trim();
    } finally {
      connection.disconnect();
    }
  }

  private JSONObject post(final int serverIndex, final String path, final String sessionId, final JSONObject payload,
      final int expectedStatus) throws Exception {
    final HttpURLConnection connection = open(serverIndex, path, sessionId);
    try {
      if (payload != null) {
        connection.setDoOutput(true);
        try (final PrintWriter pw = new PrintWriter(new OutputStreamWriter(connection.getOutputStream()))) {
          pw.write(payload.toString());
        }
      }

      final int statusCode = connection.getResponseCode();
      final String response = statusCode < 400 ? readResponse(connection) : readError(connection);

      assertThat(statusCode).as("expected %d, got %d (body=%s)", expectedStatus, statusCode, response).isEqualTo(expectedStatus);

      return response == null || response.isBlank() ? new JSONObject() : new JSONObject(response);
    } finally {
      connection.disconnect();
    }
  }

  private HttpURLConnection open(final int serverIndex, final String path, final String sessionId) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URL(
        "http://127.0.0.1:" + getServerHttpPort(serverIndex) + path).openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    if (sessionId != null)
      connection.setRequestProperty(ARCADEDB_SESSION_ID, sessionId);
    return connection;
  }
}
