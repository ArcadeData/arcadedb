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

import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14073: a mistake in the caller's own JavaScript script answered HTTP 500 "Internal error", while the
 * same mistake in a SQL or an openCypher statement answers HTTP 400 "Cannot execute command". The script is the
 * caller's, so it is the caller's mistake, exactly like the parse error of a SQL statement.
 * <p>
 * The {@code js} language is one the server advertises in {@code GET /api/v1/server} ("languages"), so this is a
 * supported way of running a command.
 */
class Issue14073JsCommandErrorStatusTest extends BaseGraphServerTest {

  @Test
  void aScriptThatDoesNotCompileIs400() throws Exception {
    assertJsAnswer("SELECT 1", 400, "SyntaxError");
    assertJsAnswer("x = = 1", 400, "SyntaxError");
  }

  @Test
  void aScriptThatFailsWhileItRunsIs400() throws Exception {
    assertJsAnswer("nosuchfunction()", 400, "ReferenceError");
    assertJsAnswer("throw new Error('boom')", 400, "boom");
  }

  /**
   * What the script CALLED failing is not a mistake in the script: it keeps the answer the same statement gets when it is
   * sent on its own. The polyglot engine does not chain the Java exception of the call under its own, so labelling every
   * script failure the caller's would have answered a duplicated key - or a conflict to retry - with 400.
   */
  @Test
  void aFailureOfWhatTheScriptCalledKeepsItsOwnAnswer() throws Exception {
    assertJsAnswer("database.command('sql', 'CREATE DOCUMENT TYPE Script14073')", 200, "");
    assertJsAnswer("database.command('sql', 'CREATE PROPERTY Script14073.id INTEGER')", 200, "");
    assertJsAnswer("database.command('sql', 'CREATE INDEX ON Script14073 (id) UNIQUE')", 200, "");
    final String insert = "database.begin(); database.command('sql', 'INSERT INTO Script14073 SET id = 1'); database.commit();";
    assertJsAnswer(insert, 200, "");

    final JSONObject duplicated = assertJsAnswer(insert, 409, "Duplicated key");
    assertThat(duplicated.getString("exception", "")).isEqualTo(DuplicatedKeyException.class.getName());

    final JSONObject parsing = assertJsAnswer("database.command('sql', 'SELEKT 1')", 400, "SELEKT");
    assertThat(parsing.getString("exception", "")).isEqualTo(CommandSQLParsingException.class.getName());
  }

  @Test
  void aValidScriptStillWorks() throws Exception {
    final HttpURLConnection connection = commandConnection("js", "1 + 1");
    connection.connect();
    assertThat(connection.getResponseCode()).isEqualTo(200);
    final JSONObject answer = new JSONObject(readBody(connection));
    assertThat(answer.getJSONArray("result").getJSONObject(0).getInt("value")).isEqualTo(2);
    connection.disconnect();
  }

  @Test
  void theSameMistakeInSqlIs400Too() throws Exception {
    final HttpURLConnection connection = commandConnection("sql", "SELEKT 1");
    connection.connect();
    assertThat(connection.getResponseCode()).isEqualTo(400);
    connection.disconnect();
  }

  private JSONObject assertJsAnswer(final String script, final int status, final String detail) throws Exception {
    final HttpURLConnection connection = commandConnection("js", script);
    connection.connect();
    try {
      final int answered = connection.getResponseCode();
      final JSONObject answer = new JSONObject(readBody(connection));
      assertThat(answered).as(script + " -> " + answer).isEqualTo(status);
      assertThat(answer.getString("detail", "")).as(script).contains(detail);
      return answer;
    } finally {
      connection.disconnect();
    }
  }

  private HttpURLConnection commandConnection(final String language, final String command) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName())).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    formatPayload(connection, language, command, null, null);
    return connection;
  }

  private String readBody(final HttpURLConnection connection) throws Exception {
    try (final InputStream in = connection.getErrorStream() != null ? connection.getErrorStream() : connection.getInputStream()) {
      return FileUtils.readStreamAsString(in, "UTF-8");
    }
  }
}
