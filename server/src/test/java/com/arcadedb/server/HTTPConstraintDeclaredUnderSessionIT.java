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

import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;

import static com.arcadedb.server.http.HttpSessionManager.ARCADEDB_SESSION_ID;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14770 as it was reported: a session holds a write that violates a constraint another client declares meanwhile. Its commit
 * answered 204 and stored the record; it answers 400, a mistake of the request and not one to retry.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class HTTPConstraintDeclaredUnderSessionIT extends BaseGraphServerTest {
  private final HttpClient client = HttpClient.newHttpClient();

  @Test
  void theCommitOfTheSessionIsRefused() throws Exception {
    assertThat(command(null, "CREATE DOCUMENT TYPE Held").statusCode()).isEqualTo(200);
    assertThat(command(null, "CREATE PROPERTY Held.n INTEGER").statusCode()).isEqualTo(200);

    checkCommitIsRefused("INSERT INTO Held SET n = 50", "ALTER PROPERTY Held.n MAX 10");
    checkCommitIsRefused("INSERT INTO Held SET x = 'abc'", "CREATE PROPERTY Held.x INTEGER");

    final String session = begin();
    assertThat(command(session, "INSERT INTO Held SET n = 5").statusCode()).isEqualTo(200);
    assertThat(command(null, "ALTER PROPERTY Held.n MAX 8").statusCode()).isEqualTo(200);
    assertThat(post("commit/" + getDatabaseName(), session, "").statusCode()).isEqualTo(204);
    assertThat(storedRecords()).isEqualTo(1);
  }

  private void checkCommitIsRefused(final String write, final String declaration) throws Exception {
    final String session = begin();
    assertThat(command(session, write).statusCode()).isEqualTo(200);
    assertThat(command(null, declaration).statusCode()).isEqualTo(200);

    final HttpResponse<String> commit = post("commit/" + getDatabaseName(), session, "");
    assertThat(commit.statusCode()).as(commit.body()).isEqualTo(400);
    assertThat(commit.body()).contains("ValidationException");
    assertThat(storedRecords()).isZero();
  }

  private long storedRecords() {
    return getServerDatabase(0, getDatabaseName()).query("sql", "SELECT count(@rid) AS total FROM Held").next()
        .<Number>getProperty("total").longValue();
  }

  private String begin() throws Exception {
    return post("begin/" + getDatabaseName(), null, "").headers().firstValue(ARCADEDB_SESSION_ID).orElseThrow();
  }

  private HttpResponse<String> command(final String session, final String sql) throws Exception {
    return post("command/" + getDatabaseName(), session, new JSONObject().put("language", "sql").put("command", sql).toString());
  }

  private HttpResponse<String> post(final String path, final String session, final String body) throws Exception {
    final HttpRequest.Builder request = HttpRequest.newBuilder(
            URI.create(getServerHttpUrl("/api/v1/" + path)))
        .header("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .POST(HttpRequest.BodyPublishers.ofString(body));
    if (session != null)
      request.header(ARCADEDB_SESSION_ID, session);
    return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
  }
}
