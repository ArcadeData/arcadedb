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
package com.arcadedb.gremlin;

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14113: a Gremlin traversal that names a variable the caller did not bind was answered
 * with HTTP 500 "Internal error".
 * <p>
 * The refusal is raised while the traversal is BUILT - the gremlin-lang grammar cannot resolve the variable - so it
 * is the caller's mistake, and it is the class of failure {@code GremlinTraversalErrors.asClientError} already maps
 * to a client error for every other refusal TinkerPop raises while it builds a traversal. The variable resolver's
 * refusal was the one with no arm, so it reached the generic arm of {@code ArcadeGremlin.execute} and was answered
 * as a server fault, where the sibling query languages of the same surface answer a missing parameter with a 400.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue14113GremlinMissingVariableTest extends BaseGraphServerTest {

  @Test
  void aTraversalNamingAMissingVariableIsAClientError() throws Exception {
    final HttpAnswer answer = httpCommand("g.V().has('name', name)", null);

    assertThat(answer.status).as("a missing parameter is the caller's mistake, not a server fault").isEqualTo(400);
    assertThat(answer.body).contains("No variable found for name");
    // the class of the third-party grammar is not the client's business
    assertThat(answer.body).doesNotContain("VariableResolverException");
  }

  @Test
  void aTraversalNamingAVariableThatIsBoundStillWorks() throws Exception {
    final HttpAnswer answer = httpCommand("g.V().has('name', name)", "{\"name\":\"a\"}");

    assertThat(answer.status).isEqualTo(200);
  }

  private HttpAnswer httpCommand(final String command, final String params) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URL(
        "http://127.0.0.1:" + getServerHttpPort() + "/api/v1/command/" + getDatabaseName()).openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setDoOutput(true);

    final JSONObject request = new JSONObject();
    request.put("language", "gremlin");
    request.put("command", command);
    if (params != null)
      request.put("params", new JSONObject(params));
    try (final OutputStream os = connection.getOutputStream()) {
      os.write(request.toString().getBytes(StandardCharsets.UTF_8));
    }

    final int status = connection.getResponseCode();
    final String body = new String(
        (status >= 400 ? connection.getErrorStream() : connection.getInputStream()).readAllBytes(), StandardCharsets.UTF_8);
    connection.disconnect();
    return new HttpAnswer(status, body);
  }

  private record HttpAnswer(int status, String body) {
  }
}
