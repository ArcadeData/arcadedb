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

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The 400 that {@code POST /api/v1/server} answers to a malformed {@code profiler} command is a JSON document whatever text the
 * caller put in the command. Its message was spliced into a string literal, so a double quote, a backslash or a line break in
 * the command made the body something no JSON parser reads.
 */
class PostServerCommandProfilerErrorJsonIT extends BaseGraphServerTest {

  @Test
  void invalidTimeoutIsEchoedAsAJsonString() throws Exception {
    final String command = "profiler start a\"b\\c\nd";
    final HttpResponse<String> response = postCommand(command);

    assertThat(response.statusCode()).isEqualTo(400);
    final JSONObject body = new JSONObject(response.body());
    assertThat(body.getString("error")).isEqualTo("Invalid timeout value: a\"b\\c\nd");
  }

  @Test
  void unknownSubCommandIsEchoedAsAJsonString() throws Exception {
    final String command = "profiler nothing \"quoted\" \\ and\ttab";
    final HttpResponse<String> response = postCommand(command);

    assertThat(response.statusCode()).isEqualTo(400);
    final JSONObject body = new JSONObject(response.body());
    assertThat(body.getString("error")).isEqualTo("Unknown profiler command: nothing \"quoted\" \\ and\ttab");
  }

  private HttpResponse<String> postCommand(final String command) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder(URI.create(getServerHttpUrl("/api/v1/server")))
        .header("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString())).build();
    // The client owns a selector thread: closed here, so the test leaves none behind in the shared test JVM.
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }
  }
}
