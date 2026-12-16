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
 * The {@code limit} of a query is an integer, wherever it is written: {@code "limit": 5.5} in the body of {@code POST /query} and
 * {@code POST /command} was cut to 5 and the page of a limit nobody wrote was answered, while {@code ?limit=5.5} in the query string
 * of {@code GET /query} was refused as "must be an integer". A number with no fraction ({@code 5.0}, {@code 1e1}) is an integer.
 */
class HttpFractionalLimitIT extends BaseGraphServerTest {

  @Test
  void aLimitWithAFractionIsRefusedInTheBodyOfPostQueryAndPostCommand() throws Exception {
    for (final String endpoint : new String[] { "query", "command" }) {
      final HttpResponse<String> response = post("/api/v1/" + endpoint + "/" + getDatabaseName(),
          "{\"language\":\"sql\",\"command\":\"select 1 as a\",\"limit\":5.5}");

      assertThat(response.statusCode()).as(endpoint).isEqualTo(400);
      assertThat(response.body()).as(endpoint).contains("'limit' must be an integer");
    }
  }

  /**
   * A token with more digits than a double holds is decoded as a decimal, whose double value is the integral 5.0: the fraction has
   * to be read from the decimal, or it is cut like the one of 5.5 was.
   */
  @Test
  void aFractionTooSmallForADoubleIsRefusedToo() throws Exception {
    for (final String endpoint : new String[] { "query", "command" }) {
      final HttpResponse<String> response = post("/api/v1/" + endpoint + "/" + getDatabaseName(),
          "{\"language\":\"sql\",\"command\":\"select 1 as a\",\"limit\":5.00000000000000001}");

      assertThat(response.statusCode()).as(endpoint).isEqualTo(400);
      assertThat(response.body()).as(endpoint).contains("'limit' must be an integer");
    }
  }

  @Test
  void aLimitWithNoFractionIsAnInteger() throws Exception {
    for (final String limit : new String[] { "5.0", "1e1", "5" }) {
      final HttpResponse<String> response = post("/api/v1/query/" + getDatabaseName(),
          "{\"language\":\"sql\",\"command\":\"select 1 as a\",\"limit\":" + limit + "}");

      assertThat(response.statusCode()).as(limit).isEqualTo(200);
      assertThat(new JSONObject(response.body()).getInt("limit")).as(limit).isEqualTo((int) Double.parseDouble(limit));
    }
  }

  @Test
  void theQueryStringOfGetQueryAgreesWithTheBody() throws Exception {
    final HttpResponse<String> response = get("/api/v1/query/" + getDatabaseName() + "/sql/select%201?limit=5.5");

    assertThat(response.statusCode()).isEqualTo(400);
    assertThat(response.body()).contains("'limit' must be an integer");
  }

  private HttpResponse<String> post(final String path, final String body) throws Exception {
    return send(HttpRequest.newBuilder(URI.create(getServerHttpUrl(path))).POST(HttpRequest.BodyPublishers.ofString(body)));
  }

  private HttpResponse<String> get(final String path) throws Exception {
    return send(HttpRequest.newBuilder(URI.create(getServerHttpUrl(path))).GET());
  }

  private HttpResponse<String> send(final HttpRequest.Builder request) throws Exception {
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(request.header("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
          .header("Content-Type", "application/json").build(), HttpResponse.BodyHandlers.ofString());
    }
  }
}
