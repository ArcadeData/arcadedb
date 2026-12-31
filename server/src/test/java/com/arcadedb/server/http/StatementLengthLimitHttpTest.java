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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A statement over {@link GlobalConfiguration#QUERY_MAX_STATEMENT_LENGTH} sent over HTTP is a client error that names the setting.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class StatementLengthLimitHttpTest extends BaseGraphServerTest {
  @Test
  void aLongerStatementIsABadRequest() throws Exception {
    getServerDatabase(0, getDatabaseName()).getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_STATEMENT_LENGTH, 1000L);

    try (final HttpClient client = HttpClient.newHttpClient()) {
      for (final String endpoint : List.of("query", "command"))
        for (final String language : List.of("sql", "sqlscript", "opencypher")) {
          if ("query".equals(endpoint) && "sqlscript".equals(language))
            continue;
          final String statement = "opencypher".equals(language) ? "RETURN 1 AS v" : "SELECT 1 AS v";
          final String where = endpoint + " " + language;

          assertThat(send(client, endpoint, language, statement).statusCode()).as(where).isEqualTo(200);

          final HttpResponse<String> refused = send(client, endpoint, language, statement + " /*" + "x".repeat(1000) + "*/");
          assertThat(refused.statusCode()).as(where).isEqualTo(400);
          assertThat(refused.body()).as(where).contains("arcadedb.queryMaxStatementLength");
        }
    }
  }

  private HttpResponse<String> send(final HttpClient client, final String endpoint, final String language, final String statement)
      throws Exception {
    return client.send(HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, "/api/v1/" + endpoint + "/" + getDatabaseName())))
        .header("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("language", language).put("command", statement).toString()))
        .build(), HttpResponse.BodyHandlers.ofString());
  }
}
