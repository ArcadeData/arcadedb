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

import com.arcadedb.database.Database;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14679: the read-only query routes refuse a SQL statement that calls a JavaScript library function, because its body can
 * write and nothing tells before it runs whether it does. {@code /command} still runs it.
 */
class Issue14679QueryJavaScriptFunctionTest extends BaseGraphServerTest {

  private static final String CALL = "SELECT `js14679.add`() AS r";

  @Test
  void queryRoutesRefuseAJavaScriptFunctionAndWriteNothing() throws Exception {
    testEachServer(serverIndex -> {
      final Database database = getServerDatabase(serverIndex, "graph");
      if (!database.getSchema().existsType("Fw14679"))
        database.getSchema().createDocumentType("Fw14679");
      if (!database.getSchema().hasFunctionLibrary("js14679"))
        database.command("sql",
            "DEFINE FUNCTION js14679.add \"database.command('sql', 'INSERT INTO Fw14679 SET x = 1'); return 1;\" LANGUAGE js");
      final long before = database.countType("Fw14679", false);

      final HttpURLConnection post = open(serverIndex, "POST", "/api/v1/query/graph");
      formatPayload(post, new JSONObject().put("language", "sql").put("command", CALL));
      try {
        assertThat(post.getResponseCode()).isEqualTo(400);
        assertThat(readError(post)).contains("idempotent");
      } finally {
        post.disconnect();
      }

      final HttpURLConnection get = open(serverIndex, "GET",
          "/api/v1/query/graph/sql/" + URLEncoder.encode(CALL, StandardCharsets.UTF_8).replace("+", "%20"));
      try {
        assertThat(get.getResponseCode()).isEqualTo(400);
      } finally {
        get.disconnect();
      }
      assertThat(database.countType("Fw14679", false)).isEqualTo(before);

      // The same call through /command runs and writes
      final HttpURLConnection command = open(serverIndex, "POST", "/api/v1/command/graph");
      formatPayload(command, new JSONObject().put("language", "sql").put("command", CALL));
      try {
        assertThat(command.getResponseCode()).isEqualTo(200);
      } finally {
        command.disconnect();
      }
      assertThat(database.countType("Fw14679", false)).isEqualTo(before + 1);
    });
  }

  private HttpURLConnection open(final int serverIndex, final String method, final String path) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, path)).openConnection();
    connection.setRequestMethod(method);
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    return connection;
  }
}
