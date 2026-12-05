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
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14680: {@code POST /api/v1/query} with {@code "awaitResponse": false} ran the statement through the asynchronous command
 * path, which skipped the read-only check: writes and DDL answered 202 and ran. The query route now refuses the flag.
 */
class Issue14680QueryAwaitResponseFalseTest extends BaseGraphServerTest {

  @Test
  void queryRefusesAwaitResponseFalseAndRunsNothing() throws Exception {
    testEachServer(serverIndex -> {
      final Database database = getServerDatabase(serverIndex, "graph");
      if (!database.getSchema().existsType("Victim14680"))
        database.getSchema().createDocumentType("Victim14680");

      assertThat(postQuery(serverIndex, "sql", "INSERT INTO Victim14680 SET x = 1")).isEqualTo(400);
      assertThat(postQuery(serverIndex, "sql", "CREATE DOCUMENT TYPE Sneak14680")).isEqualTo(400);
      assertThat(postQuery(serverIndex, "cypher", "CREATE (:CyNode14680 {x: 2})")).isEqualTo(400);
      assertThat(postQuery(serverIndex, "sql", "DROP TYPE Victim14680 UNSAFE")).isEqualTo(400);
      // A read is refused too: nobody receives the rows of an asynchronous query
      assertThat(postQuery(serverIndex, "sql", "SELECT 1 AS n")).isEqualTo(400);

      // Refused before anything was handed to the asynchronous executor, so there is nothing to wait for
      database.async().waitCompletion();
      assertThat(database.getSchema().existsType("Victim14680")).isTrue();
      assertThat(database.countType("Victim14680", false)).isZero();
      assertThat(database.getSchema().existsType("Sneak14680")).isFalse();
      assertThat(database.getSchema().existsType("CyNode14680")).isFalse();
    });
  }

  private int postQuery(final int serverIndex, final String language, final String command) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URL(getServerHttpUrl(serverIndex, "/api/v1/query/graph")).openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
    formatPayload(connection, new JSONObject().put("language", language).put("command", command).put("awaitResponse", false));
    try {
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }
}
