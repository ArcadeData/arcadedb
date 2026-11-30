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

import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URI;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13240 over {@code /api/v1/command}: a SQL UPSERT or a Cypher MERGE whose key is null is refused with a client error
 * (400), however many times it is sent, and stores nothing. The gRPC InsertStream upsert and the {@code /ws} insert session
 * were aligned with this.
 */
class Issue13240UpsertNullKeyHttpTest extends BaseGraphServerTest {

  @Test
  void anUpsertOrMergeOnANullKeyIsRefusedAndStoresNothing() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE VERTEX TYPE T13240");
    database.command("sql", "CREATE PROPERTY T13240.k STRING");
    database.command("sql", "CREATE INDEX ON T13240 (k) UNIQUE");
    database.command("sql", "CREATE VERTEX TYPE C13240");
    database.command("sql", "CREATE PROPERTY C13240.a INTEGER");
    database.command("sql", "CREATE PROPERTY C13240.b INTEGER");
    database.command("sql", "CREATE INDEX ON C13240 (a, b) UNIQUE");

    final Map<String, Object> nullParam = new HashMap<>();
    nullParam.put("p", null);

    for (int i = 0; i < 2; i++) {
      assertRefused("sql", "UPDATE T13240 SET x = 1 UPSERT WHERE k = null", Map.of(), "non-null equality");
      assertRefused("sql", "UPDATE T13240 SET x = 1 UPSERT WHERE k = :p", nullParam, "non-null equality");
      assertRefused("sql", "UPDATE C13240 SET x = 1 UPSERT WHERE a = 1 AND b = :p", nullParam, "non-null equality");
      assertRefused("opencypher", "MERGE (n:T13240 {k: null}) SET n.x = 1", Map.of(), "MergeReadOwnWrites");
      assertRefused("opencypher", "MERGE (n:T13240 {k: $p}) SET n.x = 1", nullParam, "MergeReadOwnWrites");
      assertRefused("opencypher", "MERGE (n:C13240 {a: 1, b: $p})", nullParam, "MergeReadOwnWrites");
    }

    assertThat(count(database, "T13240")).isZero();
    assertThat(count(database, "C13240")).isZero();
  }

  private void assertRefused(final String language, final String command, final Map<String, Object> params,
      final String detail) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(getServerHttpUrl(0, "/api/v1/command/" + getDatabaseName()))
        .toURL().openConnection();
    try {
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      formatPayload(connection, language, command, null, params);
      final int status = connection.getResponseCode();
      final String body = status < 400 ? readResponse(connection) : readError(connection);
      assertThat(status).as("%s: %s -> %s", language, command, body).isEqualTo(400);
      assertThat(new JSONObject(body).getString("detail", "")).as(command).contains(detail);
    } finally {
      connection.disconnect();
    }
  }

  private static long count(final Database database, final String type) {
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS cnt FROM " + type)) {
      return rs.next().<Number>getProperty("cnt").longValue();
    }
  }
}
