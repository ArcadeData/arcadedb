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
import com.arcadedb.server.StaticBaseServerTest;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14927: an indexed value whose key does not fit in one index page was refused with HTTP 500 and an IndexException, a
 * server fault, although the caller sent a value the index cannot hold. It is a 400 with the same message, and nothing is stored;
 * the same for a CREATE INDEX over such a value already stored.
 */
class Issue14927IndexKeyTooBigStatusTest extends BaseGraphServerTest {

  @Test
  void aKeyTooBigForAnIndexPageIsAClientError() throws Exception {
    for (final String sql : new String[] { "CREATE DOCUMENT TYPE Doc14927", "CREATE PROPERTY Doc14927.t STRING",
        "CREATE PROPERTY Doc14927.u STRING", "CREATE INDEX ON Doc14927 (t) NOTUNIQUE",
        "CREATE INDEX ON Doc14927 (u) FULL_TEXT METADATA {\"analyzer\": \"org.apache.lucene.analysis.core.KeywordAnalyzer\"}" })
      assertThat(command(sql, null).status).as(sql).isEqualTo(200);

    final String big = "a".repeat(300_000);
    for (final String property : new String[] { "t", "u" }) {
      final Response response = command("INSERT INTO Doc14927 SET " + property + " = :v", new JSONObject().put("v", big));
      assertThat(response.status).as(response.body).isEqualTo(400);
      assertThat(response.body).contains("is too big to fit in a single page").contains("ValidationException");
    }

    // count(@rid) scans the records: count(*) answers from the cached counter of the bucket
    assertThat(command("SELECT count(@rid) AS c FROM Doc14927", null).body).as("nothing is stored").contains("\"c\":0");
  }

  /** The same refusal raised by an index built over a value already stored, under the index builder's wrapper. */
  @Test
  void anIndexBuiltOverAKeyTooBigIsAClientError() throws Exception {
    for (final String sql : new String[] { "CREATE DOCUMENT TYPE Built14927", "CREATE PROPERTY Built14927.t STRING" })
      assertThat(command(sql, null).status).as(sql).isEqualTo(200);
    assertThat(command("INSERT INTO Built14927 SET t = :v", new JSONObject().put("v", "a".repeat(300_000))).status).isEqualTo(200);

    final Response response = command("CREATE INDEX ON Built14927 (t) NOTUNIQUE", null);

    assertThat(response.status).as(response.body).isEqualTo(400);
    assertThat(response.body).contains("is too big to fit in a single page");
  }

  private Response command(final String command, final JSONObject params) throws Exception {
    final HttpURLConnection connection =
        (HttpURLConnection) new URI(getServerHttpUrl("/api/v1/command/" + getDatabaseName())).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Content-Type", "application/json");
    final String credentials =
        Base64.getEncoder().encodeToString(("root:" + StaticBaseServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
    connection.setRequestProperty("Authorization", "Basic " + credentials);
    connection.setDoOutput(true);
    final JSONObject body = new JSONObject().put("language", "sql").put("command", command);
    if (params != null)
      body.put("params", params);
    try (final OutputStream out = connection.getOutputStream()) {
      out.write(body.toString().getBytes(StandardCharsets.UTF_8));
    }
    try {
      final int status = connection.getResponseCode();
      final InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
      return new Response(status, in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8));
    } finally {
      connection.disconnect();
    }
  }

  private record Response(int status, String body) {
  }
}
