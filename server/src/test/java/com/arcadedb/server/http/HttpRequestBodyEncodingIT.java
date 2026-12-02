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

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A request body that is not valid UTF-8 is refused with a 400 and writes nothing. The body was decoded with
 * {@code new String(bytes, UTF_8)}, which replaces every malformed byte sequence with U+FFFD, so a client that wrote its text in
 * another encoding (the declared {@code charset} of the Content-Type is not read, JSON is UTF-8) was answered 200 and the
 * database held replacement characters where the text had been. The same went for the JSONL and CSV bodies of {@code /batch}.
 */
class HttpRequestBodyEncodingIT extends BaseGraphServerTest {

  @Test
  void commandBodyWithInvalidUtf8IsRefusedAndNothingIsWritten() throws Exception {
    assertThat(send("/api/v1/command/" + getDatabaseName(), "application/json",
        json("{\"language\":\"sql\",\"command\":\"create document type Enc\"}")).statusCode()).isEqualTo(200);

    // "caf\u00e9" written in ISO-8859-1: the byte E9 starts a three byte sequence in UTF-8 and is not followed by two of them
    final byte[] latin1 = bytes("{\"language\":\"sql\",\"command\":\"insert into Enc set s = :s\",\"params\":{\"s\":\"caf",
        new byte[] { (byte) 0xE9 }, "\"}}");
    final HttpResponse<String> response = send("/api/v1/command/" + getDatabaseName(), "application/json; charset=iso-8859-1",
        latin1);
    assertThat(response.statusCode()).isEqualTo(400);
    assertThat(response.body()).contains("UTF-8");

    assertThat(count("Enc")).isZero();
  }

  @Test
  void commandBodyWithValidNonAsciiTextIsStoredAsSent() throws Exception {
    assertThat(send("/api/v1/command/" + getDatabaseName(), "application/json",
        json("{\"language\":\"sql\",\"command\":\"create document type Enc\"}")).statusCode()).isEqualTo(200);

    // a U+FFFD the client really sent is valid UTF-8 and stays, whatever else the body holds
    final String text = "caf\u00e9 \u65e5\u672c \uD83D\uDE00 \uFFFD";
    final HttpResponse<String> response = send("/api/v1/command/" + getDatabaseName(), "application/json", json(
        new JSONObject().put("language", "sql").put("command", "insert into Enc set s = :s").put("params",
            new JSONObject().put("s", text)).toString()));
    assertThat(response.statusCode()).isEqualTo(200);

    final JSONObject stored = new JSONObject(send("/api/v1/query/" + getDatabaseName(), "application/json",
        json("{\"language\":\"sql\",\"command\":\"select s from Enc\"}")).body());
    assertThat(stored.getJSONArray("result").getJSONObject(0).getString("s")).isEqualTo(text);
  }

  @Test
  void batchBodyWithInvalidUtf8IsRefusedAndNothingIsLoaded() throws Exception {
    assertThat(send("/api/v1/command/" + getDatabaseName(), "application/json",
        json("{\"language\":\"sql\",\"command\":\"create vertex type EncV\"}")).statusCode()).isEqualTo(200);

    final byte[] body = bytes("{\"@type\":\"vertex\",\"@class\":\"EncV\",\"s\":\"caf", new byte[] { (byte) 0xE9 }, "\"}\n");
    final HttpResponse<String> response = send("/api/v1/batch/" + getDatabaseName(), "application/x-ndjson", body);
    assertThat(response.statusCode()).isEqualTo(400);
    assertThat(response.body()).contains("UTF-8");

    assertThat(count("EncV")).isZero();
  }

  private long count(final String type) throws Exception {
    final JSONObject result = new JSONObject(send("/api/v1/query/" + getDatabaseName(), "application/json",
        json("{\"language\":\"sql\",\"command\":\"select count(*) as c from " + type + "\"}")).body());
    return result.getJSONArray("result").getJSONObject(0).getLong("c");
  }

  private static byte[] json(final String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  private static byte[] bytes(final String head, final byte[] middle, final String tail) throws Exception {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    out.write(head.getBytes(StandardCharsets.UTF_8));
    out.write(middle);
    out.write(tail.getBytes(StandardCharsets.UTF_8));
    return out.toByteArray();
  }

  private HttpResponse<String> send(final String path, final String contentType, final byte[] body) throws Exception {
    return HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(getServerHttpUrl(path)))
        .header("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", contentType).POST(HttpRequest.BodyPublishers.ofByteArray(body)).build(),
        HttpResponse.BodyHandlers.ofString());
  }
}
