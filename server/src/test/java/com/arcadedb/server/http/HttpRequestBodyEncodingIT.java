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
import org.junit.jupiter.api.Timeout;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.zip.GZIPOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A request body that is not valid UTF-8 is refused with a 400 and writes nothing. The body was decoded with
 * {@code new String(bytes, UTF_8)}, which replaces every malformed byte sequence with U+FFFD, so a client that wrote its text in
 * another encoding (the declared {@code charset} of the Content-Type is not read, JSON is UTF-8) was answered 200 and the
 * database held replacement characters where the text had been. The same went for the JSONL and CSV bodies of {@code /batch}
 * and for the line-protocol body of the time series write route.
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

  /** Every shape of malformed UTF-8 the lenient decoder replaced, not only a byte of another encoding. */
  @Test
  void commandBodyWithAnyMalformedSequenceIsRefused() throws Exception {
    assertThat(send("/api/v1/command/" + getDatabaseName(), "application/json",
        json("{\"language\":\"sql\",\"command\":\"create document type Enc\"}")).statusCode()).isEqualTo(200);

    final byte[][] malformed = { //
        { (byte) 0xC0, (byte) 0xAF },              // overlong form of '/'
        { (byte) 0xED, (byte) 0xA0, (byte) 0x80 }, // the surrogate U+D800 encoded as UTF-8
        { (byte) 0x80 },                           // a continuation byte on its own
        { (byte) 0xE6, (byte) 0x97 },              // a three byte sequence missing its last byte
        { (byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80 } // past U+10FFFF
    };
    for (final byte[] sequence : malformed) {
      final HttpResponse<String> response = send("/api/v1/command/" + getDatabaseName(), "application/json",
          bytes("{\"language\":\"sql\",\"command\":\"insert into Enc set s = :s\",\"params\":{\"s\":\"x", sequence, "\"}}"));
      assertThat(response.statusCode()).as("sequence starting with %x", sequence[0]).isEqualTo(400);
      assertThat(response.body()).contains("UTF-8");
    }

    assertThat(count("Enc")).isZero();
  }

  /**
   * The refusal names the line that holds the sequence and counts every record before it: a decoder that throws from the read
   * meeting the sequence discards the valid lines decoded by that same read, so the counters fell short of what preceded it.
   */
  @Test
  void batchBodyWithInvalidUtf8OnALaterLineNamesThatLineAndCountsTheRecordsBeforeIt() throws Exception {
    assertThat(send("/api/v1/command/" + getDatabaseName(), "application/json",
        json("{\"language\":\"sql\",\"command\":\"create vertex type EncV\"}")).statusCode()).isEqualTo(200);

    final StringBuilder head = new StringBuilder();
    for (int i = 0; i < 3; i++)
      head.append("{\"@type\":\"vertex\",\"@class\":\"EncV\",\"s\":\"ok").append(i).append("\"}\n");
    head.append("{\"@type\":\"vertex\",\"@class\":\"EncV\",\"s\":\"caf");
    final byte[] body = bytes(head.toString(), new byte[] { (byte) 0xE9 },
        "\"}\n{\"@type\":\"vertex\",\"@class\":\"EncV\",\"s\":\"after\"}\n");

    // one vertex per flush, so the counter of the refusal is the number of records read before the line
    final HttpResponse<String> response = send("/api/v1/batch/" + getDatabaseName() + "?vertexBatchSize=1", "application/x-ndjson",
        body);
    assertThat(response.statusCode()).isEqualTo(400);

    final JSONObject error = new JSONObject(response.body());
    assertThat(error.getString("error")).contains("UTF-8").contains("line 4");
    assertThat(error.getLong("verticesCreated")).isEqualTo(3);
    assertThat(error.getLong("linesRead")).isEqualTo(4);

    // the line after the refused one was never loaded, and no record holds a replacement character
    assertThat(count("EncV where s = 'after'")).isZero();
    assertThat(count("EncV where s like 'caf%'")).isZero();
  }

  @Test
  void csvBatchBodyWithInvalidUtf8IsRefusedAtItsLine() throws Exception {
    assertThat(send("/api/v1/command/" + getDatabaseName(), "application/json",
        json("{\"language\":\"sql\",\"command\":\"create vertex type EncV\"}")).statusCode()).isEqualTo(200);

    final byte[] body = bytes("@type,@class,@id,s\nvertex,EncV,t1,ok\nvertex,EncV,t2,caf", new byte[] { (byte) 0xE9 }, "\n");
    final HttpResponse<String> response = send("/api/v1/batch/" + getDatabaseName() + "?vertexBatchSize=1", "text/csv", body);
    assertThat(response.statusCode()).isEqualTo(400);

    final JSONObject error = new JSONObject(response.body());
    assertThat(error.getString("error")).contains("UTF-8").contains("line 3");
    assertThat(error.getLong("verticesCreated")).isEqualTo(1);
    assertThat(count("EncV where s like 'caf%'")).isZero();
  }

  /**
   * Valid text is loaded as sent, including the two characters the refusal is built around: a U+FFFD the client really sent,
   * and U+10000, whose second UTF-16 unit is the character the batch reader marks a malformed sequence with.
   */
  @Test
  void batchBodyWithValidNonAsciiTextIsLoadedAsSent() throws Exception {
    assertThat(send("/api/v1/command/" + getDatabaseName(), "application/json",
        json("{\"language\":\"sql\",\"command\":\"create vertex type EncV\"}")).statusCode()).isEqualTo(200);

    final String text = "caf\u00e9 \u65e5\u672c \uD83D\uDE00 \uFFFD \uD800\uDC00\uD800\uDC00";
    final byte[] jsonl = (new JSONObject().put("@type", "vertex").put("@class", "EncV").put("s", text) + "\n").getBytes(
        StandardCharsets.UTF_8);
    assertThat(send("/api/v1/batch/" + getDatabaseName(), "application/x-ndjson", jsonl).statusCode()).isEqualTo(200);

    final byte[] csv = ("@type,@class,@id,s\nvertex,EncV,t1," + text + "\n").getBytes(StandardCharsets.UTF_8);
    assertThat(send("/api/v1/batch/" + getDatabaseName(), "text/csv", csv).statusCode()).isEqualTo(200);

    final JSONObject stored = new JSONObject(send("/api/v1/query/" + getDatabaseName(), "application/json",
        json("{\"language\":\"sql\",\"command\":\"select s from EncV\"}")).body());
    assertThat(stored.getJSONArray("result").length()).isEqualTo(2);
    for (int i = 0; i < 2; i++)
      assertThat(stored.getJSONArray("result").getJSONObject(i).getString("s")).isEqualTo(text);
  }

  /**
   * An upload cut inside a multi-byte character ends in a malformed sequence the client never wrote. It stays the truncated
   * upload it is (408, issue #5470) and is not blamed on the encoding of a file that is fine.
   */
  @Test
  @Timeout(60)
  void batchBodyCutInsideAMultiByteCharacterIsReportedAsTruncated() throws Exception {
    assertThat(send("/api/v1/command/" + getDatabaseName(), "application/json",
        json("{\"language\":\"sql\",\"command\":\"create vertex type EncV\"}")).statusCode()).isEqualTo(200);

    // the second record stops after the first two of the three bytes of U+65E5
    final byte[] sent = bytes("{\"@type\":\"vertex\",\"@class\":\"EncV\",\"s\":\"ok\"}\n{\"@type\":\"vertex\",\"@class\":\"EncV\",\"s\":\"",
        new byte[] { (byte) 0xE6, (byte) 0x97 }, "");
    final int port = getServerHttpPort(0);

    try (final Socket socket = new Socket("127.0.0.1", port)) {
      socket.setSoTimeout(30_000);
      final OutputStream out = socket.getOutputStream();
      out.write(("POST /api/v1/batch/" + getDatabaseName() + " HTTP/1.1\r\n" //
          + "Host: 127.0.0.1:" + port + "\r\n" //
          + "Authorization: " + authorization() + "\r\n" //
          + "Content-Type: application/x-ndjson\r\n" //
          + "Content-Length: " + (sent.length + 1000) + "\r\n\r\n").getBytes(StandardCharsets.UTF_8));
      out.write(sent);
      out.flush();
      socket.shutdownOutput();

      final BufferedReader raw = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
      assertThat(raw.readLine()).contains("408");
    }
  }

  /** The line-protocol body of the time series write route went through its own lenient decode, plain and gzip alike. */
  @Test
  void timeSeriesWriteBodyWithInvalidUtf8IsRefusedAndNothingIsWritten() throws Exception {
    assertThat(send("/api/v1/command/" + getDatabaseName(), "application/json", json(
        "{\"language\":\"sql\",\"command\":\"create timeseries type enc_ts timestamp ts tags (city STRING) fields (v DOUBLE)\"}"))
        .statusCode()).isEqualTo(200);

    final byte[] latin1 = bytes("enc_ts,city=caf", new byte[] { (byte) 0xE9 }, " v=1.0 1000000000\n");
    final String path = "/api/v1/ts/" + getDatabaseName() + "/write?precision=ns";

    final HttpResponse<String> plain = send(path, "text/plain", latin1);
    assertThat(plain.statusCode()).isEqualTo(400);
    assertThat(plain.body()).contains("UTF-8");

    final ByteArrayOutputStream compressed = new ByteArrayOutputStream();
    try (final GZIPOutputStream gzip = new GZIPOutputStream(compressed)) {
      gzip.write(latin1);
    }
    final HttpResponse<String> gzipped = HttpClient.newHttpClient().send(
        HttpRequest.newBuilder(URI.create(getServerHttpUrl(path))).header("Authorization", authorization())
            .header("Content-Type", "text/plain").header("Content-Encoding", "gzip")
            .POST(HttpRequest.BodyPublishers.ofByteArray(compressed.toByteArray())).build(), HttpResponse.BodyHandlers.ofString());
    assertThat(gzipped.statusCode()).isEqualTo(400);
    assertThat(gzipped.body()).contains("UTF-8");

    assertThat(count("enc_ts")).isZero();

    // the same line in UTF-8 is written, so the refusals above are about the bytes and nothing else
    assertThat(send(path, "text/plain", "enc_ts,city=caf\u00e9 v=1.0 1000000000\n".getBytes(StandardCharsets.UTF_8)).statusCode())
        .isEqualTo(204);
    assertThat(count("enc_ts where city = 'caf\u00e9'")).isEqualTo(1);
  }

  private static String authorization() {
    return "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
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
        .header("Authorization", authorization())
        .header("Content-Type", contentType).POST(HttpRequest.BodyPublishers.ofByteArray(body)).build(),
        HttpResponse.BodyHandlers.ofString());
  }
}
