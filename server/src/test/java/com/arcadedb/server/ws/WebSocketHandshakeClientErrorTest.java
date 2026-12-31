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
package com.arcadedb.server.ws;

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14119: a websocket handshake that carries every websocket header but the {@code Upgrade}
 * one was answered with HTTP 500 "Internal error".
 * <p>
 * Undertow refuses that handshake by throwing an {@link IllegalStateException} ("UT000133") out of
 * {@code HttpServerExchange.upgradeChannel}, and {@code WebSocketConnectionHandler} handed it the exchange with no
 * guard: the error ladder has an arm for an {@link IllegalArgumentException} but none for that one, so the request
 * reached its last resort and the client was told the server broke. Every other malformed handshake of the same route
 * is refused with a 4xx, so the shape of the answer must not depend on which header the client left out.
 */
// Regression: #14119 a handshake without the Upgrade header is the caller's mistake, not an "Internal error"
class WebSocketHandshakeClientErrorTest extends BaseGraphServerTest {

  @Test
  void aHandshakeWithoutTheUpgradeHeaderIsABadRequest() throws Exception {
    final Answer answer = handshake(false, true, true);

    assertThat(answer.status).as(answer.body).isEqualTo(400);
    final JSONObject json = new JSONObject(answer.body);
    assertThat(json.getString("error", "")).isEqualTo("Invalid websocket handshake");
    assertThat(json.getString("detail", "")).isEqualTo("The request has no Upgrade header");
    // neither the Undertow internal code nor its exception is the client's business
    assertThat(answer.body).doesNotContain("UT000133").doesNotContain("IllegalStateException");
  }

  @Test
  void aCompleteHandshakeIsStillAccepted() throws Exception {
    assertThat(handshake(true, true, true).status).isEqualTo(101);
  }

  // The refusals the route already answered: the guard for the missing Upgrade header must not change them
  @Test
  void aHandshakeWithoutTheKeyOrTheVersionIsStillNotFound() throws Exception {
    assertThat(handshake(true, false, true).status).isEqualTo(404);
    assertThat(handshake(true, true, false).status).isEqualTo(404);
    assertThat(handshake(false, false, true).status).isEqualTo(404);
    assertThat(handshake(false, true, false).status).isEqualTo(404);
  }

  private record Answer(int status, String body) {
  }

  /**
   * A raw handshake, so the test can send exactly the headers it means to send: the websocket client of the
   * helpers would refuse to build a malformed one.
   */
  private Answer handshake(final boolean withUpgrade, final boolean withKey, final boolean withVersion) throws Exception {
    final int port = getServerHttpPort();
    final StringBuilder request = new StringBuilder();
    request.append("GET /ws HTTP/1.1\r\n");
    request.append("Host: 127.0.0.1:").append(port).append("\r\n");
    request.append("Connection: Upgrade\r\n");
    if (withUpgrade)
      request.append("Upgrade: websocket\r\n");
    if (withKey)
      request.append("Sec-WebSocket-Key: ").append(Base64.getEncoder().encodeToString(new byte[16])).append("\r\n");
    if (withVersion)
      request.append("Sec-WebSocket-Version: 13\r\n");
    request.append("Authorization: Basic ").append(
        Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8))).append("\r\n");
    request.append("\r\n");

    try (final Socket socket = new Socket("127.0.0.1", port)) {
      socket.setSoTimeout(10_000);
      final OutputStream os = socket.getOutputStream();
      os.write(request.toString().getBytes(StandardCharsets.UTF_8));
      os.flush();

      // Line by line: one read() of the socket may return only a part of the answer
      final BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
      final String statusLine = reader.readLine();
      assertThat(statusLine).as("the status line of the answer").startsWith("HTTP/1.1 ");
      final int status = Integer.parseInt(statusLine.split(" ")[1]);

      int contentLength = 0;
      for (String header = reader.readLine(); header != null && !header.isEmpty(); header = reader.readLine())
        if (header.regionMatches(true, 0, "Content-Length:", 0, 15))
          contentLength = Integer.parseInt(header.substring(15).trim());

      // The answers of this test are ASCII, so the length in bytes is the length in characters
      final char[] body = new char[contentLength];
      int read = 0;
      while (read < contentLength) {
        final int n = reader.read(body, read, contentLength - read);
        if (n < 0)
          break;
        read += n;
      }
      return new Answer(status, new String(body, 0, read));
    }
  }
}
