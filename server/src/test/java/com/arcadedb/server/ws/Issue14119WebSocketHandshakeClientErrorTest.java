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

import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14119: a websocket handshake that asks for the upgrade the wrong way was answered with
 * HTTP 500 "Internal error".
 * <p>
 * Undertow refuses a handshake it does not accept by throwing an {@link IllegalStateException}, and
 * {@code WebSocketConnectionHandler} let it escape: the error ladder has an arm for an
 * {@link IllegalArgumentException} but none for that one, so the request reached its last resort and the client was
 * told the server broke. Every other malformed handshake of the same route is refused with a 4xx, so the shape of the
 * answer must not depend on which header the client left out.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue14119WebSocketHandshakeClientErrorTest extends BaseGraphServerTest {

  @Test
  void aHandshakeWithoutTheUpgradeHeaderIsNotAServerFault() throws Exception {
    final String response = handshake(false, true, true);

    assertThat(response).as("the status line of the answer").contains("HTTP/1.1");
    final int status = Integer.parseInt(response.split(" ")[1]);
    assertThat(status).as("a malformed handshake must not be a server fault").isLessThan(500);
    assertThat(status).as("a malformed handshake is refused with a 4xx").isGreaterThanOrEqualTo(400);
  }

  @Test
  void theRefusalDoesNotCarryTheUndertowInternalCode() throws Exception {
    final String response = handshake(false, true, true);

    assertThat(response).doesNotContain("UT000133");
  }

  @Test
  void aCompleteHandshakeIsStillAccepted() throws Exception {
    final String response = handshake(true, true, true);

    assertThat(response).contains("101");
  }

  /**
   * A raw handshake, so the test can send exactly the headers it means to send: the websocket client of the
   * helpers would refuse to build a malformed one.
   */
  private String handshake(final boolean withUpgrade, final boolean withKey, final boolean withVersion) throws Exception {
    final StringBuilder request = new StringBuilder();
    request.append("GET /ws HTTP/1.1\r\n");
    request.append("Host: 127.0.0.1:").append(getServer(0).getHttpServer().getPort()).append("\r\n");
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

    try (final Socket socket = new Socket("127.0.0.1", getServer(0).getHttpServer().getPort())) {
      socket.setSoTimeout(10_000);
      final OutputStream os = socket.getOutputStream();
      os.write(request.toString().getBytes(StandardCharsets.UTF_8));
      os.flush();

      final InputStream is = socket.getInputStream();
      final byte[] buffer = new byte[8192];
      final int read = is.read(buffer);
      return new String(buffer, 0, Math.max(read, 0), StandardCharsets.UTF_8);
    }
  }
}
