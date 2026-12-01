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
package com.arcadedb.server.http.ws;

import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.handler.AbstractServerHttpHandler;
import com.arcadedb.server.http.handler.ExecutionResponse;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.server.HttpServerExchange;
import io.undertow.websockets.WebSocketConnectionCallback;
import io.undertow.websockets.WebSocketProtocolHandshakeHandler;

import java.util.UUID;

public class WebSocketConnectionHandler extends AbstractServerHttpHandler {
  private final WebSocketEventBus webSocketEventBus;

  public WebSocketConnectionHandler(final HttpServer httpServer, final WebSocketEventBus webSocketEventBus) {
    super(httpServer);
    this.webSocketEventBus = webSocketEventBus;
  }

  /**
   * The text of the refusal Undertow raises, without its internal code: the code ("UT000133") is what the server log
   * carries, and the client is given what it has to fix.
   */
  private static String handshakeRefusal(final IllegalStateException e) {
    final String message = e.getMessage() != null ? e.getMessage() : "the handshake is not valid";
    return message.replaceFirst("^UT\\d+:\\s*", "");
  }

  @Override
  protected ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
      final JSONObject payload) throws Exception {
    final var handler = new WebSocketProtocolHandshakeHandler((WebSocketConnectionCallback) (webSocketHttpExchange, channel) -> {
      final var listener = new WebSocketReceiveListener(this.httpServer, webSocketEventBus);
      // Bound to its channel before receives are resumed, so the very first frame's heap budget is already
      // answerable rather than being guessed from the frame's own action string (issue #7909).
      listener.attachTo(channel);
      channel.getReceiveSetter().set(listener);
      channel.setAttribute(WebSocketEventBus.CHANNEL_ID, UUID.randomUUID());
      // Retain the authenticated identity so SUBSCRIBE can enforce per-database authorization.
      channel.setAttribute(WebSocketEventBus.USER, user);
      channel.resumeReceives();
    });
    try {
      handler.handleRequest(exchange);
    } catch (final IllegalStateException e) {
      // Undertow refuses a handshake it does not accept (a missing Upgrade header, a missing Sec-WebSocket-Key) with an
      // IllegalStateException. The mistake is the caller's, and the error ladder would answer it as a 500 "Internal
      // error" (issue #14119): every other malformed handshake of this route is refused with a 4xx, so the shape of the
      // answer must not depend on which header the client left out.
      throw new CommandParsingException("Invalid websocket handshake: " + handshakeRefusal(e));
    }
    return null;
  }
}
