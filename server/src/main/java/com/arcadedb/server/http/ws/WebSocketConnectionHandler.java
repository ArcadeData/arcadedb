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

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.handler.AbstractServerHttpHandler;
import com.arcadedb.server.http.handler.ExecutionResponse;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.HeaderMap;
import io.undertow.util.Headers;
import io.undertow.util.Methods;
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
   * True when the request asks for a websocket handshake (a GET with the {@code Sec-WebSocket-Key} and
   * {@code Sec-WebSocket-Version} headers) and carries no {@code Upgrade} header. It is the one handshake
   * {@code HttpServerExchange.upgradeChannel} refuses by throwing (an {@link IllegalStateException}, "UT000133"), where
   * every other malformed one is passed on and answered with a 4xx.
   */
  private static boolean isHandshakeWithoutUpgradeHeader(final HttpServerExchange exchange) {
    if (!Methods.GET.equals(exchange.getRequestMethod()))
      return false;
    final HeaderMap headers = exchange.getRequestHeaders();
    return !headers.contains(Headers.UPGRADE) && headers.contains(Headers.SEC_WEB_SOCKET_KEY) && headers.contains(
        Headers.SEC_WEB_SOCKET_VERSION);
  }

  @Override
  protected ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
      final JSONObject payload) throws Exception {
    // The mistake is the caller's, so it is refused here with the 400 the websocket handshake itself answers. Left to
    // Undertow it is an IllegalStateException, which the error ladder answers as a 500 "Internal error" (issue #14119).
    // Checked ahead of the delegation rather than caught around it: an IllegalStateException raised anywhere else in
    // the handshake is a server fault and must stay one.
    if (isHandshakeWithoutUpgradeHeader(exchange))
      return new ExecutionResponse(400,
          error2json("Invalid websocket handshake", "The request has no Upgrade header", null, null, null));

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
    handler.handleRequest(exchange);
    return null;
  }
}
