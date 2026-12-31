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
package com.arcadedb.server.http.handler;

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.RetryLaterException;
import com.arcadedb.server.security.ServerSecurityUser;
import io.micrometer.core.instrument.Metrics;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.HeaderValues;

/**
 * Handles POST /api/v1/logout endpoint.
 * <p>
 * Invalidates an authentication token so it can no longer be used for requests.
 * The token must be provided via the Authorization: Bearer header.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 * @see <a href="https://github.com/ArcadeData/arcadedb/issues/1691">GitHub Issue #1691</a>
 */
public class PostLogoutHandler extends AbstractServerHttpHandler {
  private static final long RETRY_AFTER_SECONDS = 1L;

  public PostLogoutHandler(final HttpServer httpServer) {
    super(httpServer);
  }

  /**
   * Revoking the token also tells every peer of a cluster to drop its copy, a synchronous RPC to each of them bounded by
   * the proxy connect timeout: far too long to hold an Undertow IO thread, which serves every other connection multiplexed
   * onto it (issue #9849).
   */
  @Override
  protected boolean mustExecuteOnWorkerThread() {
    return true;
  }

  @Override
  protected ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
      final JSONObject payload) {
    // Get token from Authorization: Bearer header
    final HeaderValues authorization = exchange.getRequestHeaders().get("Authorization");
    if (authorization != null && !authorization.isEmpty()) {
      final String auth = authorization.getFirst();
      if (hasAuthorizationScheme(auth, AUTHORIZATION_BEARER)) {
        final String token = auth.substring(AUTHORIZATION_BEARER.length()).trim();
        // The other nodes of a cluster may hold a copy of this session (issue #7424): those are dropped too, so a
        // logout is a logout wherever the load balancer sends the next request. When another node issued the session
        // and did not confirm, the logout is not complete: the client is told to repeat it rather than answered 204.
        if (!httpServer.getClusterAuthSessionResolver().revoke(token))
          throw new RetryLaterException(
              "The logout is not complete: the server that issued the session did not confirm it, please retry",
              RETRY_AFTER_SECONDS);
      }
    }

    Metrics.counter("http.logout").increment();

    return new ExecutionResponse(204, "");
  }
}
