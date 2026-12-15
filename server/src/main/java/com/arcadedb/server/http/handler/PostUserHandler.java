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
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.server.HttpServerExchange;

import java.io.IOException;

/**
 * {@code POST /server/users}: creates a server user.
 * <p>
 * On an HA cluster the request is forwarded to the leader first: creating a user submits a Raft entry
 * (through {@link ServerSecurity#createUserClusterWide}), which a follower must not do. The equivalent
 * {@code POST /server} {@code create user} command has always forwarded; this route did not, which made the
 * behaviour of one HTTP API depend on which of its two routes the client picked (issue #7380).
 * <p>
 * The validation and the creation are the ones {@link ServerControlPlane#createUser} runs, the same the
 * {@code create user} server command runs: the two routes are one operation with two spellings and must not
 * answer differently for the same request (issue #14075).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class PostUserHandler extends AbstractServerHttpHandler {

  private final ServerControlPlane controlPlane;

  public PostUserHandler(final HttpServer httpServer) {
    super(httpServer);
    this.controlPlane = new ServerControlPlane(httpServer.getServer());
  }

  @Override
  protected ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
      final JSONObject payload) throws IOException {
    checkRootUser(user);

    // Before any validation, exactly as the POST /server 'create user' command forwards before parsing its
    // target: the leader is the node that decides whether this request is well formed, so that the answer a
    // client gets does not depend on which node it happened to reach.
    final ExecutionResponse forwarded = httpServer.getLeaderCommandForwarder()
        .forwardIfReplica(exchange, user, LeaderCommandForwarder.currentPathWithQuery(exchange),
            payload != null ? payload.toString() : null);
    if (forwarded != null)
      return forwarded;

    if (payload == null)
      return new ExecutionResponse(400, new JSONObject().put("error", "Request body is required").toString());

    // The same validation, and the same creation, the 'create user' server command runs: the two routes are one
    // operation with two spellings, so they must not answer differently for the same request (issue #14075).
    //
    // Only the three keys a user is made of are taken from the body, as this route always did: copying the whole
    // client document would start persisting whatever else it carries into the users file. A missing name or
    // password is passed on as empty, so the shared validation refuses it with a 400 like any other bad value.
    final String name = payload.getString("name", "");
    final String password = payload.getString("password", "");

    // The refusal is answered here, with its reason as the error: left to the generic mapping of an
    // IllegalArgumentException the reason would travel in 'detail' only, which production mode conceals, and this
    // route has always told its caller what to fix.
    try {
      controlPlane.validateNewUser(name, password);
    } catch (final IllegalArgumentException e) {
      return new ExecutionResponse(400, new JSONObject().put("error", e.getMessage()).toString());
    }

    final JSONObject userConfig = new JSONObject();
    userConfig.put("name", name);
    userConfig.put("password", password);
    userConfig.put("databases", payload.has("databases") ? payload.getJSONObject("databases") : new JSONObject());

    // Cluster-aware: on an HA cluster this replicates as a Raft entry so every peer applies the new user.
    // Calling security.createUser() directly created it only on the node that served the request, silently
    // diverging the cluster's security state (issue #6808).
    controlPlane.createUser(userConfig);

    final JSONObject response = new JSONObject();
    response.put("result", "User '" + name + "' created");
    return new ExecutionResponse(201, response.toString());
  }

  @Override
  protected boolean mustExecuteOnWorkerThread() {
    return true;
  }
}
