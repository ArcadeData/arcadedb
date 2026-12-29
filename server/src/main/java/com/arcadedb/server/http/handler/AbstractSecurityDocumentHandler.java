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

import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.ErrorConcealment;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.Headers;

import java.io.IOException;
import java.util.logging.Level;

/**
 * What the export and the import of the security document share (issue #15716): only root, only over a connection that is safe for
 * the password hashes the document carries, on the leader of an HA cluster, never stored by a cache, and one log line for every
 * authenticated call, refused ones included. On a cluster the node that forwarded a call and the leader each write theirs.
 */
abstract class AbstractSecurityDocumentHandler extends AbstractServerHttpHandler {
  protected final ServerControlPlane controlPlane;
  private final   SecretOperation    operation;

  /** The answer of {@link #run}, and how the log line names it: without anything the document or the request says. */
  protected record Outcome(ExecutionResponse response, String description) {
  }

  protected AbstractSecurityDocumentHandler(final HttpServer httpServer, final SecretOperation operation) {
    super(httpServer);
    this.controlPlane = new ServerControlPlane(httpServer.getServer());
    this.operation = operation;
  }

  /** Runs the operation on this node. */
  protected abstract Outcome run(HttpServerExchange exchange, JSONObject payload);

  /** What the log line says of the options of the request, starting with a comma. */
  protected String describeOptions(final HttpServerExchange exchange) {
    return "";
  }

  /** Set before anything can answer, so that errors, and answers relayed from the leader, carry it too. */
  @Override
  public void handleRequest(final HttpServerExchange exchange) {
    exchange.getResponseHeaders().put(Headers.CACHE_CONTROL, "no-store");
    super.handleRequest(exchange);
  }

  @Override
  protected final ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
      final JSONObject payload) throws IOException {
    // What the log line says when the step that follows is the one that ends the call
    String outcome = "refused (not root)";
    try {
      checkRootUser(user);

      outcome = "refused (transport)";
      final ExecutionResponse refusal = PostApiTokenHandler.transportRefusal(exchange, httpServer.getServer().getConfiguration(),
          operation);
      if (refusal != null)
        return refusal;

      // Before any validation, like the other security routes: the answer does not depend on which node the client reached
      outcome = "not forwarded to the leader";
      final ExecutionResponse forwarded = httpServer.getLeaderCommandForwarder()
          .forwardSecretIfReplica(exchange, user, LeaderCommandForwarder.currentPathWithQuery(exchange),
              payload != null ? payload.toString() : null, operation);
      if (forwarded != null) {
        outcome = "forwarded to the leader (status " + forwarded.getCode() + ")";
        return forwarded;
      }

      outcome = "failed";
      final Outcome result = run(exchange, payload);
      outcome = result.description();
      return result.response();
    } catch (final ClusterCapabilityNotReadyException e) {
      outcome = "refused (cluster not ready)";
      throw e;
    } finally {
      LogManager.instance().log(this, Level.INFO, "Security %s %s: user '%s', remote address %s%s", operation.request, outcome,
          ErrorConcealment.printable(user.getName()),
          ErrorConcealment.printable(String.valueOf(exchange.getSourceAddress())), describeOptions(exchange));
    }
  }

  /**
   * A body that is no JSON object is not refused before {@link #execute}, which would leave the call without the check of the user
   * and without its log line. {@link #run} gets null for it: the import refuses it, and the export takes no body.
   */
  @Override
  protected boolean refusesMalformedPayload() {
    return false;
  }

  /** As {@link #refusesMalformedPayload}. */
  @Override
  protected boolean acceptsArrayPayload() {
    return true;
  }

  @Override
  protected boolean mustExecuteOnWorkerThread() {
    return true;
  }
}
