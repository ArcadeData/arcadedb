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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.security.SecurityGroupsNotMergeableException;
import com.arcadedb.server.security.SecurityImportIncompleteException;
import com.arcadedb.server.security.SecurityImportMode;
import com.arcadedb.server.security.SecurityImportResult;
import io.undertow.server.HttpServerExchange;

/**
 * {@code POST /server/security/import?mode=merge|replace&includeRoot=false}: installs a document
 * {@link GetSecurityExportHandler} returned (issue #15716). A document that cannot be imported is a 400 with every reason, and
 * changes nothing. A cluster that is not ready for the groups, the first document, is the 409 a change of a group gets, and changes
 * nothing either. A merge that the groups in force on this server cannot take is a 409 too, which names their databases at fault
 * (issue #16287): nothing was changed, the request is not at fault, and sending it again does not help. An import that stopped
 * halfway is a 503 that names what is in force: the same request completes it.
 */
public class PostSecurityImportHandler extends AbstractSecurityDocumentHandler {
  private static final String MODE         = "mode";
  private static final String INCLUDE_ROOT = "includeRoot";

  public PostSecurityImportHandler(final HttpServer httpServer) {
    super(httpServer, SecretOperation.SECURITY_IMPORT);
  }

  @Override
  protected Outcome run(final HttpServerExchange exchange, final JSONObject payload) {
    if (payload == null)
      return refused("The request body must be a JSON object: the document the security export returns");

    final Boolean includeRoot = includeRoot(exchange);
    if (includeRoot == null)
      return refused("Invalid value of the parameter 'includeRoot': the allowed values are true and false");

    final SecurityImportResult result;
    try {
      result = controlPlane.importSecurity(payload, getQueryParameter(exchange, MODE), includeRoot);
    } catch (final IllegalArgumentException e) {
      return refused(e.getMessage());
    } catch (final SecurityGroupsNotMergeableException e) {
      // Not the 400 of a document that cannot be imported: the document is fine. Not a 5xx either, which a client or a proxy
      // sends again. The detail is sent in production mode too, as below: it names the entries root has to correct
      return new Outcome(new ExecutionResponse(409,
          error2json("The groups in force on this server cannot be merged with the security document", e.getMessage(), e, null,
              null)), "refused (groups in force not mergeable)");
    } catch (final SecurityImportIncompleteException e) {
      // The detail is sent in production mode too: only root gets it, who needs it to know what is in force
      return new Outcome(new ExecutionResponse(503,
          new JSONObject(error2json("The import of the security document is incomplete", e.getMessage(), e, null, null))
              .put("applied", new JSONArray(e.applied()))
              .put("unconfirmed", new JSONArray(e.unconfirmed()))
              .put("notApplied", new JSONArray(e.notApplied())).toString()),
          "incomplete (applied " + e.applied() + ", unconfirmed " + e.unconfirmed() + ", not applied " + e.notApplied() + ")");
    }

    return new Outcome(new ExecutionResponse(200, new JSONObject().put("result",
        new JSONObject().put("users", result.users()).put("groups", result.groups()).put("apiTokens", result.apiTokens())).toString()),
        SecurityImportResult.describeCompleted(result.users(), result.groups(), result.apiTokens()));
  }

  private static Outcome refused(final String error) {
    return new Outcome(new ExecutionResponse(400, new JSONObject().put("error", error).toString()), "refused (bad request)");
  }

  /** The parameter, false when it is absent, or null when its value is neither true nor false. */
  private Boolean includeRoot(final HttpServerExchange exchange) {
    final String value = getQueryParameter(exchange, INCLUDE_ROOT, "false");
    return "true".equalsIgnoreCase(value) ? Boolean.TRUE : "false".equalsIgnoreCase(value) ? Boolean.FALSE : null;
  }

  /** Names a value only when it is one of those allowed: any other text is the client's, and could be a secret. */
  @Override
  protected String describeOptions(final HttpServerExchange exchange) {
    final Boolean includeRoot = includeRoot(exchange);
    return ", mode " + SecurityImportMode.describe(getQueryParameter(exchange, MODE)) + ", includeRoot "
        + (includeRoot != null ? includeRoot : "invalid");
  }

  /**
   * The key of the replay cache does not hold the query, where the mode is: a request id used again would get the answer of an
   * import with other options. Running the same import again is safe.
   */
  @Override
  protected boolean bodyReachesIdempotencyKey() {
    return false;
  }
}
