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
import com.arcadedb.server.security.SecurityBackupDocument;
import com.arcadedb.server.security.SecurityImportResult;
import io.undertow.server.HttpServerExchange;

/**
 * {@code GET /server/security/export}: the users, groups and API tokens as one document, password hashes included, which is what
 * {@link PostSecurityImportHandler} takes (issue #15716). The document is the whole answer, so what a client saves is what it
 * sends back.
 */
public class GetSecurityExportHandler extends AbstractSecurityDocumentHandler {

  public GetSecurityExportHandler(final HttpServer httpServer) {
    super(httpServer, SecretOperation.SECURITY_EXPORT);
  }

  @Override
  protected Outcome run(final HttpServerExchange exchange, final JSONObject payload) {
    final JSONObject document = controlPlane.exportSecurity();
    return new Outcome(new ExecutionResponse(200, document.toString()),
        SecurityImportResult.describeCompleted(document.getJSONArray("users").length(),
            SecurityBackupDocument.countGroups(document.getJSONObject("groups")),
            document.getJSONObject("apiTokens").getJSONArray("tokens").length()));
  }
}
