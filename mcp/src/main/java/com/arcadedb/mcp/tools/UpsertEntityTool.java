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
package com.arcadedb.mcp.tools;

import com.arcadedb.database.Database;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.mcp.MCPConfiguration;
import com.arcadedb.mcp.MCPDispatcher;
import com.arcadedb.server.http.handler.ResponseHeap;
import com.arcadedb.server.security.ServerSecurityUser;

import java.util.HashMap;
import java.util.Map;

public class UpsertEntityTool {

  public static JSONObject getDefinition() {
    return new JSONObject()
        .put("name", "upsert_entity")
        // Not idempotent: 'setProperties' may rewrite a match key, and the next call with the same keys then creates a new vertex
        .put("annotations", MCPToolUtils.annotations("Create or update a vertex", false, true, false, false))
        .put("description",
            """
            Create or update a single vertex addressed by a match key, without duplicating it. The record is matched \
            (or created) by the 'matchKeys' property:value pairs, then any 'setProperties' are written. Repeated calls \
            with identical 'matchKeys' resolve to the same vertex. Values are bound as parameters, so they are safe to \
            pass verbatim. Requires both insert and update permission. For no-duplicate behavior under concurrent \
            calls, and to avoid a full type scan per call, create a UNIQUE index on the 'matchKeys' properties; \
            without one the match is a full scan and concurrent upserts with the same keys can still both create.""")
        .put("inputSchema", new JSONObject()
            .put("type", "object")
            .put("properties", new JSONObject()
                .put("database", new JSONObject()
                    .put("type", "string")
                    .put("description", "The name of the database"))
                .put("typeName", new JSONObject()
                    .put("type", "string")
                    .put("description", "The vertex type. Created automatically if it does not exist, when the MCP configuration allows schema changes (allowSchemaChange)"))
                .put("matchKeys", new JSONObject()
                    .put("type", "object")
                    .put("description", "property:value pairs used as the match/merge key; must be non-empty. Values should be scalars"))
                .put("setProperties", new JSONObject()
                    .put("type", "object")
                    .put("description", "property:value pairs to write on the matched or created vertex. Values should be scalars")))
            .put("required", new JSONArray().put("database").put("typeName").put("matchKeys")));
  }

  /** Charges the answer only while it is built: for a caller that does not keep it accounted while it is sent. */
  public static JSONObject execute(final ArcadeDBServer server, final ServerSecurityUser user, final JSONObject args,
      final MCPConfiguration config) {
    try (final ResponseHeap heap = new ResponseHeap(MCPDispatcher.HEAP_OPERATION)) {
      return execute(server, user, args, config, heap);
    }
  }

  /**
   * @param heap what the answer is charged to while it is built, until the caller has sent it
   */
  public static JSONObject execute(final ArcadeDBServer server, final ServerSecurityUser user, final JSONObject args,
      final MCPConfiguration config, final ResponseHeap heap) {
    final String databaseName = MCPToolUtils.requireString(args, "database");
    final String typeName = MCPToolUtils.requireString(args, "typeName");
    final JSONObject matchKeys = MCPToolUtils.requireNonEmptyObject(args, "matchKeys");
    final JSONObject setProperties = MCPToolUtils.optionalObject(args, "setProperties");

    final MCPToolUtils.DatabaseAccess access = MCPToolUtils.resolveDatabase(
        server, user, databaseName, config, MCPToolUtils.RequiredAccess.ACCESS);
    final Database database = access.database();

    final Map<String, Object> params = new HashMap<>();
    final StringBuilder cypher = new StringBuilder();
    MCPToolUtils.appendNodeMerge(cypher, params, "n", typeName, matchKeys, "m");

    if (setProperties != null && setProperties.length() > 0)
      MCPToolUtils.appendSetClause(cypher, params, "n", setProperties, "s");
    cypher.append(" RETURN n");

    return MCPToolUtils.executeParameterizedWrite(database, cypher.toString(), params, access.permissions(), heap);
  }
}
