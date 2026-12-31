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
import com.arcadedb.mcp.MCPToolArgumentException;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.mcp.MCPConfiguration;
import com.arcadedb.mcp.MCPDispatcher;
import com.arcadedb.mcp.MCPRefusalException;
import com.arcadedb.server.http.handler.ResponseHeap;
import com.arcadedb.server.security.ServerSecurityUser;

import java.util.Collections;

/**
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class QueryTool {

  private static final int DEFAULT_LIMIT = 1000;
  /**
   * Upper bound on the requested window (issue #6762): every row is accumulated into an in-memory JSONArray before
   * anything is returned, so an unbounded 'limit' turns one call into a whole-database materialization.
   */
  private static final int MAX_LIMIT     = 100_000;

  public static JSONObject getDefinition() {
    return new JSONObject()
        .put("name", "query")
        // Open world: a read-only Cypher LOAD CSV fetches remote URLs unless the server disabled it
        .put("annotations", MCPToolUtils.annotations("Run a read-only query", true, false, true, true))
        .put("description",
            """
            Execute a read-only (idempotent) query against an ArcadeDB database. Use this for SELECT, MATCH, and other read operations. \
            Prefer OpenCypher (language: 'cypher') unless SQL is explicitly requested.""")
        .put("inputSchema", new JSONObject()
            .put("type", "object")
            .put("properties", new JSONObject()
                .put("database", new JSONObject()
                    .put("type", "string")
                    .put("description", "The name of the database to query"))
                .put("language", new JSONObject()
                    .put("type", "string")
                    .put("description", "Query language: 'sql', 'cypher', 'gremlin', 'graphql', 'mongo'")
                    .put("default", "cypher"))
                .put("query", new JSONObject()
                    .put("type", "string")
                    .put("description", "The query to execute"))
                .put("limit", new JSONObject()
                    .put("type", "integer")
                    .put("description",
                        "Maximum number of results to return (default: " + DEFAULT_LIMIT + ", maximum: " + MAX_LIMIT
                            + ")")
                    .put("minimum", 1)
                    .put("maximum", MAX_LIMIT)))
            .put("required", new JSONArray().put("database").put("query")));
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
    final String language = MCPToolUtils.optionalString(args, "language", "cypher");
    final String query = MCPToolUtils.requireString(args, "query");
    final int limit = MCPToolUtils.intArgument(args, "limit", DEFAULT_LIMIT);
    if (limit < 1 || limit > MAX_LIMIT)
      throw new MCPToolArgumentException("'limit' must be between 1 and " + MAX_LIMIT);

    final MCPToolUtils.DatabaseAccess access = MCPToolUtils.resolveDatabase(
        server, user, databaseName, config, MCPToolUtils.RequiredAccess.READ);
    final Database database = access.database();

    // Verify the query is actually read-only using semantic analysis: idempotent, and no operation type but a read
    final QueryEngine engine = MCPToolUtils.analyzableQueryEngine(database, language);
    final QueryEngine.AnalyzedQuery analyzed = engine.analyze(query);
    if (!analyzed.writesNothing())
      throw new MCPRefusalException(
          "Query contains write operations. Use execute_command tool instead of query tool");

    final JsonSerializer serializer = JsonSerializer.createJsonSerializer()
        .setIncludeVertexEdges(false)
        .setUseCollectionSize(false)
        .setUseCollectionSizeForEdges(false);

    // Reuse the already-parsed statement when possible (SQL). For other engines (Cypher, Gremlin,
    // GraphQL) analyzed.execute() returns null and the query is re-parsed by database.query().
    final JSONArray records = new JSONArray();
    final ResultSet analyzedResultSet = analyzed.execute(Collections.emptyMap());
    try (final ResultSet resultSet = analyzedResultSet != null ? analyzedResultSet : database.query(language, query)) {
      int count = 0;
      while (resultSet.hasNext() && count < limit) {
        final Result row = resultSet.next();
        records.put(serializer.serializeResult(database, row, heap.encodingBudget(database)));
        count++;
      }
    }

    final JSONObject result = new JSONObject();
    result.put("records", records);
    result.put("count", records.length());
    return result;
  }
}
