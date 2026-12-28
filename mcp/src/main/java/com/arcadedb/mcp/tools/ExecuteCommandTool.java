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
import com.arcadedb.query.OperationType;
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
import com.arcadedb.mcp.MCPPermissions;
import com.arcadedb.server.http.handler.ResponseHeap;
import com.arcadedb.server.security.ServerSecurityUser;

import java.util.Collections;
import java.util.Set;

/**
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class ExecuteCommandTool {

  private static final int DEFAULT_LIMIT = 1000;
  /** Same reason as {@link QueryTool}: the result rows are accumulated in memory before the reply (issue #6762). */
  private static final int MAX_LIMIT     = 100_000;

  public static JSONObject getDefinition() {
    return new JSONObject()
        .put("name", "execute_command")
        // Open world: LOAD CSV and IMPORT DATABASE fetch remote URLs unless the server disabled them
        .put("annotations", MCPToolUtils.annotations("Execute a command", false, true, false, true))
        .put("description",
            """
            Execute a non-idempotent command against an ArcadeDB database. Use this for INSERT, UPDATE, DELETE, CREATE TYPE, and other write operations. \
            Prefer OpenCypher (language: 'cypher') unless SQL is explicitly requested.""")
        .put("inputSchema", new JSONObject()
            .put("type", "object")
            .put("properties", new JSONObject()
                .put("database", new JSONObject()
                    .put("type", "string")
                    .put("description", "The name of the database"))
                .put("language", new JSONObject()
                    .put("type", "string")
                    .put("description", "Command language: 'sql', 'cypher', 'gremlin', 'graphql', 'mongo'")
                    .put("default", "cypher"))
                .put("command", new JSONObject()
                    .put("type", "string")
                    .put("description", "The command to execute"))
                .put("limit", new JSONObject()
                    .put("type", "integer")
                    .put("description",
                        "Maximum number of results to return (default: " + DEFAULT_LIMIT + ", maximum: " + MAX_LIMIT
                            + ")")
                    .put("minimum", 1)
                    .put("maximum", MAX_LIMIT)))
            .put("required", new JSONArray().put("database").put("command")));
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
    final String command = MCPToolUtils.requireString(args, "command");
    final int limit = MCPToolUtils.intArgument(args, "limit", DEFAULT_LIMIT);
    if (limit < 1 || limit > MAX_LIMIT)
      throw new MCPToolArgumentException("'limit' must be between 1 and " + MAX_LIMIT);

    final MCPToolUtils.DatabaseAccess access = MCPToolUtils.resolveDatabase(
        server, user, databaseName, config, MCPToolUtils.RequiredAccess.ACCESS);
    final Database database = access.database();

    // Analyze once for both permission checking and execution (avoids double parsing)
    final QueryEngine engine = MCPToolUtils.analyzableQueryEngine(database, language);
    final QueryEngine.AnalyzedQuery analyzed = engine.analyze(command);
    checkPermission(analyzed.getOperationTypes(), access.permissions());

    // Each call runs in a transaction of its own, so a BEGIN, COMMIT or ROLLBACK would act on that one call alone, be answered OK and
    // change nothing for the next call (issues #12202, #12232)
    if (analyzed.isTransactionControl())
      throw new MCPToolArgumentException("'" + command.trim() + "' cannot run as a command of its own: each execute_command call runs in "
          + "its own transaction, which it would begin, commit or roll back alone. Send the statements that must commit or roll back "
          + "together in one call, as one 'sqlscript' command");

    final JsonSerializer serializer = JsonSerializer.createJsonSerializer()
        .setIncludeVertexEdges(false)
        .setUseCollectionSize(false)
        .setUseCollectionSizeForEdges(false);

    // Reuse the already-parsed statement when possible (SQL). For other engines (Cypher, Gremlin,
    // GraphQL) analyzed.execute() returns null and the command is re-parsed by database.command().
    // The rows are collected per ATTEMPT and only the committed attempt's are returned: see
    // MCPToolUtils.collectInTransaction for why an accumulator that outlives a retry lies (issue #7904). The
    // 'limit' cap is counted on that per-attempt array for the same reason - as a local of the block it
    // restarted at 0 on every attempt while the rows it caps accumulated, so two attempts could return 2 x limit.
    // With reads denied the command runs the same, and the reply carries the affected count alone
    final boolean withRecords = access.permissions().isAllowReads();
    final long[] affected = new long[1];
    final JSONArray records = MCPToolUtils.collectInTransaction(database, heap, attemptRecords -> {
      final ResultSet analyzedResultSet = analyzed.execute(Collections.emptyMap());
      try (final ResultSet resultSet = analyzedResultSet != null ? analyzedResultSet : database.command(language, command)) {
        if (withRecords)
          while (resultSet.hasNext() && attemptRecords.length() < limit) {
            final Result row = resultSet.next();
            attemptRecords.put(serializer.serializeResult(database, row, heap.encodingBudget(database)));
          }
        else
          affected[0] = MCPToolUtils.countAffected(resultSet, analyzed.returnsAcknowledgementOnly(), limit);
      }
    });

    final JSONObject result = new JSONObject();
    result.put("records", records);
    result.put("count", withRecords ? records.length() : affected[0]);
    return result;
  }

  /**
   * Checks MCP permissions using semantic, parser-based operation type detection.
   * Uses the query engine's analyze() method to determine the actual operation types
   * from the parsed AST, avoiding text-based pattern matching vulnerabilities.
   *
   * @param database    the database to use for query analysis
   * @param command     the command text
   * @param language    the query language
   * @param permissions MCP permission settings
   */
  public static void checkPermission(final Database database, final String command, final String language,
      final MCPPermissions permissions) {
    final Set<OperationType> operationTypes = getOperationTypes(database, command, language);
    checkPermission(operationTypes, permissions);
  }

  /**
   * Checks MCP permissions against a set of operation types.
   */
  public static void checkPermission(final Set<OperationType> operationTypes, final MCPPermissions permissions) {
    for (final OperationType op : operationTypes) {
      switch (op) {
      case CREATE:
        if (!permissions.isAllowInsert())
          throw new MCPRefusalException("Insert operations are not allowed by MCP configuration");
        break;
      case UPDATE:
        if (!permissions.isAllowUpdate())
          throw new MCPRefusalException("Update operations are not allowed by MCP configuration");
        break;
      case DELETE:
        if (!permissions.isAllowDelete())
          throw new MCPRefusalException("Delete operations are not allowed by MCP configuration");
        break;
      case SCHEMA:
        if (!permissions.isAllowSchemaChange())
          throw new MCPRefusalException("Schema change operations are not allowed by MCP configuration");
        break;
      case ADMIN:
        if (!permissions.isAllowAdmin())
          throw new MCPRefusalException("Admin operations are not allowed by MCP configuration");
        break;
      case READ:
        if (!permissions.isAllowReads())
          throw new MCPRefusalException("Read operations are not allowed by MCP configuration");
        break;
      }
    }
  }

  /**
   * Returns the set of operation types for a command using semantic analysis.
   * Delegates to the query engine's parser/AST for accurate classification.
   *
   * @param database the database to use for query analysis
   * @param command  the command text
   * @param language the query language
   * @return the set of operation types
   */
  public static Set<OperationType> getOperationTypes(final Database database, final String command, final String language) {
    final QueryEngine engine = MCPToolUtils.analyzableQueryEngine(database, language);
    final QueryEngine.AnalyzedQuery analyzed = engine.analyze(command);
    return analyzed.getOperationTypes();
  }
}
