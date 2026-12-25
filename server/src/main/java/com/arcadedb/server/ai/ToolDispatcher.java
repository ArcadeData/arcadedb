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
package com.arcadedb.server.ai;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ErrorConcealment;
import com.arcadedb.server.http.handler.ResponseHeap;
import com.arcadedb.server.info.SchemaInfo;
import com.arcadedb.server.info.ServerInfo;
import com.arcadedb.server.security.DatabaseUserContext;
import com.arcadedb.server.security.ServerSecurityUser;

import java.util.logging.Level;

/**
 * Executes the gateway's tool_call requests locally inside the ArcadeDB server,
 * so the AI gateway never has to make an inbound HTTP callback to the user's
 * network. Each tool is a thin wrapper over an existing in-process facility:
 * <ul>
 *   <li>{@code query_database} - read-only SQL/Cypher/Gremlin via {@code database.query()}</li>
 *   <li>{@code get_schema} - delegates to {@link SchemaInfo} (the legacy gateway only; the portal offers {@code get_type})</li>
 *   <li>{@code get_type} - everything about ONE type, see {@link AiSchemaDigest#typeDetail}</li>
 *   <li>{@code get_server_info} - delegates to {@link ServerInfo}</li>
 * </ul>
 * The returned String is the JSON the LLM sees; the wire shape mirrors what the
 * gateway used to fetch back over HTTP from {@code /api/v1/query/{db}} so we can
 * keep the prompt and tool definitions unchanged.
 */
public class ToolDispatcher {
  private static final int          MAX_RESULT_BYTES = 50_000;
  private final ArcadeDBServer      server;
  private final ServerSecurityUser  user;
  private final String              defaultDatabase;
  private final RunningQuery.Client client;

  public ToolDispatcher(final ArcadeDBServer server, final ServerSecurityUser user, final String defaultDatabase) {
    this(server, user, defaultDatabase, RunningQuery.Client.NONE);
  }

  /** @param client who the tools run for, as "list queries" shows it beside the user */
  public ToolDispatcher(final ArcadeDBServer server, final ServerSecurityUser user, final String defaultDatabase,
      final RunningQuery.Client client) {
    this.server = server;
    this.user = user;
    this.defaultDatabase = defaultDatabase;
    this.client = client;
  }

  /**
   * Executes the named tool and returns the JSON string to send back to the gateway.
   * Failures are returned as {@code {"error":"..."}} so the LLM can recover or wrap up
   * (matching the existing gateway-side error convention in services/llmService.js).
   */
  public String execute(final String toolName, final JSONObject args) {
    try {
      return switch (toolName) {
        case "query_database" -> executeQuery(args);
        case "get_schema" -> executeGetSchema(args);
        case "get_type" -> executeGetType(args);
        case "get_server_info", "server_status" -> executeServerInfo();
        default -> errorJson("Unknown tool: " + toolName);
      };
    } catch (final SecurityException e) {
      // The engine's refusal of a record or a type names the schema objects of the database: the placeholder in production mode,
      // with the detail in the server log, like every other surface
      return errorJson(ErrorConcealment.clientMessage(ErrorConcealment.isConcealing(server), this, "AI chat", e.getMessage(), e));
    } catch (final IllegalArgumentException e) {
      return errorJson(e.getMessage());
    } catch (final Exception e) {
      return errorJson(e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
    }
  }

  /**
   * {@link #execute} as the chat relays call it: whatever the tool does, the caller gets a result to hand back to the model.
   * The relay to the AI gateway answers every {@code tool_call} with this result on {@code /api/chat/tool_result}, and the
   * gateway's model loop stays paused on the call until it arrives: a tool that threw instead of returning left that loop
   * waiting for its own timeout (issue #8721). {@link #execute} already turns an {@link Exception} into an error result, but
   * not an {@link Error} (a {@link StackOverflowError} on a deeply nested query, an {@link AssertionError}), nor what an
   * override of it throws or returns. A {@link VirtualMachineError} other than a {@link StackOverflowError} (which the
   * unwinding has already recovered from) still escapes: the JVM is in no state to go on.
   *
   * @param args the tool's arguments, or {@code null} when the call carried arguments that are not a JSON object (see
   *             {@link #arguments}): answered with an error result, without running the tool
   */
  public final String executeSafely(final String toolName, final JSONObject args) {
    if (args == null)
      return errorJson("The arguments of tool '" + toolName
          + "' are not a JSON object, nor a string holding valid JSON for one: send them as a JSON object");
    try {
      final String result = execute(toolName, args);
      return result != null ? result : errorJson("Tool '" + toolName + "' returned no result");
    } catch (final StackOverflowError e) {
      return failed(toolName, e);
    } catch (final VirtualMachineError e) {
      throw e;
    } catch (final Throwable e) {
      return failed(toolName, e);
    }
  }

  private String failed(final String toolName, final Throwable e) {
    LogManager.instance().log(this, Level.WARNING, "AI tool '%s' threw instead of returning an error result", e, toolName);
    return errorJson("Tool '" + toolName + "' failed: " + (e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName()));
  }

  /**
   * The arguments of a tool call as the model sent them: a JSON object, or a string holding one (some models send the
   * arguments encoded). Missing, null or blank arguments are no arguments.
   *
   * @return {@code null} when the arguments are anything else, which {@link #executeSafely} answers with an error result
   */
  static JSONObject arguments(final JSONObject call) {
    if (call.isNull("arguments"))
      return new JSONObject();
    try {
      final Object raw = call.opt("arguments");
      if (raw instanceof JSONObject object)
        return object;
      if (raw instanceof String text)
        return text.isBlank() ? new JSONObject() : new JSONObject(text);
    } catch (final RuntimeException e) {
      // neither a JSON object nor a string holding one
    }
    return null;
  }

  private String executeQuery(final JSONObject args) {
    final String language = args.getString("language", "sql");
    final String command = args.getString("command", null);
    if (command == null || command.isEmpty())
      return errorJson("query_database requires a 'command' argument");

    final String databaseName = args.getString("database", defaultDatabase);
    if (databaseName == null || databaseName.isEmpty())
      return errorJson("query_database requires a 'database' argument");

    // A database the user is not granted is answered as one that does not exist, as get_type and get_schema answer it
    if (!user.canAccessToDatabase(databaseName) || !server.isDatabaseAvailable(databaseName))
      return errorJson("Database '" + databaseName + "' does not exist");

    final DatabaseInternal database = server.getDatabaseForClient(databaseName);

    // A statement is work like any other client request: it waits for a slot of the query admission gate, is listed by
    // "list queries" and obeys a terminate. Taken per call, never for the whole chat request, which holds its thread for as
    // long as the model takes to answer
    return AiRunningQuery.run(server, user, client, databaseName, true, language, command,
        () -> runQuery(database, language, command));
  }

  private String runQuery(final DatabaseInternal database, final String language, final String command) {
    // Bind the authenticated principal for the duration of the read so the engine's per-type/bucket ACL
    // layer enforces (LocalDatabase.checkPermissionsOnFile is a no-op when no principal is bound) - mirrors
    // SchemaInfo.forUser's use of the same helper for the get_schema tool. Scoped per call rather than for
    // the whole request because the tool argument above can name a database other than the chat's default
    // one, and this dispatcher's worker thread is reused across requests.
    return DatabaseUserContext.runAs(database, user, () -> {
      // Read-only: use query() (not command()). Writes will surface as the engine's
      // "not idempotent" exception, which the LLM is prompted to recover by returning
      // the command as a fenced block for the user to review. The statement must also declare no operation
      // type but a read, as the MCP query tool requires. An engine whose analysis evaluates the text (a
      // scripting language) is left to query(), which refuses it.
      final QueryEngine engine = database.getQueryEngine(language);
      if (!engine.analysisEvaluatesQuery() && !engine.analyze(command).writesNothing())
        return errorJson("Query '" + command + "' is not a read-only statement");

      try (ResultSet rs = database.query(language, command); ResponseHeap heap = new ResponseHeap("assistant query")) {
        final JSONArray records = new JSONArray();
        long approxBytes = 0;
        boolean truncated = false;
        while (rs.hasNext()) {
          final Result row = rs.next();
          // The size of the text below is known only once it is built: what it takes is charged first, one row at a time
          // the previous row is given back; the statement and its deadline go on
          heap.giveBackTo(0L);
          JsonSerializer.countValue(row, true, heap.encodingBudget(database));
          final JSONObject rowJson = new JSONObject(row.toJSON());
          final int sz = rowJson.toString().length();
          // Always allow the first row through so the LLM gets at least one record
          // even when a single row is bigger than the budget.
          if (approxBytes + sz > MAX_RESULT_BYTES && records.length() > 0) {
            truncated = true;
            break;
          }
          records.put(rowJson);
          approxBytes += sz;
        }
        final JSONObject envelope = new JSONObject();
        envelope.put("user", user.getName());
        envelope.put("result", records);
        if (truncated)
          envelope.put("truncated", true);
        return envelope.toString();
      }
    });
  }

  private String executeGetSchema(final JSONObject args) {
    final String databaseName = args.getString("database", defaultDatabase);
    if (databaseName == null || databaseName.isEmpty())
      return errorJson("get_schema requires a 'database' argument");

    // Listed and terminable, but never held behind the queries: the schema stays answerable on a server busy with them
    return AiRunningQuery.run(server, user, client, databaseName, false, AiRunningQuery.PROTOCOL, "get_schema",
        () -> SchemaInfo.forUser(server, user, databaseName).toString());
  }

  private String executeGetType(final JSONObject args) {
    final String databaseName = args.getString("database", defaultDatabase);
    if (databaseName == null || databaseName.isEmpty())
      return errorJson("get_type requires a 'database' argument");
    final String name = args.getString("name", null);
    if (name == null || name.isBlank())
      return errorJson("get_type requires a 'name' argument");
    // A database the user is not granted is answered as one that does not exist, so the answer cannot tell which names exist
    if (!user.canAccessToDatabase(databaseName) || !server.isDatabaseAvailable(databaseName))
      return errorJson("Database '" + databaseName + "' does not exist");

    // The principal is bound while the type is read, so a type the user may not read is refused like an unknown one
    final DatabaseInternal database = server.getDatabaseForClient(databaseName);
    return AiRunningQuery.run(server, user, client, databaseName, false, AiRunningQuery.PROTOCOL, "get_type " + name,
        () -> DatabaseUserContext.runAs(database, user, () -> AiSchemaDigest.typeDetail(database, name).toString()));
  }

  private String executeServerInfo() {
    return ServerInfo.toJSON(server, user::canAccessToDatabase, false).toString();
  }

  private static String errorJson(final String message) {
    return new JSONObject().put("error", message == null ? "unknown error" : message).toString();
  }
}
