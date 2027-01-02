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
package com.arcadedb.mcp;

import com.arcadedb.Constants;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.QueryAdmissionGate;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ErrorConcealment;
import com.arcadedb.mcp.tools.CheckCitationsTool;
import com.arcadedb.mcp.tools.ExecuteCommandTool;
import com.arcadedb.mcp.tools.FullTextSearchTool;
import com.arcadedb.mcp.tools.GetSchemaTool;
import com.arcadedb.mcp.tools.GetServerSettingsTool;
import com.arcadedb.mcp.tools.HybridSearchTool;
import com.arcadedb.mcp.tools.ListDatabasesTool;
import com.arcadedb.mcp.tools.ProfilerStartTool;
import com.arcadedb.mcp.tools.ProfilerStatusTool;
import com.arcadedb.mcp.tools.ProfilerStopTool;
import com.arcadedb.mcp.tools.QueryTool;
import com.arcadedb.mcp.tools.SampleRecordsTool;
import com.arcadedb.mcp.tools.ServerStatusTool;
import com.arcadedb.mcp.tools.SetServerSettingTool;
import com.arcadedb.mcp.tools.UpsertEntityTool;
import com.arcadedb.mcp.tools.UpsertRelationshipTool;
import com.arcadedb.mcp.tools.VectorSearchTool;
import com.arcadedb.server.http.handler.ResponseHeap;
import com.arcadedb.server.security.ServerSecurityUser;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import java.util.logging.Level;

/**
 * Transport-neutral MCP JSON-RPC dispatcher. Owns the protocol surface (version, tool list, instructions, gating,
 * method routing, envelope shaping); the HTTP and stdio transports own only their I/O and their own parse errors.
 */
public class MCPDispatcher {
  public static final  String    MCP_PROTOCOL_VERSION = "2025-03-26";
  /** The wire this surface is in {@link ProtocolContext}, in {@code list queries} and in the per-protocol metrics. */
  static final         String    MCP_PROTOCOL         = "mcp";
  private static final JSONArray TOOLS_LIST;
  // Package-private, not private: MCPPromptsTest asserts that every tool a prompt's text names is a tool
  // this server actually registers, which is what makes a rename or a removal fail a test instead of
  // silently shipping a prompt that instructs the model to call something that no longer exists.
  static final Set<String> REGISTERED_TOOL_NAMES;

  /** How many characters of a text argument the request log carries. */
  private static final int    LOGGED_TEXT_LENGTH = 100;
  /** How far past {@link #LOGGED_TEXT_LENGTH} the request log looks for a value that starts before the cut and ends after it. */
  private static final int    LOGGED_TEXT_MARGIN = 256;
  /** How deep the request log follows a record argument to mask the copy it writes; deeper is not shown. */
  private static final int    MAX_LOGGED_DEPTH   = 32;
  /** What the request log writes in place of a part of a record argument it does not show. */
  private static final String LOGGED_NOT_SHOWN   = "...";

  /** What a reply says about a value nested too deeply to be written out: the call fails, the transport goes on serving. */
  static final String NESTING_TOO_DEEP_MESSAGE = "the value is nested too deeply to be processed";

  private static final String INSTRUCTIONS =
      """
      You are connected to an ArcadeDB multi-model database server. Follow these rules:
      1. ALWAYS call list_databases first when you do not know the target database name. Never guess it.
      2. Prefer Cypher (language: 'cypher') for graph queries unless SQL is explicitly requested.
      3. Use the 'query' tool for read-only operations (SELECT, MATCH, RETURN) and 'execute_command' for writes (CREATE, INSERT, UPDATE, DELETE, MERGE).
      4. Call get_schema before writing queries against an unfamiliar database to understand its types and properties. If your client supports MCP Resources, prefer reading arcadedb://{database}/schema instead: it carries the same content without spending a tool call.
      5. If a query returns no results, verify the type/property names with get_schema before concluding the data does not exist.
      6. Guided prompt templates may be available for retrieval and knowledge-graph construction: call prompts/list to see which ones your profile exposes.""";

  private static final String RAG_INSTRUCTIONS =
      """
      You are connected to an ArcadeDB multi-model database server for retrieval and agent memory. Follow these rules:
      1. Call list_databases when you do not know the target database name.
      2. Call get_schema before searching an unfamiliar database. If your client supports MCP Resources, prefer reading arcadedb://{database}/schema instead.
      3. Use query for custom read-only SQL or Cypher retrieval.
      4. Prefer the dedicated vector, hybrid, full-text, or sampling tools shown by tools/list when they match the task.
      5. Use upsert_entity and upsert_relationship to maintain agent memory when the corresponding write permissions are enabled.
      6. ArcadeDB does not generate embeddings; supply vectors produced by your embedding model.
      7. Call prompts/list for guided templates: graphrag_query for retrieval, build_knowledge_graph for writing extracted entities and relationships.""";

  private static final String RESTRICTED_INSTRUCTIONS =
      """
      You are connected to an ArcadeDB multi-model database server with a restricted tool surface. Follow these rules:
      1. Use only tools shown by tools/list; hidden tools cannot be invoked directly by name.
      2. Call list_databases when you do not know the target database name.
      3. Call get_schema before querying an unfamiliar database. If your client supports MCP Resources, prefer reading arcadedb://{database}/schema instead.
      4. Use query for read-only SQL or Cypher retrieval.""";

  // THE TOOLS THAT RUN QUERIES IN A DATABASE: THEY WAIT FOR THE QUERY ADMISSION GATE LIKE ANY OTHER CLIENT REQUEST (ISSUE #9518).
  // LISTING DATABASES, READING THE SCHEMA, THE SERVER STATUS, THE PROFILER AND THE SETTINGS DO NOT: THEY MUST STAY ANSWERABLE ON
  // A SERVER BUSY WITH QUERIES. EVERY ONE OF THESE IS ALSO IN LISTED_TOOL_NAMES
  private static final Set<String> ADMITTED_TOOL_NAMES = Set.of("query", "execute_command", "sample_records", "vector_search",
      "full_text_search", "hybrid_search", "upsert_entity", "upsert_relationship");

  // THE TOOLS THAT RUN IN A DATABASE, ADMITTED OR NOT: LISTED BY "list queries" AND STOPPED BY A TERMINATE (ISSUES #9774, #10928).
  // A SEPARATE DECISION FROM THE ADMISSION: get_schema SKIPS THE GATE BUT STILL OPENS A DATABASE AND WALKS ITS SCHEMA. DERIVED
  // FROM THE DEFINITIONS, SO A NEW TOOL THAT TAKES A 'database' ARGUMENT IS LISTED WITHOUT ANYBODY REMEMBERING TO ADD IT. THE
  // SERVER-LEVEL TOOLS ARE NOT, LIKE THEIR HTTP TWINS (GET /api/v1/server, /api/v1/databases)
  private static final Set<String> LISTED_TOOL_NAMES;

  private static final Set<String> RAG_TOOL_NAMES = Set.of(
      "list_databases",
      "get_schema",
      "query",
      "sample_records",
      "vector_search",
      "hybrid_search",
      "full_text_search",
      "upsert_entity",
      "upsert_relationship",
      "check_citations");

  private static final Set<String> ADMIN_TOOL_NAMES = Set.of(
      "list_databases",
      "get_schema",
      "query",
      "execute_command",
      "server_status",
      "profiler_start",
      "profiler_stop",
      "profiler_status",
      "get_server_settings",
      "set_server_setting");

  static {
    TOOLS_LIST = new JSONArray();
    TOOLS_LIST.put(ListDatabasesTool.getDefinition());
    TOOLS_LIST.put(GetSchemaTool.getDefinition());
    TOOLS_LIST.put(QueryTool.getDefinition());
    TOOLS_LIST.put(ExecuteCommandTool.getDefinition());
    TOOLS_LIST.put(SampleRecordsTool.getDefinition());
    TOOLS_LIST.put(VectorSearchTool.getDefinition());
    TOOLS_LIST.put(FullTextSearchTool.getDefinition());
    TOOLS_LIST.put(HybridSearchTool.getDefinition());
    TOOLS_LIST.put(CheckCitationsTool.getDefinition());
    TOOLS_LIST.put(UpsertEntityTool.getDefinition());
    TOOLS_LIST.put(UpsertRelationshipTool.getDefinition());
    TOOLS_LIST.put(ServerStatusTool.getDefinition());
    TOOLS_LIST.put(ProfilerStartTool.getDefinition());
    TOOLS_LIST.put(ProfilerStopTool.getDefinition());
    TOOLS_LIST.put(ProfilerStatusTool.getDefinition());
    TOOLS_LIST.put(GetServerSettingsTool.getDefinition());
    TOOLS_LIST.put(SetServerSettingTool.getDefinition());

    final Set<String> registered = new HashSet<>();
    final Set<String> listed = new HashSet<>();
    for (int i = 0; i < TOOLS_LIST.length(); i++) {
      final JSONObject definition = TOOLS_LIST.getJSONObject(i);
      final String name = definition.getString("name");
      registered.add(name);
      if (definition.getJSONObject("inputSchema", new JSONObject()).getJSONObject("properties", new JSONObject()).has("database"))
        listed.add(name);
    }
    REGISTERED_TOOL_NAMES = Set.copyOf(registered);
    LISTED_TOOL_NAMES = Set.copyOf(listed);
  }

  /**
   * A transport-neutral reply. A null json means a one-way JSON-RPC notification or response, for which no
   * reply is sent at all; the httpStatus is meaningful only to the HTTP transport and is ignored by stdio.
   */
  public record MCPResponse(int httpStatus, JSONObject json) {
  }

  /**
   * The transport result for any one-way JSON-RPC message: no body at all, and - for the HTTP transport -
   * the {@code 202 Accepted} mandated for a POST that carried only notifications or responses.
   */
  private static final MCPResponse NO_RESPONSE = new MCPResponse(202, null);

  /** The most elements one JSON-RPC batch may hold. */
  public static final int MAX_BATCH_ELEMENTS = 100;

  /** What holds the heap of an answer, as the refusal names it. */
  public static final String HEAP_OPERATION = "MCP answer";

  /** How many characters of a name or a URI sent by the client a log line carries. */
  private static final int LOGGED_NAME_LENGTH   = 200;
  /** The same for the longer texts: the arguments of a call and the message of a failure, which can quote the request. */
  private static final int LOGGED_DETAIL_LENGTH = 2_000;

  private final ArcadeDBServer   server;
  private final MCPConfiguration config;
  private final String           transport;

  public MCPDispatcher(final ArcadeDBServer server, final MCPConfiguration config, final String transport) {
    this.server = server;
    this.config = config;
    this.transport = transport;
  }

  /**
   * Routes one parsed JSON-RPC message. A null message means an empty body. One-way notifications and responses
   * are discarded without consulting server state; messages that require a reply are authenticated before any
   * server state is disclosed.
   *
   * @param client the client that sent the message, as {@code list queries} names it beside the user: the peer address
   *               for the HTTP transport, {@link MCPStdioServer#STDIO_CLIENT} for the stdio one (issue #9962). Passed
   *               per message rather than held, because one HTTP dispatcher serves every client of the endpoint
   */
  public MCPResponse dispatch(final JSONObject request, final ServerSecurityUser user, final RunningQuery.Client client) {
    try (final ResponseHeap heap = new ResponseHeap(HEAP_OPERATION)) {
      return dispatch(request, user, client, heap);
    }
  }

  /**
   * {@link #dispatch(JSONObject, ServerSecurityUser, RunningQuery.Client)} for a transport that holds the answer until it is sent.
   *
   * @param heap what the answer is charged to while it is built: the caller closes it when the answer is gone
   */
  public MCPResponse dispatch(final JSONObject request, final ServerSecurityUser user, final RunningQuery.Client client,
      final ResponseHeap heap) {
    // A response acknowledges a server-to-client request and must never receive another response. ArcadeDB
    // does not currently issue such requests, so valid responses are accepted and discarded.
    if (isResponse(request))
      return NO_RESPONSE;

    // A JSON-RPC notification is a request object carrying a method and NO id member, and the receiver must
    // not answer it at all (MCP 2025-03-26 base protocol). Detect it by the absent id rather than by method
    // name: keying on the name only suppressed 'notifications/initialized' and let every other notification
    // fall through to a response with a null id. Nothing is executed for a notification, so dropping it here
    // - ahead of the authentication and authorization gates, which have no way to report a failure back -
    // discloses nothing.
    if (request != null && request.has("method") && !request.has("id"))
      return NO_RESPONSE;

    // Echo the JSON-RPC id on every error response when the request carries one, per JSON-RPC 2.0.
    final Object id = request != null ? request.opt("id") : null;

    if (request == null && user != null && config.isEnabled())
      return error(id, -32700, "Parse error: empty request body", 200);

    final MCPResponse refusal = refuseCaller(id, user);
    if (refusal != null)
      return refusal;

    // Anything that reaches this point expects a response, so it must be a well-formed request: MCP requires
    // a string or integer id, explicitly excluding null. The id is echoed as null because an invalid one
    // cannot be correlated by the client.
    if (!isValidRequestId(id))
      return error(null, -32600, "Invalid Request: 'id' must be a string or an integer", 200);

    // Read both members under a guard rather than inline. The defaulting accessors substitute the default only for
    // an absent or null member, so a member that is present but of another JSON type raises out of the read
    // instead. These two reads sit above the try below, whose only block is a finally, so an unguarded raise here
    // escapes dispatch entirely and reaches the transport as a bodiless HTTP 500 rather than a JSON-RPC envelope.
    // Both members belong to the request object itself, which makes a wrong shape an invalid request rather than
    // invalid params.
    // The two members are read differently on purpose. 'method' goes through stringMember, which decides on the
    // value's own JSON type and so raises IllegalArgumentException for every non-string shape alike; the accessor
    // it replaces would have unwrapped a one-element array instead. 'params' keeps the accessor, whose
    // getAsJsonObject raises for an array of any size, so arity never decided anything there.
    final String method;
    final JSONObject params;
    try {
      method = stringMember(request, "method", "");
      params = request.getJSONObject("params", new JSONObject());
    } catch (final IllegalArgumentException | IllegalStateException | UnsupportedOperationException | JSONException e) {
      return error(id, -32600, "Invalid Request: 'method' must be a string and 'params' an object", 200);
    }

    final String loggedMethod = nameForLog(method);
    LogManager.instance().log(this, Level.INFO, "MCP[%s] %s (user=%s)", transport, loggedMethod, user.getName());

    // Tagged as the client request it is (issue #10094), here because both transports pass through this one method. The tag
    // is what tells a client from the engine's own work: under HA, RaftReplicatedDatabase refuses a CLIENT request on a
    // database whose directory is being replaced from the leader's snapshot, and an untagged thread reads as INTERNAL and is
    // served from the copy the cluster is discarding. It is also what the per-protocol query metrics and the trace spans
    // attribute the work to. The HTTP transport runs inside the "http" tag of its handler: put back, not cleared.
    final String enclosingProtocol = ProtocolContext.get();
    ProtocolContext.set(MCP_PROTOCOL);
    try {
      return switch (method) {
        case "initialize" -> result(id, initialize(effectiveProfile(user)));
        case "tools/list" -> result(id, new JSONObject().put("tools", toolsForProfile(effectiveProfile(user))));
        case "tools/call" -> toolsCall(id, params, user, effectiveProfile(user), client, heap);
        case "resources/list" -> resourcesList(id, user);
        case "resources/read" -> resourcesRead(id, params, user, client);
        case "prompts/list" -> promptsList(id, effectiveProfile(user)::allows);
        case "prompts/get" -> promptsGet(id, params, user, effectiveProfile(user)::allows);
        case "ping" -> result(id, new JSONObject());
        default -> error(id, -32601, "Method not found: " + method, 200);
      };
    } catch (final StackOverflowError e) {
      // The last guard of every method: a message that cannot be processed is answered, and the transport goes on serving
      LogManager.instance().log(this, Level.WARNING, "MCP[%s] %s -> error: %s", transport, loggedMethod, NESTING_TOO_DEEP_MESSAGE);
      return error(id, -32603, "Internal error: " + NESTING_TOO_DEEP_MESSAGE, 200);
    } finally {
      // A tool or resource read binds the authenticated principal onto this thread's DatabaseContext (so the engine
      // permission gates enforce, see MCPToolUtils.bindCurrentUser / GHSA-6x73-v3rc-f57c). This transport runs on a
      // pooled worker thread, so the binding MUST be dropped here or it would leak onto the next request served by
      // the same thread. A no-op when nothing was bound (initialize/ping/tools-list). A one-way message returns
      // before this block but binds nothing, so it has nothing to drop. The protocol tag has the same requirement.
      try {
        DatabaseContext.INSTANCE.removeCurrentThreadContexts();
      } finally {
        if (ProtocolContext.INTERNAL.equals(enclosingProtocol))
          ProtocolContext.clear();
        else
          ProtocolContext.set(enclosingProtocol);
      }
    }
  }

  /** The refusal of a caller this endpoint does not serve, {@code null} for one it does. */
  private MCPResponse refuseCaller(final Object id, final ServerSecurityUser user) {
    if (user == null)
      return error(id, -32600, "Authentication required", 401);

    if (!config.isEnabled())
      return error(id, -32600, "MCP server is disabled", 503);

    if (!config.isUserAllowed(user.getName()))
      return error(id, -32600, "User not authorized for MCP access", 403);

    return null;
  }

  /**
   * The one answer of a batch that is refused as a whole, {@code null} for a batch to dispatch: a transport asks before
   * {@link #dispatchBatch} and sends it in place of the array of answers. Decided before any element is looked at.
   */
  public MCPResponse refuseBatch(final JSONArray batch, final ServerSecurityUser user) {
    final MCPResponse refusal = refuseCaller(null, user);
    if (refusal != null)
      return refusal;

    if (batch.length() > MAX_BATCH_ELEMENTS)
      return error(null, -32600, "Invalid Request: batch too large, at most " + MAX_BATCH_ELEMENTS + " elements", 200);

    return null;
  }

  private JSONObject initialize(final EffectiveToolProfile profile) {
    final JSONObject result = new JSONObject();
    result.put("protocolVersion", MCP_PROTOCOL_VERSION);

    final JSONObject serverInfo = new JSONObject();
    serverInfo.put("name", "arcadedb");
    serverInfo.put("version", Constants.getVersion());
    result.put("serverInfo", serverInfo);

    final JSONObject capabilities = new JSONObject();
    capabilities.put("tools", new JSONObject().put("listChanged", false));
    capabilities.put("resources", new JSONObject().put("listChanged", false).put("subscribe", false));
    capabilities.put("prompts", new JSONObject().put("listChanged", false));
    result.put("capabilities", capabilities);

    result.put("instructions", instructionsForProfile(profile));

    return result;
  }

  private MCPResponse resourcesList(final Object id, final ServerSecurityUser user) {
    try {
      return result(id, MCPResources.list(server, user, config));
    } catch (final Exception e) {
      return error(id, -32603, "Internal error: " + failureMessage("resources/list", e), 200);
    }
  }

  private MCPResponse resourcesRead(final Object id, final JSONObject params, final ServerSecurityUser user,
      final RunningQuery.Client client) {
    // Guarded for the same reason as the request members in dispatch: a 'uri' present but of another JSON type
    // raises out of the read, which sits above the try below. A wrong shape is invalid params, distinct from the
    // resource-not-found the try answers with for a URI that is well formed but names nothing readable.
    // stringMember raises IllegalArgumentException for every non-string shape, including the one-element array the
    // accessor it replaces would have unwrapped into a readable URI.
    final String uri;
    try {
      uri = stringMember(params, "uri", "");
    } catch (final IllegalArgumentException e) {
      return error(id, -32602, "Invalid params: 'uri' must be a string", 200);
    }

    LogManager.instance().log(this, Level.INFO, "MCP[%s] resources/read '%s' (user=%s)", transport, nameForLog(uri), user.getName());

    // The same work as get_schema, listed and stopped like it (issue #10928). A URI that names no database opens nothing
    final String databaseName = MCPResources.parseSchemaURI(uri);
    RunningQuery entry = null;
    try {
      if (databaseName != null) {
        entry = server.getRunningQueries().register(databaseName, user.getName(), MCP_PROTOCOL, null, null, client);
        entry.setStatement("mcp", () -> "resources/read " + sanitizeForLog(uri));
      }
      return result(id, MCPResources.read(server, user, config, uri));
    } catch (final SecurityException e) {
      return error(id, -32600, refusalMessage("resources/read", e), 200);
    } catch (final MCPResourceNotFoundException e) {
      return error(id, -32002, ErrorConcealment.describe(e), 200);
    } catch (final Exception e) {
      return error(id, -32603, "Internal error: " + failureMessage("resources/read", e), 200);
    } finally {
      if (entry != null)
        entry.close();
    }
  }

  private MCPResponse promptsList(final Object id, final Predicate<String> toolAllowed) {
    try {
      return result(id, MCPPrompts.list(config, toolAllowed));
    } catch (final Exception e) {
      return error(id, -32603, "Internal error: " + failureMessage("prompts/list", e), 200);
    }
  }

  private MCPResponse promptsGet(final Object id, final JSONObject params, final ServerSecurityUser user,
      final Predicate<String> toolAllowed) {
    // Both members are read inside the try because reading them can itself fail: the defaulting accessors fall back
    // only for an absent or null member, so a member of the wrong JSON shape raises instead. That is a malformed
    // request rather than a server fault, and answering it needs the -32602 mapping below.
    try {
      final String name = stringMember(params, "name", "");
      final JSONObject args = params.getJSONObject("arguments", new JSONObject());

      LogManager.instance().log(this, Level.INFO, "MCP[%s] prompts/get '%s' (user=%s)", transport, nameForLog(name), user.getName());

      return result(id, MCPPrompts.get(config, toolAllowed, name, args));
    } catch (final SecurityException e) {
      return error(id, -32600, refusalMessage("prompts/get", e), 200);
    } catch (final IllegalArgumentException | IllegalStateException | UnsupportedOperationException | JSONException e) {
      return error(id, -32602, "Invalid params: " + ErrorConcealment.describe(e), 200);
    } catch (final Exception e) {
      return error(id, -32603, "Internal error: " + failureMessage("prompts/get", e), 200);
    }
  }

  private JSONObject runTool(final String toolName, final ServerSecurityUser user, final JSONObject args,
      final ResponseHeap heap) throws Exception {
    return switch (toolName) {
      case "list_databases" -> ListDatabasesTool.execute(server, user, args, config);
      case "get_schema" -> GetSchemaTool.execute(server, user, args, config);
      case "query" -> QueryTool.execute(server, user, args, config, heap);
      case "execute_command" -> ExecuteCommandTool.execute(server, user, args, config, heap);
      case "sample_records" -> SampleRecordsTool.execute(server, user, args, config, heap);
      case "vector_search" -> VectorSearchTool.execute(server, user, args, config, heap);
      case "full_text_search" -> FullTextSearchTool.execute(server, user, args, config, heap);
      case "hybrid_search" -> HybridSearchTool.execute(server, user, args, config, heap);
      case "check_citations" -> CheckCitationsTool.execute(args);
      case "upsert_entity" -> UpsertEntityTool.execute(server, user, args, config, heap);
      case "upsert_relationship" -> UpsertRelationshipTool.execute(server, user, args, config, heap);
      case "server_status" -> ServerStatusTool.execute(server, user, args, config);
      case "profiler_start" -> ProfilerStartTool.execute(server, user, args, config);
      case "profiler_stop" -> ProfilerStopTool.execute(server, user, args, config);
      case "profiler_status" -> ProfilerStatusTool.execute(server, user, args, config);
      case "get_server_settings" -> GetServerSettingsTool.execute(server, user, args, config);
      case "set_server_setting" -> SetServerSettingTool.execute(server, user, args, config);
      default -> throw new MCPToolArgumentException("Unknown tool: " + toolName);
    };
  }

  /**
   * Opens the registry entry of a tool call that does work on a database (issue #9774), published on this thread so the
   * statements the tool runs obey a terminate. Listed as the statement the tool runs when it runs one, by the tool and its
   * arguments - with the secrets {@link #formatArgs} masks for the request log masked - otherwise, built only if somebody lists it.
   */
  private RunningQuery registerRunningQuery(final String toolName, final JSONObject args, final ServerSecurityUser user,
      final RunningQuery.Client client) {
    // read without coercion: a member of the wrong type is the tool's to refuse, with its own message. The client is
    // what tells two agents apart, since an MCP endpoint typically serves all of them as one principal (issue #9962)
    final RunningQuery entry = server.getRunningQueries()
        .register(textMember(args, "database"), user.getName(), MCP_PROTOCOL, null, null, client);
    final String text = statementOf(toolName, args);
    if (text != null) {
      final String language = textMember(args, "language");
      entry.setStatement(language != null ? language : "cypher", text);
    } else
      entry.setStatement("mcp", () -> toolName + " " + formatArgs(toolName, args));
    return entry;
  }

  /**
   * The statement a {@code query} or an {@code execute_command} call runs, as the caller wrote it, or null when the tool runs none
   * (or the argument is not a string).
   */
  private static String statementOf(final String toolName, final JSONObject args) {
    return "query".equals(toolName) ? textMember(args, "query") :
        "execute_command".equals(toolName) ? textMember(args, "command") : null;
  }

  private MCPResponse toolsCall(final Object id, final JSONObject params, final ServerSecurityUser user,
      final EffectiveToolProfile profile, final RunningQuery.Client client, final ResponseHeap heap) {
    // Guarded for the same reason as the request members in dispatch: a member present but of the wrong JSON type
    // raises out of the read, and these reads sit above the try below. A malformed member here is invalid params
    // rather than a failed tool call, so it answers with a JSON-RPC error rather than an isError tool envelope.
    // 'name' goes through stringMember so that a one-element array naming a real tool is refused here instead of
    // being unwrapped and executed; 'arguments' keeps the accessor, which already refuses an array of any size.
    // Only the name is narrowed. The members inside 'arguments' are left to the accessor on purpose: formatArgs
    // reads 'arguments.key' to decide whether to mask a secret value in the request log while SetServerSettingTool
    // reads the same member to decide what to write, and two readers of one member must agree on its coercion or
    // the masking can be bypassed. 'name' has no second reader - formatArgs receives the value resolved here.
    final String toolName;
    final JSONObject args;
    try {
      toolName = stringMember(params, "name", "");
      args = params.getJSONObject("arguments", new JSONObject());
    } catch (final IllegalArgumentException | IllegalStateException | UnsupportedOperationException | JSONException e) {
      return error(id, -32602, "Invalid params: 'name' must be a string and 'arguments' an object", 200);
    }

    // Until the registration check below has passed, the name is any text the client sent. The arguments are bounded and kept on
    // one line as a whole too: formatArgs works value by value, not on their names, a record value or their number
    final String loggedToolName = nameForLog(toolName);
    LogManager.instance().log(this, Level.INFO, "MCP[%s] tools/call '%s' %s (user=%s)", transport, loggedToolName,
        detailForLog(formatArgs(toolName, args)), user.getName());

    try {
      if (!REGISTERED_TOOL_NAMES.contains(toolName))
        throw new MCPToolArgumentException("Unknown tool: " + toolName);
      if (!profile.allows(toolName))
        throw new MCPRefusalException(
            "Tool '" + toolName + "' is not available in " + profile.description());

      // Two decisions, not one (issue #10928): whether the call waits for a slot, and whether it is listed. Admitted first,
      // so a call waiting for its slot is not listed as running
      final JSONObject toolResult;
      final QueryAdmissionGate.Ticket admission = isAdmittedTool(toolName) ? QueryAdmissionGate.getInstance().admit() : null;
      RunningQuery entry = null;
      final long heldBefore = heap.heldBytes();
      boolean answered = false;
      try {
        // Listed by "list queries" / SHOW TRANSACTIONS and stopped by a terminate over the same window as the slot, like the
        // database work of every other protocol (issue #9774)
        if (isListedTool(toolName))
          entry = registerRunningQuery(toolName, args, user, client);
        heap.beginStatement();
        toolResult = runTool(toolName, user, args, heap);
        answered = true;
      } finally {
        if (!answered)
          // The rows of a call that failed are dropped, while the other answers of its batch are still to come
          heap.giveBackTo(heldBefore);
        try {
          if (admission != null)
            admission.close();
        } finally {
          // LAST: THE ENTRY LEAVING THE LIST IS THE PROOF THE WORK IS OVER
          if (entry != null)
            entry.close();
        }
      }

      LogManager.instance()
          .log(this, Level.INFO, "MCP[%s] tools/call '%s' -> %s", transport, toolName, formatResult(toolName, toolResult));

      final JSONObject result = new JSONObject();
      final JSONArray content = new JSONArray();
      content.put(new JSONObject()
          .put("type", "text")
          .put("text", toolResult.toString()));
      result.put("content", content);
      result.put("isError", false);
      return result(id, result);

    } catch (final SecurityException e) {
      return toolError(id, refusalMessage("tools/call '" + toolName + "'", e));
    } catch (final MCPToolArgumentException e) {
      // The tools' own argument validation ("'database' is required", "Unknown tool"): text this server words about the
      // request, which the caller needs to correct it, so it is kept in every mode. An IllegalArgumentException of any
      // other origin - the engine's - is engine text, and goes through the concealment below (issue #8749)
      LogManager.instance().log(this, Level.WARNING, "MCP[%s] tools/call '%s' -> error: %s", transport, loggedToolName,
          detailForLog(RunningQuery.maskCredentials(ErrorConcealment.describe(e))));
      return toolError(id, ErrorConcealment.describe(e));
    } catch (final Exception e) {
      return toolError(id, failureMessage("tools/call '" + toolName + "'", e, statementOf(toolName, args)));
    } catch (final StackOverflowError e) {
      // A reply that cannot be written out: the call fails like any other, and the transport goes on serving
      LogManager.instance().log(this, Level.WARNING, "MCP[%s] tools/call '%s' -> error: %s", transport, toolName, NESTING_TOO_DEEP_MESSAGE);
      return toolError(id, NESTING_TOO_DEEP_MESSAGE);
    }
  }

  /**
   * The text an error answer carries for a failure the ENGINE raised - a query or command the {@code query} and
   * {@code execute_command} tools ran, a resource read: the message, or, in production mode, the placeholder every
   * surface uses ({@link ArcadeDBServer#CONCEALED_ERROR_MESSAGE}), with the detail written to the server log. A
   * duplicated key's message carries the stored key values, and before issue #8749 MCP returned it in every mode.
   * <p>
   * The text goes to the log only when it is concealed, and then it is logged masked ({@link #maskedForLog}): an engine
   * message can quote the statement it refused.
   */
  private String clientMessage(final String message, final Throwable cause) {
    final boolean concealing = ErrorConcealment.isConcealing(server);
    if (!concealing)
      return ErrorConcealment.clientMessage(false, this, "MCP[" + transport + "]", message, cause);
    // A server fault is logged with its trace, which is the one case the concealment hands the failure itself to the logger
    return ErrorConcealment.clientMessage(true, this, "MCP[" + transport + "]", maskedForLog(message, cause),
        ErrorCategory.of(cause) == ErrorCategory.SERVER ? maskedForTrace(cause) : cause);
  }

  /**
   * {@code message} as the server log may carry it, or the description of {@code cause} when there is none: an engine message
   * can quote the statement it refused (a parse error shows the text it could not parse), so it is masked by the rule the
   * request log applies to the arguments of the call, {@link RunningQuery#maskCredentials}.
   */
  private static String maskedForLog(final String message, final Throwable cause) {
    return RunningQuery.maskCredentials(message != null && !message.isBlank() ? message : ErrorConcealment.describe(cause));
  }

  /**
   * {@code failure} as the server log may carry the trace of it: the same frames and the same chain of causes, with the message of
   * every throwable of the chain masked ({@link #maskedForLog}), because the logger prints them all and a message can quote the
   * statement it refused. The copies are plain {@link RuntimeException}s that name the class they stand for, so the log still says
   * what failed and where; the failure itself is untouched.
   */
  private static Throwable maskedForTrace(final Throwable failure) {
    final List<Throwable> chain = new ArrayList<>();
    final Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable current = failure; current != null && chain.size() < MAX_LOGGED_DEPTH && seen.add(current); current = current.getCause())
      chain.add(current);

    Throwable masked = null;
    for (int i = chain.size() - 1; i >= 0; i--) {
      final Throwable original = chain.get(i);
      final String message = original.getMessage();
      final RuntimeException copy = new RuntimeException(
          message != null ? original.getClass().getName() + ": " + RunningQuery.maskCredentials(message) : original.getClass().getName(),
          masked);
      copy.setStackTrace(original.getStackTrace());
      masked = copy;
    }
    return masked;
  }

  /**
   * The text an error answer carries for a refused {@code operation}, logged once. A refusal the MCP layer words itself
   * ({@link MCPRefusalException}) is kept in every mode: it names no schema object and is what the caller needs to correct the
   * call. Any other {@link SecurityException} is the engine's refusal of a record or a type, whose text names the schema objects
   * of the database, so in production mode it is answered with the placeholder every other surface uses and the detail goes to
   * the log, like every other failure of the engine.
   */
  String refusalMessage(final String operation, final SecurityException e) {
    final String detail = ErrorConcealment.describe(e);
    if (e instanceof MCPRefusalException || !ErrorConcealment.isConcealing(server)) {
      LogManager.instance().log(this, Level.INFO, "MCP[%s] %s -> permission denied: %s", transport, operation,
          detailForLog(RunningQuery.maskCredentials(detail)));
      return detail;
    }
    return clientMessage(operation + " -> permission denied: " + detail, e);
  }

  /**
   * The text an error answer carries for a failed {@code operation}, logged once: in production mode the concealment
   * logs the detail itself (on one line, a server fault with its stack trace), otherwise the message goes out and is
   * logged as a warning, as it always was.
   * <p>
   * A follower's refusal of leader-only work that names the leader also gets the leader's address, in every mode
   * (issue #9960): the tool error is the whole channel an agent reads - the transport answers HTTP 200 for it - and
   * neither the refusal's message nor the placeholder says where to go. Appended after concealment, as every other
   * transport does: it is an address the cluster put there, not engine detail.
   */
  String failureMessage(final String operation, final Exception e) {
    return failureMessage(operation, e, null);
  }

  /**
   * {@link #failureMessage(String, Exception)} for a call that ran {@code statement}: the refusal of that statement at compilation (it
   * does not parse, or names a function or a variable nothing answers) is answered in full in every mode (issue #15765). It is built
   * from the text the agent sent, which is what it needs to correct a generated query, and carries no stored data.
   *
   * @param statement the statement of the call exactly as the tool handed it to the engine; null when the tool runs none
   */
  String failureMessage(final String operation, final Exception e, final String statement) {
    // The type when there is no message, like every other surface (issue #10092): a text block whose text is JSON null is
    // rejected by a strict client and reads "null" to a lenient one, and the agent is told the tool failed and nothing about why
    final String detail = ErrorConcealment.describe(e);
    final String text;
    if (ErrorConcealment.isConcealing(server, e, statement))
      text = clientMessage(operation + " -> " + detail, e);
    else {
      // The trace when the message cannot say where it came from: a failure with none, or a fault of the server's own
      final boolean named = e.getMessage() != null && !e.getMessage().isBlank();
      final Throwable trace = !named || ErrorCategory.of(e) == ErrorCategory.SERVER ? maskedForTrace(e) : null;
      final String logged = named ? detailForLog(maskedForLog(detail, e)) : e.getClass().getName();
      LogManager.instance().log(this, Level.WARNING, "MCP[%s] %s -> error: %s", trace, transport, operation, logged);
      text = detail;
    }
    return ServerIsNotTheLeaderException.withLeaderSentence(text, e);
  }

  private EffectiveToolProfile effectiveProfile(final ServerSecurityUser user) {
    return new EffectiveToolProfile(
        config.getToolProfile(),
        config.getPrincipalToolProfile(user.getName()));
  }

  private static JSONArray toolsForProfile(final EffectiveToolProfile profile) {
    final JSONArray filtered = new JSONArray();
    for (int i = 0; i < TOOLS_LIST.length(); i++) {
      final JSONObject definition = TOOLS_LIST.getJSONObject(i);
      if (profile.allows(definition.getString("name")))
        filtered.put(definition);
    }
    return filtered;
  }

  /** Whether a call of the tool waits for a query admission slot (issue #9518). */
  static boolean isAdmittedTool(final String toolName) {
    return ADMITTED_TOOL_NAMES.contains(toolName);
  }

  /** Whether a call of the tool is listed by {@code list queries} and can be terminated (issues #9774, #10928). */
  static boolean isListedTool(final String toolName) {
    return LISTED_TOOL_NAMES.contains(toolName);
  }

  static boolean isToolAllowed(final MCPConfiguration.ToolProfile profile, final String toolName) {
    if (!REGISTERED_TOOL_NAMES.contains(toolName))
      return false;
    return switch (profile) {
      case ALL -> true;
      case RAG -> RAG_TOOL_NAMES.contains(toolName);
      case ADMIN -> ADMIN_TOOL_NAMES.contains(toolName);
    };
  }

  private static String instructionsForProfile(final EffectiveToolProfile profile) {
    if (profile.matches(MCPConfiguration.ToolProfile.RAG))
      return RAG_INSTRUCTIONS;
    if (profile.matches(MCPConfiguration.ToolProfile.ALL)
        || profile.matches(MCPConfiguration.ToolProfile.ADMIN))
      return INSTRUCTIONS;
    return RESTRICTED_INSTRUCTIONS;
  }

  private record EffectiveToolProfile(
      MCPConfiguration.ToolProfile global,
      MCPConfiguration.ToolProfile principal) {

    private boolean allows(final String toolName) {
      return isToolAllowed(global, toolName)
          && (principal == null || isToolAllowed(principal, toolName));
    }

    private boolean matches(final MCPConfiguration.ToolProfile profile) {
      for (final String toolName : REGISTERED_TOOL_NAMES)
        if (allows(toolName) != isToolAllowed(profile, toolName))
          return false;
      return true;
    }

    private String description() {
      if (principal == null)
        return "MCP profile '" + global.configName() + "'";
      return "global MCP profile '" + global.configName()
          + "' intersected with principal profile '" + principal.configName() + "'";
    }
  }

  /**
   * Renders a tool's arguments for the request log. This line is emitted before the tool runs, so what it carries is
   * written whatever the tool, the profile or the permissions then say, and whatever the tool's own response redacts.
   * <ul>
   *   <li>The value a caller writes to a setting is redacted by the rule of the setting
   *   ({@link GlobalConfiguration#publishableValue(Object)}).</li>
   *   <li>Every text - the statement of {@code query} and {@code execute_command} included - and every record argument is
   *   masked by the rule of the running-query listing ({@link RunningQuery#maskCredentials}): the value after
   *   {@code IDENTIFIED BY}, {@code PASSWORD}, {@code TOKEN} and the other keywords that introduce one. A text is masked
   *   before it is cut to its logged length, so the cut cannot split a value and leave its start in the line.</li>
   *   <li>An argument, or a member of a record argument, whose NAME is one of those keywords is logged as {@code ***}
   *   whatever it holds (a list, a record, a text with no keyword in it).</li>
   * </ul>
   * Nothing else is blanked: the rest of the arguments is caller data, which cannot be told apart from a secret without
   * guessing, and blanking it would leave the log unable to explain what a call did.
   */
  static String formatArgs(final String toolName, final JSONObject args) {
    if (args.length() == 0)
      return "{}";
    final GlobalConfiguration redacted =
        "set_server_setting".equals(toolName) ? settingToRedactWith(settingKey(args)) : null;
    final StringBuilder sb = new StringBuilder("{");
    boolean first = true;
    for (final String key : args.keySet()) {
      if (!first)
        sb.append(", ");
      first = false;
      final Object raw = args.get(key);
      // publishableValue leaves a value carrying no secret exactly as it was, so this neither blanks nor reshapes
      // an ordinary setting's value, and a non-String argument stays the type the branches below render.
      final Object value = redacted != null && "value".equals(key) ? publishableArgument(redacted, raw) : raw;
      sb.append(sanitizeForLog(key)).append('=');
      if (isCredentialName(key))
        sb.append("***");
      else if (value instanceof String s)
        sb.append('"').append(loggedText(s)).append('"');
      else if (value instanceof JSONArray array)
        sb.append('[').append(array.length()).append(" item(s)]");
      else if (value instanceof JSONObject object)
        sb.append(loggedRecord(object));
      else
        sb.append(value);
    }
    return sb.append("}").toString();
  }

  /**
   * A text as the request log carries it: masked, with the line breaks escaped, and cut to {@link #LOGGED_TEXT_LENGTH}
   * characters followed by {@code ...} when there is more. Only the start of a long text is looked at, plus a margin for a value
   * that starts before the cut and ends after it, so a call costs the same for a statement of a kilobyte and for one of a
   * hundred megabytes; a value that does not end inside what is looked at is masked up to where the look ends.
   */
  private static String loggedText(final String text) {
    final boolean partial = text.length() > LOGGED_TEXT_LENGTH + LOGGED_TEXT_MARGIN;
    final String looked = sanitizeForLog(RunningQuery.maskCredentials(partial ? text.substring(0, LOGGED_TEXT_LENGTH + LOGGED_TEXT_MARGIN) : text));
    if (looked.length() > LOGGED_TEXT_LENGTH)
      return looked.substring(0, LOGGED_TEXT_LENGTH) + "...";
    return partial ? looked + "..." : looked;
  }

  /**
   * A record argument as the request log carries it: its JSON text, masked. That text escapes the quotes and the line breaks the
   * mask reads a value by, and a member such as {@code "password":["a","b"]} has no single delimiter a text mask could end its
   * value on. So when the text holds an escape, or the mask finds something in it, what is written is a copy made for the log
   * (the arguments of the call are not touched), where a member whose name is a credential keyword is replaced whole and every
   * text value is masked as it was sent. Otherwise the record is rendered as it is, with no copy: a JSON text without an escape
   * holds every name and text value as it is.
   */
  private static String loggedRecord(final JSONObject record) {
    final String text = record.toString();
    if (text.indexOf('\\') < 0 && RunningQuery.maskCredentials(text).equals(text))
      return text;
    try {
      return RunningQuery.maskCredentials(withoutCredentialMembers(record, 0).toString());
    } catch (final JSONException | NumberFormatException e) {
      // A number the copy cannot read (more digits, or a larger exponent, than JSONObject accepts). This line is written before
      // the tool runs, so the record is left out of it rather than failing the call here: the tool answers for the value
      return LOGGED_NOT_SHOWN;
    }
  }

  private static Object withoutCredentialMembers(final Object value, final int depth) {
    if (value instanceof String text)
      return RunningQuery.maskCredentials(text);
    if (value instanceof JSONObject record) {
      if (depth >= MAX_LOGGED_DEPTH)
        return LOGGED_NOT_SHOWN;
      final JSONObject copy = new JSONObject();
      for (final String name : record.keySet())
        copy.put(name, isCredentialName(name) ? "***" : withoutCredentialMembers(record.get(name), depth + 1));
      return copy;
    }
    if (value instanceof JSONArray list) {
      if (depth >= MAX_LOGGED_DEPTH)
        return LOGGED_NOT_SHOWN;
      final JSONArray copy = new JSONArray(list.length());
      for (int i = 0; i < list.length(); i++)
        copy.put(withoutCredentialMembers(list.get(i), depth + 1));
      return copy;
    }
    return value;
  }

  /** Whether {@code name} is one of the keywords {@link RunningQuery#maskCredentials} masks the value of, asked of the mask itself. */
  private static boolean isCredentialName(final String name) {
    final String probe = name + "=x";
    return !probe.equals(RunningQuery.maskCredentials(probe));
  }

  /**
   * Reads the setting key for the mask decision without letting a malformed member raise. This runs while the log
   * line is built, which is above the handler's try, so a raise here would escape the dispatcher and reach the
   * transport as a bodiless HTTP 500. The read deliberately keeps the coercion the tool itself applies, so a key the
   * tool will resolve is still recognised as secret; narrowing it to a plain string would leave the value unmasked
   * for a key shape the tool nevertheless writes.
   * <p>
   * The catch covers {@link JSONException} as well as the Gson types: since issue #5935 the accessor reports a
   * malformed member with its own exception rather than letting Gson's escape, and this guard must keep catching
   * every shape the read can refuse.
   */
  private static String settingKey(final JSONObject args) {
    try {
      return args.getString("key", null);
    } catch (final IllegalStateException | UnsupportedOperationException | JSONException e) {
      return null;
    }
  }

  /**
   * The setting whose {@link GlobalConfiguration#publishableValue(Object)} rule governs the logged {@code value}
   * argument, or {@code null} when there is none to apply. That is the same single rule the settings READERS
   * publish under - {@code GET /api/v1/server}, the MCP {@code get_server_settings} tool and {@code SELECT FROM
   * schema:database} all call it.
   * <p>
   * This used to answer a boolean taken from {@link GlobalConfiguration#isHidden()}, which covers a setting that
   * IS a secret and says nothing about one that CONTAINS a secret: the credentials embedded in
   * {@code arcadedb.server.defaultDatabases} were written to this log in clear while every getter masked them
   * (issue #8038). An unresolvable key is still not redacted: the tool rejects it before it can change anything.
   */
  private static GlobalConfiguration settingToRedactWith(final String key) {
    if (key == null || key.isEmpty())
      return null;
    return GlobalConfiguration.findByKey(key);
  }

  /**
   * The {@code value} argument as this log line may carry it. {@link GlobalConfiguration#publishableValue(Object)}
   * masks a WHOLLY hidden setting whatever type the argument arrived as, but its EMBEDDED-credential rule is
   * defined on the text and so only fires for a {@code String}. An argument of another JSON type still reaches the
   * log through {@code toString()} in the renderer above, so it is that text which has to be redacted, or
   * {@code {"key":"arcadedb.server.defaultDatabases","value":{...}}} would be logged verbatim - the one shape of
   * this argument the rest of this change does not cover (PR #8080 review).
   * <p>
   * A {@link JSONArray} needs none of it: the renderer prints its element COUNT and none of its content. The
   * redacted text is returned only when it differs from the original, so an ordinary setting's numeric argument is
   * still logged as {@code value=8} rather than becoming a quoted string.
   */
  private static Object publishableArgument(final GlobalConfiguration setting, final Object raw) {
    if (raw == null || raw instanceof String || raw instanceof JSONArray)
      return setting.publishableValue(raw);

    final String asText = String.valueOf(raw);
    final Object published = setting.publishableValue(asText);
    return asText.equals(published) ? raw : published;
  }

  /** A name or a URI the client sent, as a log line carries it. */
  static String nameForLog(final String name) {
    return abbreviateForLog(name, LOGGED_NAME_LENGTH);
  }

  /** The arguments of a call or the message of a failure, as a log line carries them. */
  private static String detailForLog(final String detail) {
    return abbreviateForLog(detail, LOGGED_DETAIL_LENGTH);
  }

  /**
   * The first {@code maxLength} characters of {@code text}, followed by {@code ...} when there is more, on one line
   * ({@link #sanitizeForLog}). Only the part that is kept is looked at.
   */
  private static String abbreviateForLog(final String text, final int maxLength) {
    return text.length() <= maxLength ? sanitizeForLog(text) : sanitizeForLog(text.substring(0, maxLength)) + "...";
  }

  /**
   * {@code value} with every control character and every Unicode line or paragraph separator written as an escape, so that it
   * stays on the line it is written to. The same instance when it has none.
   */
  private static String sanitizeForLog(final String value) {
    final int length = value.length();
    int i = 0;
    while (i < length && !isEscapedInLog(value.charAt(i)))
      ++i;
    if (i == length)
      return value;

    final StringBuilder escaped = new StringBuilder(length + 16).append(value, 0, i);
    for (; i < length; i++) {
      final char c = value.charAt(i);
      if (c == '\n')
        escaped.append("\\n");
      else if (c == '\r')
        escaped.append("\\r");
      else if (c == '\t')
        escaped.append("\\t");
      else if (isEscapedInLog(c))
        escaped.append("\\u").append(HexFormat.of().toHexDigits(c));
      else
        escaped.append(c);
    }
    return escaped.toString();
  }

  private static boolean isEscapedInLog(final char c) {
    return Character.isISOControl(c) || c == '\u2028' || c == '\u2029';
  }

  private static String formatResult(final String toolName, final JSONObject result) {
    return switch (toolName) {
      case "list_databases" -> result.getJSONArray("databases", new JSONArray()).length() + " database(s)";
      case "get_schema" -> result.getJSONArray("types", new JSONArray()).length() + " type(s)";
      case "query", "execute_command" -> result.getInt("count", 0) + " record(s)";
      case "sample_records" -> result.getInt("recordsReturned", 0) + " record(s) across "
          + result.getInt("sampledTypes", 0) + " type(s)";
      case "vector_search" -> result.getInt("count", 0) + " neighbor(s)";
      case "full_text_search" -> result.getInt("count", 0) + " hit(s)";
      case "hybrid_search" -> result.getInt("count", 0) + " fused hit(s)";
      case "check_citations" -> result.getJSONArray("cited", new JSONArray()).length() + " cited, "
          + result.getJSONArray("invalid", new JSONArray()).length() + " invalid";
      case "upsert_entity", "upsert_relationship" -> result.getInt("count", 0) + " record(s)";
      case "server_status" -> "ok";
      case "profiler_start" -> result.getString("status", "ok");
      case "profiler_stop" -> result.getInt("totalQueries", 0) + " queries captured";
      case "profiler_status" -> result.getBoolean("recording", false) ? "recording" : "idle";
      case "get_server_settings" -> result.getJSONArray("settings", new JSONArray()).length() + " setting(s)";
      case "set_server_setting" -> result.getString("key", "") + " updated";
      default -> "ok";
    };
  }

  private static MCPResponse toolError(final Object id, final String message) {
    final JSONObject result = new JSONObject();
    final JSONArray content = new JSONArray();
    content.put(new JSONObject()
        .put("type", "text")
        .put("text", message));
    result.put("content", content);
    result.put("isError", true);
    return result(id, result);
  }

  /** The member when it is a string, {@code null} otherwise. */
  private static String textMember(final JSONObject json, final String name) {
    return json.opt(name) instanceof String string ? string : null;
  }

  /**
   * Reads a member that the protocol types as a string, deciding on the value's own JSON type rather than on what
   * a converting accessor makes of it. {@link JSONObject#getString(String, String)} delegates to Gson, which
   * unwraps a one-element array to that element and stringifies a bare number or boolean, raising only for any
   * other shape. Array arity would then decide whether a request is executed or refused. {@link JSONObject#opt}
   * maps each JSON type to its Java counterpart without converting between them, so comparing the result against
   * String admits the JSON strings and nothing else.
   *
   * @return the member's value, or defaultValue when the member is absent or JSON null.
   *
   * @throws IllegalArgumentException when the member is present with any other JSON type. Callers translate this
   *                                  into the JSON-RPC error that fits where the member sits.
   */
  private static String stringMember(final JSONObject json, final String name, final String defaultValue) {
    final Object value = json.opt(name);
    if (value == null)
      return defaultValue;
    if (value instanceof String string)
      return string;
    throw new IllegalArgumentException("'" + name + "' must be a string");
  }

  /**
   * A JSON-RPC id that a response can be correlated by. MCP 2025-03-26 narrows JSON-RPC 2.0 to a string or an
   * integer and forbids null, so fractional numbers, booleans and structured values are rejected too. Note
   * that {@link JSONObject#opt} maps a JSON null to a Java null, which this correctly refuses.
   */
  private static boolean isValidRequestId(final Object id) {
    return id instanceof String || id instanceof Integer || id instanceof Long || id instanceof Short
        || id instanceof Byte || id instanceof java.math.BigInteger;
  }

  private static boolean isResponse(final JSONObject message) {
    if (message == null || message.has("method") || !message.has("id") || !isValidRequestId(message.opt("id")))
      return false;

    // Compared through opt rather than read as a string. This probe runs before anything else in dispatch, so it
    // is the one member read that cannot sit under a guard: it decides whether a reply is owed at all, and a raise
    // here would escape as a transport failure with no envelope. opt maps any JSON shape to an object instead of
    // demanding one, so a 'jsonrpc' that is not the string "2.0" simply means this payload is not a response.
    return "2.0".equals(message.opt("jsonrpc"))
        && message.has("result") != message.has("error");
  }

  private static MCPResponse result(final Object id, final JSONObject result) {
    final JSONObject response = new JSONObject();
    response.put("jsonrpc", "2.0");
    response.put("id", id);
    response.put("result", result);
    return new MCPResponse(200, response);
  }

  private static MCPResponse error(final Object id, final int code, final String message, final int httpStatus) {
    return new MCPResponse(httpStatus, errorObject(id, code, message));
  }

  /**
   * Builds a bare JSON-RPC error object. Shared with the transports, which have to emit errors of their own
   * (an unparseable payload, or a batch element that is not an object) outside of any dispatch.
   */
  public static JSONObject errorObject(final Object id, final int code, final String message) {
    final JSONObject response = new JSONObject();
    response.put("jsonrpc", "2.0");
    response.put("id", id);
    response.put("error", new JSONObject().put("code", code).put("message", message));
    return response;
  }

  /**
   * Routes a JSON-RPC batch, which MCP 2025-03-26 requires every receiver to support. Each element is
   * dispatched independently and only the elements that are requests contribute a response, so a batch made
   * only of notifications and/or responses yields an empty array and the transport answers with no body. A batch
   * {@link #refuseBatch} refuses yields that one error and none of its elements is dispatched.
   *
   * @param heap what the answers are charged to, all of them together: the caller closes it when they are gone
   */
  public JSONArray dispatchBatch(final JSONArray batch, final ServerSecurityUser user, final RunningQuery.Client client,
      final ResponseHeap heap) {
    final JSONArray responses = new JSONArray();
    final MCPResponse refusal = refuseBatch(batch, user);
    if (refusal != null)
      return responses.put(refusal.json());

    for (int i = 0; i < batch.length(); i++) {
      final Object element = batch.get(i);
      if (element instanceof JSONObject request) {
        final MCPResponse response = dispatch(request, user, client, heap);
        if (response.json() != null)
          responses.put(response.json());
      } else
        // A non-object element cannot carry an id, so the error is reported with a null one, per JSON-RPC 2.0.
        responses.put(errorObject(null, -32600, "Invalid Request: batch element is not a JSON object"));
    }
    return responses;
  }
}
