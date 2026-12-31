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
package com.arcadedb.server.grpc;

import com.arcadedb.server.http.handler.OpenApiSpecGenerator;
import com.arcadedb.server.http.handler.PostServerCommandHandler;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every HTTP operation states its gRPC counterpart, and every rpc its HTTP one, or the reason there is none.
 * <p>
 * Nothing else makes an endpoint added to one protocol a question about the other: the two drift apart one feature at a time, and a
 * user of the protocol left behind is the first to notice. This census does not require parity, it requires a decision. An operation
 * goes in exactly one of three tables:
 * <ul>
 * <li>{@link #ON_GRPC}: the rpcs that do the same work;</li>
 * <li>{@link #HTTP_ONLY}: it does not belong on gRPC, with the reason;</li>
 * <li>{@link #MISSING_ON_GRPC}: it would make sense on gRPC and is not there yet.</li>
 * </ul>
 * An rpc no operation names goes in {@link #GRPC_ONLY}, with how the same is done over HTTP.
 * <p>
 * Both sides are read from their authority. The rpcs come from the compiled proto. The operations come from the OpenAPI document,
 * which {@code OpenApiSpecGenerationIT} and the {@code *RegisteredRoutesMatchApiSpecTest} of each plugin hold equal to the routes the
 * server registers. {@code POST /api/v1/server} is one operation there and one command per verb here, read from the constants
 * {@link PostServerCommandHandler} dispatches on: a verb matched against an inline literal instead of a constant is out of range.
 */
class GrpcHttpParityCensusTest {
  private static final String SERVER_COMMAND = "POST /api/v1/server";

  /** The HTTP operations gRPC has, and the rpcs that do the same work. */
  private static final Map<String, List<String>> ON_GRPC = new HashMap<>();

  /** The HTTP operations that do not belong on gRPC, and why. */
  private static final Map<String, String> HTTP_ONLY = new HashMap<>();

  /** The HTTP operations a gRPC client has no way to run yet. Adding the rpc moves the entry to {@link #ON_GRPC}. */
  private static final Set<String> MISSING_ON_GRPC = Set.of(
      "GET /api/v1/server/backups/{database}/{archive}",
      "GET /api/v1/cluster",
      "DELETE /api/v1/cluster/peer/{peerId}",
      "POST /api/v1/cluster/leader",
      "POST /api/v1/cluster/stepdown",
      "POST /api/v1/cluster/leave",
      "POST /api/v1/cluster/verify/{database}",
      "POST /api/v1/cluster/resync/{database}",
      "POST /api/v1/cluster/accept-copy/{database}",
      command("list queries"),
      command("terminate query"),
      command("terminate queries"),
      command("list transactions"),
      command("terminate transaction"));

  /** The rpcs no HTTP operation names, and how the same is done over HTTP. */
  private static final Map<String, String> GRPC_ONLY = Map.of(
      "Ping", "authenticated round trip of a gRPC channel; HTTP has /health, /ready and any authenticated GET",
      "GetDatabaseInfo", "HTTP reads the schema and the counts with a query",
      "CreateRecord", "HTTP runs an INSERT through /command",
      "UpdateRecord", "HTTP runs an UPDATE through /command",
      "LookupByRid", "HTTP selects from the RID through /query",
      "DeleteRecord", "HTTP runs a DELETE through /command",
      "BulkInsert", "HTTP runs INSERT statements through /command, or loads a graph through /batch",
      "InsertStream", "HTTP has the insert session of the /ws WebSocket, which OpenAPI cannot describe",
      "InsertBidirectional", "HTTP has the insert session of the /ws WebSocket, which OpenAPI cannot describe");

  static {
    // Queries, commands, transactions
    onGrpc("GET /api/v1/query/{database}/{language}/{command}", "ExecuteQuery");
    onGrpc("POST /api/v1/query/{database}", "ExecuteQuery", "StreamQuery");
    onGrpc("POST /api/v1/command/{database}", "ExecuteCommand");
    onGrpc("POST /api/v1/batch/{database}", "GraphBatchLoad");
    onGrpc("POST /api/v1/begin/{database}", "BeginTransaction");
    onGrpc("POST /api/v1/commit/{database}", "CommitTransaction");
    onGrpc("POST /api/v1/rollback/{database}", "RollbackTransaction");
    onGrpc("GET /api/v1/progress/{database}", "GetProgress");

    // Retrieval and time series
    onGrpc("POST /api/v1/vector/{database}/search", "VectorSearch");
    onGrpc("POST /api/v1/vector/{database}/hybrid", "HybridSearch");
    onGrpc("POST /api/v1/vector/{database}/fulltext", "FullTextSearch");
    onGrpc("POST /api/v1/ts/{database}/write", "TimeSeriesWrite", "TimeSeriesWriteStream");
    onGrpc("POST /api/v1/ts/{database}/query", "TimeSeriesQuery");
    onGrpc("GET /api/v1/ts/{database}/latest", "TimeSeriesLatest");

    // Server, probes, sessions
    onGrpc("GET /api/v1/server", "GetServerInfo");
    onGrpc("GET /api/v1/databases", "ListDatabases");
    onGrpc("GET /api/v1/exists/{database}", "ExistsDatabase");
    onGrpc("GET /api/v1/health", "Health");
    onGrpc("HEAD /api/v1/health", "Health");
    onGrpc("GET /api/v1/ready", "Ready");
    onGrpc("HEAD /api/v1/ready", "Ready");
    onGrpc("GET /api/v1/sessions", "ListSessions");

    // Security administration
    onGrpc("GET /api/v1/server/users", "ListUsers");
    onGrpc("POST /api/v1/server/users", "CreateUser");
    onGrpc("PUT /api/v1/server/users", "UpdateUser");
    onGrpc("DELETE /api/v1/server/users", "DeleteUser");
    onGrpc("GET /api/v1/server/groups", "ListGroups");
    onGrpc("POST /api/v1/server/groups", "SaveGroup");
    onGrpc("DELETE /api/v1/server/groups", "DeleteGroup");
    onGrpc("GET /api/v1/server/api-tokens", "ListApiTokens");
    onGrpc("POST /api/v1/server/api-tokens", "CreateApiToken");
    onGrpc("DELETE /api/v1/server/api-tokens", "DeleteApiToken");
    onGrpc("GET /api/v1/server/security/export", "ExportSecurity");
    onGrpc("POST /api/v1/server/security/import", "ImportSecurity");

    // Backups and cluster
    onGrpc("DELETE /api/v1/server/backups/{database}/{archive}", "DeleteBackup");
    onGrpc("POST /api/v1/cluster/peer", "ConnectCluster");
    onGrpc("POST /api/v1/cluster/accept-diverged/{database}", "AcceptDivergedDatabase");
    onGrpc("POST /api/v1/cluster/accept-stale-snapshot", "AcceptStaleSnapshot");

    // The verbs of POST /api/v1/server
    onGrpc(command("list databases"), "ListDatabases");
    onGrpc(command("shutdown"), "Shutdown");
    onGrpc(command("create database"), "CreateDatabase");
    onGrpc(command("drop database"), "DropDatabase");
    onGrpc(command("close database"), "CloseDatabase");
    onGrpc(command("open database"), "OpenDatabase");
    onGrpc(command("align database"), "AlignDatabase");
    onGrpc(command("create user"), "CreateUser");
    onGrpc(command("drop user"), "DeleteUser");
    onGrpc(command("connect cluster"), "ConnectCluster");
    onGrpc(command("disconnect cluster"), "DisconnectCluster");
    onGrpc(command("set database setting"), "SetDatabaseSetting");
    onGrpc(command("set server setting"), "SetServerSetting");
    onGrpc(command("get server events"), "GetServerEvents");
    onGrpc(command("get backup config"), "GetBackupConfig");
    onGrpc(command("set backup config"), "SetBackupConfig");
    onGrpc(command("list backups"), "ListBackups");
    onGrpc(command("trigger backup"), "TriggerBackup");
    onGrpc(command("restore backup"), "RestoreBackup");
    onGrpc(command("delete backup"), "DeleteBackup");
    onGrpc(command("restore database"), "RestoreDatabase");
    onGrpc(command("import database"), "ImportDatabase");
    onGrpc(command("profiler"), "ProfilerStart", "ProfilerStop", "ProfilerReset", "ProfilerResults", "ProfilerList", "ProfilerLoad");

    httpOnly("gRPC has no session: every call carries its own credentials (issue #7310)",
        "POST /api/v1/login", "POST /api/v1/logout");
    httpOnly("one node of the cluster calls it on another, no client does",
        "POST /api/v1/cluster/auth-session", "POST /api/v1/cluster/bootstrap-state", "POST /api/v1/cluster/capabilities",
        "POST /api/v1/cluster/security-seed", "GET /api/v1/ha/snapshot/{database}", "GET /api/v1/ha/snapshot/{database}/checksums");
    httpOnly("the HTTP API Grafana's data source calls",
        "GET /api/v1/ts/{database}/grafana/health", "GET /api/v1/ts/{database}/grafana/metadata",
        "POST /api/v1/ts/{database}/grafana/query");
    httpOnly("the HTTP API Prometheus defines",
        "GET /prometheus", "POST /api/v1/ts/{database}/prom/write", "POST /api/v1/ts/{database}/prom/read",
        "GET /api/v1/ts/{database}/prom/api/v1/query", "GET /api/v1/ts/{database}/prom/api/v1/query_range",
        "GET /api/v1/ts/{database}/prom/api/v1/labels", "GET /api/v1/ts/{database}/prom/api/v1/label/{name}/values",
        "GET /api/v1/ts/{database}/prom/api/v1/series");
    httpOnly("MCP is a protocol of its own, carried over HTTP, and this is its endpoint and its configuration",
        "POST /api/v1/mcp", "GET /api/v1/mcp/config", "POST /api/v1/mcp/config");
    httpOnly("backs the AI assistant of Studio",
        "GET /api/v1/ai/config", "POST /api/v1/ai/activate", "POST /api/v1/ai/chat", "POST /api/v1/ai/chat/stream",
        "POST /api/v1/ai/analyze-profiler", "GET /api/v1/ai/chats", "GET /api/v1/ai/chats/{id}", "PUT /api/v1/ai/chats/{id}",
        "DELETE /api/v1/ai/chats/{id}");
    httpOnly("backs the Support tab of Studio",
        "GET /api/v1/server/support", "POST /api/v1/server/support/register", "DELETE /api/v1/server/support/register",
        "POST /api/v1/server/support/installation", "POST /api/v1/server/support/connect", "GET /api/v1/server/support/connect",
        "DELETE /api/v1/server/support/connect", "GET /api/v1/server/support/peers", "POST /api/v1/server/support/peer-query",
        "POST /api/v1/server/support/preview", "POST /api/v1/server/support/bundle", "GET /api/v1/server/support/issues",
        "POST /api/v1/server/support/issues", "GET /api/v1/server/support/issues/{number}",
        "PUT /api/v1/server/support/issues/{number}", "POST /api/v1/server/support/issues/{number}/comments",
        "POST /api/v1/server/support/issues/{number}/attachments",
        "POST /api/v1/server/support/issues/{number}/requests/{requestId}/response",
        "POST /api/v1/server/support/issues/{number}/responses", "POST /api/v1/server/support/screenshots",
        "DELETE /api/v1/server/support/screenshots/{id}");
  }

  @Test
  void everyHttpOperationStatesItsGrpcCounterpart() throws Exception {
    final Set<String> operations = httpOperations();
    final Set<String> decided = new TreeSet<>(ON_GRPC.keySet());
    decided.addAll(HTTP_ONLY.keySet());
    decided.addAll(MISSING_ON_GRPC);

    final Set<String> undecided = new TreeSet<>(operations);
    undecided.removeAll(decided);
    assertThat(undecided)
        .as("HTTP operations with no decision about gRPC: add the rpc to arcadedb-server.proto and name it in ON_GRPC, or record why"
            + " there is none in HTTP_ONLY or MISSING_ON_GRPC")
        .isEmpty();

    decided.removeAll(operations);
    assertThat(decided).as("operations recorded here that the HTTP API no longer has: remove or rename the entry").isEmpty();
  }

  @Test
  void everyRpcStatesItsHttpCounterpart() {
    final Set<String> rpcs = EveryRpcIsImplementedCensusTest.rpcNames();
    assertThat(rpcs).as("the census must read the rpcs of arcadedb-server.proto").contains("ExecuteCommand", "CreateDatabase");

    final Set<String> decided = new TreeSet<>(GRPC_ONLY.keySet());
    ON_GRPC.values().forEach(decided::addAll);

    final Set<String> undecided = new TreeSet<>(rpcs);
    undecided.removeAll(decided);
    assertThat(undecided)
        .as("rpcs with no decision about HTTP: name each in ON_GRPC beside the operation that does the same work, or record in GRPC_ONLY"
            + " how it is done over HTTP")
        .isEmpty();

    decided.removeAll(rpcs);
    assertThat(decided).as("rpcs recorded here that arcadedb-server.proto does not declare: remove or rename the entry").isEmpty();
  }

  @Test
  void anOperationIsDecidedOnce() {
    final List<String> decisions = new ArrayList<>(ON_GRPC.keySet());
    decisions.addAll(HTTP_ONLY.keySet());
    decisions.addAll(MISSING_ON_GRPC);
    assertThat(decisions).as("an operation is in one of ON_GRPC, HTTP_ONLY and MISSING_ON_GRPC").doesNotHaveDuplicates();

    final Set<String> both = new TreeSet<>(GRPC_ONLY.keySet());
    both.removeIf(rpc -> ON_GRPC.values().stream().noneMatch(rpcs -> rpcs.contains(rpc)));
    assertThat(both).as("rpcs in GRPC_ONLY that ON_GRPC gives an HTTP operation").isEmpty();
  }

  /** Every operation of the OpenAPI document as "METHOD path", with the server command replaced by its verbs. */
  private static Set<String> httpOperations() throws IllegalAccessException {
    final Set<String> operations = new TreeSet<>();
    new OpenApiSpecGenerator(null).generateSpec().getPaths()
        .forEach((path, item) -> item.readOperationsMap().keySet().forEach(method -> operations.add(method + " " + path)));
    // Reach: a core route and a plugin's, or the census has lost the document
    assertThat(operations).as("the census must read the document of OpenApiSpecGenerator")
        .contains("POST /api/v1/command/{database}", "GET /api/v1/cluster", SERVER_COMMAND);

    final Set<String> verbs = serverCommandVerbs();
    assertThat(verbs).as("the census must read the verbs of PostServerCommandHandler").contains("create database", "list queries");

    operations.remove(SERVER_COMMAND);
    verbs.forEach(verb -> operations.add(command(verb)));
    return operations;
  }

  private static Set<String> serverCommandVerbs() throws IllegalAccessException {
    final Set<String> verbs = new TreeSet<>();
    for (final Field field : PostServerCommandHandler.class.getDeclaredFields())
      if (field.getType() == String.class && Modifier.isStatic(field.getModifiers()) && Modifier.isFinal(field.getModifiers())) {
        field.setAccessible(true);
        verbs.add((String) field.get(null));
      }
    return verbs;
  }

  private static String command(final String verb) {
    return SERVER_COMMAND + " '" + verb + "'";
  }

  private static void onGrpc(final String operation, final String... rpcs) {
    assertThat(ON_GRPC.put(operation, List.of(rpcs))).as("%s is listed twice", operation).isNull();
  }

  private static void httpOnly(final String reason, final String... operations) {
    for (final String operation : operations)
      assertThat(HTTP_ONLY.put(operation, reason)).as("%s is listed twice", operation).isNull();
  }
}
