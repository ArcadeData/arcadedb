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

import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.BackupRefusedException;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.security.ServerSecurityUser;
import io.micrometer.core.instrument.Metrics;
import io.undertow.server.HttpServerExchange;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.logging.Level;

public class PostServerCommandHandler extends AbstractServerHttpHandler {
  private static final String LIST_DATABASES       = "list databases";
  private static final String SHUTDOWN             = "shutdown";
  private static final String CREATE_DATABASE      = "create database";
  private static final String DROP_DATABASE        = "drop database";
  private static final String CLOSE_DATABASE       = "close database";
  private static final String OPEN_DATABASE        = "open database";
  private static final String CREATE_USER          = "create user";
  private static final String DROP_USER            = "drop user";
  private static final String CONNECT_CLUSTER      = "connect cluster";
  private static final String DISCONNECT_CLUSTER   = "disconnect cluster";
  private static final String SET_DATABASE_SETTING = "set database setting";
  private static final String SET_SERVER_SETTING   = "set server setting";
  private static final String GET_SERVER_EVENTS    = "get server events";
  private static final String ALIGN_DATABASE       = "align database";
  private static final String GET_BACKUP_CONFIG    = "get backup config";
  private static final String SET_BACKUP_CONFIG    = "set backup config";
  private static final String LIST_BACKUPS         = "list backups";
  private static final String TRIGGER_BACKUP       = "trigger backup";
  private static final String RESTORE_BACKUP       = "restore backup";
  private static final String DELETE_BACKUP        = "delete backup";
  private static final String RESTORE_DATABASE     = "restore database";
  private static final String IMPORT_DATABASE      = "import database";
  private static final String PROFILER             = "profiler";
  // Issue #9680: open to every authenticated user, each seeing and stopping only their own work unless root
  private static final String LIST_QUERIES          = "list queries";
  private static final String TERMINATE_QUERY       = "terminate query";
  private static final String TERMINATE_QUERIES     = "terminate queries";
  private static final String LIST_TRANSACTIONS     = "list transactions";
  private static final String TERMINATE_TRANSACTION = "terminate transaction";

  /**
   * The transport-independent implementation of these commands, shared with gRPC's
   * {@code ArcadeDbAdminService} so the two protocols cannot drift apart on what an administrative
   * operation does (issue #7304). What stays in this handler is the command-string grammar, the
   * leader forwarding, the mapping onto HTTP status codes, and the operations that stream progress
   * over the exchange.
   */
  private final ServerControlPlane controlPlane;

  public PostServerCommandHandler(final HttpServer httpServer) {
    super(httpServer);
    this.controlPlane = new ServerControlPlane(httpServer.getServer());
  }

  @Override
  protected boolean mustExecuteOnWorkerThread() {
    return true;
  }

  @Override
  public ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
      final JSONObject payload) throws IOException {

    // No body at all: a body that was sent and could not be parsed never gets here, the shared pipeline refuses it (issue #10395)
    final String command = payload != null && payload.has("command") ? payload.getString("command").trim() : null;
    if (command == null)
      return new ExecutionResponse(400, "{ \"error\" : \"Server command is null\"}");

    final JSONObject response = new JSONObject().put("result", "ok");

    final String command_lc = command.toLowerCase(Locale.ENGLISH).trim();

    if (LIST_DATABASES.equals(command_lc))
      return listDatabases(user);
    else if (isRunningWorkCommand(command_lc))
      return runningWorkCommand(command, command_lc, user, payload);
    else
      checkRootUser(user);

    // The database a `create database` or `drop database` names, resolved once. Null for every other command
    final boolean createsDatabase = isCommand(command_lc, CREATE_DATABASE);
    final String targetDatabase = createsDatabase ? extractTarget(command, CREATE_DATABASE)
        : isCommand(command_lc, DROP_DATABASE) ? extractTarget(command, DROP_DATABASE) : null;

    // Commands that must run on the leader: forward if this node is a replica
    if (isForwardedToLeader(command_lc)) {
      final ExecutionResponse forwarded = forwardToLeaderIfReplica(exchange, payload, user,
          isLongRunningForwardedCommand(command_lc));
      // The leader's progress stream was relayed straight to the client (issue #7603): the response is already on
      // the wire, and null is how a handler says so to AbstractServerHttpHandler.
      if (forwarded == LeaderCommandForwarder.STREAMED)
        return null;
      if (forwarded != null) {
        if (forwarded.getCode() == 200 && targetDatabase != null)
          awaitForwardedCommandApplied(targetDatabase, createsDatabase);
        return forwarded;
      }
    }

    if (isCommand(command_lc, SHUTDOWN))
      shutdownServer(extractTarget(command, SHUTDOWN));
    else if (createsDatabase)
      createDatabase(targetDatabase);
    else if (targetDatabase != null)
      dropDatabase(targetDatabase);
    else if (isCommand(command_lc, CLOSE_DATABASE))
      closeDatabase(extractTarget(command, CLOSE_DATABASE));
    else if (isCommand(command_lc, OPEN_DATABASE))
      openDatabase(extractTarget(command, OPEN_DATABASE));
    else if (isCreateUser(command_lc))
      createUser(extractTarget(command, CREATE_USER));
    else if (isCommand(command_lc, DROP_USER))
      dropUser(extractTarget(command, DROP_USER));
    else if (isCommand(command_lc, CONNECT_CLUSTER))
      return connectCluster(extractTarget(command, CONNECT_CLUSTER));
    else if (DISCONNECT_CLUSTER.equals(command_lc))
      disconnectCluster();
    else if (isCommand(command_lc, SET_DATABASE_SETTING))
      setDatabaseSetting(extractTarget(command, SET_DATABASE_SETTING));
    else if (isCommand(command_lc, SET_SERVER_SETTING))
      setServerSetting(extractTarget(command, SET_SERVER_SETTING));
    else if (isCommand(command_lc, GET_SERVER_EVENTS))
      response.put("result", getServerEvents(extractTarget(command, GET_SERVER_EVENTS)));
    else if (isCommand(command_lc, ALIGN_DATABASE))
      alignDatabase(extractTarget(command, ALIGN_DATABASE));
    else if (GET_BACKUP_CONFIG.equals(command_lc))
      return getBackupConfig();
    else if (SET_BACKUP_CONFIG.equals(command_lc))
      return setBackupConfig(payload);
    else if (isCommand(command_lc, LIST_BACKUPS))
      return listBackups(extractTarget(command, LIST_BACKUPS));
    else if (isCommand(command_lc, TRIGGER_BACKUP))
      return triggerBackup(extractTarget(command, TRIGGER_BACKUP));
    else if (isCommand(command_lc, RESTORE_BACKUP))
      return restoreBackup(extractTarget(command, RESTORE_BACKUP), payload, exchange);
    else if (isCommand(command_lc, DELETE_BACKUP))
      return deleteBackup(extractTarget(command, DELETE_BACKUP));
    else if (isCommand(command_lc, RESTORE_DATABASE))
      return restoreDatabase(extractTarget(command, RESTORE_DATABASE), exchange);
    else if (isCommand(command_lc, IMPORT_DATABASE))
      return importDatabase(extractTarget(command, IMPORT_DATABASE), exchange);
    else if (isCommand(command_lc, PROFILER))
      return handleProfilerCommand(extractTarget(command, PROFILER));
    else {
      Metrics.counter("http.server-command.invalid").increment();

      return new ExecutionResponse(400, "{ \"error\" : \"Server command not valid\"}");
    }

    return new ExecutionResponse(200, response.toString());
  }

  // ---------------------------------------------------------------------------------------------
  // The commands whose implementation moved to ServerControlPlane (issue #7304). Each wrapper runs
  // the shared implementation and then increments this command's http.* counter.
  //
  // The counters stay on this side of the split because they count HTTP requests, and
  // ServerControlPlane now serves gRPC as well: incrementing them there would fold gRPC admin
  // traffic into the HTTP dashboards. gRPC counts its own admin calls per method in
  // GrpcMetricsInterceptor.
  //
  // The increment comes AFTER the call, never before it. Every one of these counters used to be
  // incremented inside the moved method, past that method's own validation, so a command rejected
  // for an empty database name or a password the policy refuses was never counted. Chaining the
  // increment onto the receiver would have counted attempts instead, because Java evaluates the
  // receiver first.
  // ---------------------------------------------------------------------------------------------

  private static boolean isRunningWorkCommand(final String command_lc) {
    return isCommand(command_lc, LIST_QUERIES) || isCommand(command_lc, TERMINATE_QUERY)
        || isCommand(command_lc, TERMINATE_QUERIES) || isCommand(command_lc, LIST_TRANSACTIONS)
        || isCommand(command_lc, TERMINATE_TRANSACTION);
  }

  /**
   * The commands that list and stop running work (issue #9680):
   * <ul>
   * <li>{@code list queries [database <name>] [tag <label>]} - the label runs to the end of the command;</li>
   * <li>{@code terminate query <id>}, {@code terminate queries tag <label>};</li>
   * <li>{@code list transactions}, {@code terminate transaction <session id>}.</li>
   * </ul>
   * A terminate waits for the work to end before answering, up to the payload's {@code wait} in milliseconds (5 s when
   * absent, 10 s at most), and says how it ended. Never forwarded to the leader: each node lists and stops its own work.
   * Never held behind the query admission gate either - this handler does not take it - so a saturated server can still
   * be relieved.
   */
  private ExecutionResponse runningWorkCommand(final String command, final String command_lc, final ServerSecurityUser user,
      final JSONObject payload) {
    final long waitMs = payload.getLong("wait", -1L);
    final Object result;
    if (isCommand(command_lc, LIST_QUERIES)) {
      String rest = command.substring(LIST_QUERIES.length()).strip();
      String database = null;
      String tag = null;
      if (startsWithKeyword(rest, "database ")) {
        rest = rest.substring("database ".length()).strip();
        final int space = rest.indexOf(' ');
        database = space < 0 ? rest : rest.substring(0, space);
        rest = space < 0 ? "" : rest.substring(space + 1).strip();
      }
      if (startsWithKeyword(rest, "tag ")) {
        tag = rest.substring("tag ".length()).strip();
        rest = "";
      }
      if (!rest.isEmpty() || (database != null && database.isEmpty()) || (tag != null && tag.isEmpty()))
        return invalidRunningWorkCommand("list queries [database <name>] [tag <label>]");
      result = controlPlane.listQueries(user, database, tag);
      Metrics.counter("http.list-queries").increment();

    } else if (isCommand(command_lc, TERMINATE_QUERIES)) {
      final String rest = command.substring(TERMINATE_QUERIES.length()).strip();
      if (!startsWithKeyword(rest, "tag ") || rest.substring("tag ".length()).isBlank())
        return invalidRunningWorkCommand("terminate queries tag <label>");
      result = controlPlane.terminateQueriesByTag(user, rest.substring("tag ".length()).strip(), waitMs);
      Metrics.counter("http.terminate-query").increment();

    } else if (isCommand(command_lc, TERMINATE_QUERY)) {
      final String id = command.substring(TERMINATE_QUERY.length()).strip();
      if (id.isEmpty() || id.indexOf(' ') >= 0)
        return invalidRunningWorkCommand("terminate query <id>");
      result = controlPlane.terminateQuery(user, id, waitMs);
      Metrics.counter("http.terminate-query").increment();

    } else if (isCommand(command_lc, LIST_TRANSACTIONS)) {
      if (!command_lc.equals(LIST_TRANSACTIONS))
        return invalidRunningWorkCommand("list transactions");
      result = controlPlane.listTransactions(user);
      Metrics.counter("http.list-transactions").increment();

    } else {
      final String sessionId = command.substring(TERMINATE_TRANSACTION.length()).strip();
      if (sessionId.isEmpty() || sessionId.indexOf(' ') >= 0)
        return invalidRunningWorkCommand("terminate transaction <session id>");
      result = controlPlane.terminateTransaction(user, sessionId, waitMs);
      Metrics.counter("http.terminate-transaction").increment();
    }
    return new ExecutionResponse(200, new JSONObject().put("result", result).toString());
  }

  /**
   * Whether {@code command_lc} (lower-cased and trimmed) is the command spelled {@code keyword}, followed by its arguments or
   * by nothing. The keyword has to end where the text ends or at a whitespace: a plain prefix test read
   * {@code create databases foo} as {@code create database} of a database named {@code s foo}, {@code drop databases} as a
   * drop of a database named {@code s} and {@code create database1} as the creation of {@code 1}. A punctuation mark does not
   * end the keyword either, otherwise {@code drop database-s} would still drop the database named {@code -s}.
   */
  static boolean isCommand(final String command_lc, final String keyword) {
    if (!command_lc.startsWith(keyword))
      return false;
    return command_lc.length() == keyword.length() || Character.isWhitespace(command_lc.charAt(keyword.length()));
  }

  /**
   * {@code create user} is the one command whose argument is a JSON object, and the object was always accepted right after
   * the keyword (<code>create user{"name":...}</code>), so the opening brace ends this keyword too. Shared by the dispatch
   * and by {@link #isForwardedToLeader}, which have to agree.
   */
  static boolean isCreateUser(final String command_lc) {
    return isCommand(command_lc, CREATE_USER)
        || (command_lc.startsWith(CREATE_USER) && command_lc.charAt(CREATE_USER.length()) == '{');
  }

  private static boolean startsWithKeyword(final String text, final String keyword) {
    return text.regionMatches(true, 0, keyword, 0, keyword.length());
  }

  private static ExecutionResponse invalidRunningWorkCommand(final String syntax) {
    Metrics.counter("http.server-command.invalid").increment();
    return new ExecutionResponse(400,
        new JSONObject().put("error", "Server command not valid").put("detail", "Syntax: " + syntax).toString());
  }

  private void shutdownServer(final String serverName) throws IOException {
    controlPlane.shutdownServer(serverName);
    Metrics.counter("http.server-shutdown").increment();
  }

  private void closeDatabase(final String databaseName) {
    controlPlane.closeDatabase(databaseName);
    Metrics.counter("http.close-database").increment();
  }

  private void openDatabase(final String databaseName) {
    controlPlane.openDatabase(databaseName);
    Metrics.counter("http.open-database").increment();
  }

  private void createUser(final String payload) {
    controlPlane.createUser(new JSONObject(payload));
    Metrics.counter("http.create-user").increment();
  }

  private void dropUser(final String userName) {
    controlPlane.dropUser(userName);
    Metrics.counter("http.drop-user").increment();
  }

  /**
   * {@code connect cluster} answers 503 when the join succeeded but a security document could not be seeded to
   * the new peer, which is the status {@code POST /api/v1/cluster/peer} already gives the identical condition
   * (issue #7532, absorbing #7550). Before this the two verbs disagreed: that route answered 503 and named the
   * documents, while this one answered 200 and left the failure in a SEVERE log line, so an operator driving
   * the join through {@code POST /api/v1/server} had nothing their automation could branch on.
   * <p>
   * {@code result} is still present and still says the server joined, for the same reason the add-peer route
   * keeps it: that half did happen, and a caller that treated the whole call as a no-op would be wrong about
   * the cluster's membership. The counter is incremented either way - the command ran.
   */
  private ExecutionResponse connectCluster(final String serverAddress) {
    final ServerControlPlane.ConnectClusterResult result = controlPlane.connectCluster(serverAddress);
    Metrics.counter("http.connect-cluster").increment();

    final JSONObject response = new JSONObject().put("result", "ok");
    if (!result.hasFailedSeeds())
      return new ExecutionResponse(200, response.toString());

    // error/detail, not one long error: AbstractServerHttpHandler.error2json uses that split everywhere, and
    // Studio's globalNotifyError renders 'error' as the notification TITLE and 'detail' as its body.
    response.put("error", result.errorMessage());
    response.put("detail", result.detailMessage());
    response.put("failedSeeds", new JSONArray(result.failedSeeds()));
    return new ExecutionResponse(503, response.toString());
  }

  private void disconnectCluster() {
    controlPlane.disconnectCluster();
    Metrics.counter("http.server-disconnect").increment();
  }

  private void alignDatabase(final String databaseName) {
    controlPlane.alignDatabase(databaseName);
    Metrics.counter("http.align-database").increment();
  }

  private JSONObject getServerEvents(final String fileName) {
    final JSONObject events = controlPlane.getServerEvents(fileName);
    Metrics.counter("http.get-server-events").increment();
    return events;
  }

  private ExecutionResponse getBackupConfig() {
    final JSONObject config = controlPlane.getBackupConfig();
    Metrics.counter("http.get-backup-config").increment();
    return new ExecutionResponse(200, config.toString());
  }

  private ExecutionResponse listBackups(final String databaseName) {
    final JSONObject backups = controlPlane.listBackups(databaseName);
    Metrics.counter("http.list-backups").increment();
    return new ExecutionResponse(200, backups.toString());
  }

  private String extractTarget(String command, String keyword) {
    final int pos = command.toLowerCase(Locale.ROOT).indexOf(keyword);
    if (pos == -1)
      return "";

    return command.substring(pos + keyword.length()).trim();
  }

  /**
   * {@code set database setting <database> <key> <value>}. The command is tokenized on the first
   * space(s) before {@link ServerControlPlane#applySetting} strips quotes, so quoting cannot make a
   * space part of the database name or of the key.
   */
  private void setDatabaseSetting(final String triple) throws IOException {
    final String tripleTrimmed = triple.trim();
    final int firstSpace = tripleTrimmed.indexOf(" ");
    if (firstSpace == -1)
      throw new IllegalArgumentException("Expected <database> <key> <value>");

    final String pairTrimmed = tripleTrimmed.substring(firstSpace).trim();
    final int secondSpace = pairTrimmed.indexOf(" ");
    if (secondSpace == -1)
      throw new IllegalArgumentException("Expected <database> <key> <value>");

    controlPlane.setDatabaseSetting(tripleTrimmed.substring(0, firstSpace), pairTrimmed.substring(0, secondSpace),
        pairTrimmed.substring(secondSpace + 1));
  }

  /**
   * {@code set server setting <key> <value>}.
   */
  private void setServerSetting(final String pair) {
    final String pairTrimmed = pair.trim();

    final int firstSpace = pairTrimmed.indexOf(" ");
    if (firstSpace == -1)
      throw new IllegalArgumentException("Expected <key> <value>");

    controlPlane.setServerSetting(pairTrimmed.substring(0, firstSpace), pairTrimmed.substring(firstSpace + 1));
  }

  private ExecutionResponse setBackupConfig(final JSONObject payload) throws IOException {
    if (!payload.has("config"))
      throw new IllegalArgumentException("Missing 'config' in payload");

    final JSONObject result = controlPlane.setBackupConfig(payload.getJSONObject("config"));
    Metrics.counter("http.set-backup-config").increment();
    return new ExecutionResponse(200, result.toString());
  }

  /**
   * {@code trigger backup <database>}. A backup - or, since #7384, a restore - already running for the
   * same database is a 409 here and an {@code ABORTED} on gRPC; both carry the message the shared
   * implementation raised.
   */
  private ExecutionResponse triggerBackup(final String databaseName) {
    try {
      final JSONObject result = controlPlane.triggerBackup(databaseName);
      Metrics.counter("http.trigger-backup").increment();
      return new ExecutionResponse(200, result.toString());
    } catch (final ServerControlPlane.OperationInProgressException e) {
      return new ExecutionResponse(409, new JSONObject().put("error", e.getMessage()).toString());
    }
  }

  /**
   * {@code delete backup <database> <fileName>}. Both the database name and the file name can hold spaces, see
   * {@link #endOfBackupDatabaseName}.
   */
  private ExecutionResponse deleteBackup(final String args) {
    final int space = endOfBackupDatabaseName(args, "Usage: delete backup <database> <fileName>");

    final String databaseName = args.substring(0, space).trim();
    final String fileName = args.substring(space + 1).trim();

    final JSONObject result = controlPlane.deleteBackup(databaseName, fileName);
    Metrics.counter("http.delete-backup").increment();
    return new ExecutionResponse(200, result.toString());
  }

  /**
   * {@code profiler <start [timeout] | stop | reset | results | list | load <file>>}. Only the
   * sub-command grammar lives here; every branch runs the shared implementation.
   */
  private ExecutionResponse handleProfilerCommand(final String subCommand) {
    final String sub = subCommand.toLowerCase(Locale.ENGLISH).trim();

    if ("start".equals(sub) || sub.startsWith("start ")) {
      final String timeoutStr = sub.substring(5).trim();
      int timeoutSec = 0;
      if (!timeoutStr.isEmpty()) {
        try {
          timeoutSec = Integer.parseInt(timeoutStr);
        } catch (final NumberFormatException e) {
          return new ExecutionResponse(400, new JSONObject().put("error", "Invalid timeout value: " + timeoutStr).toString());
        }
      }
      return new ExecutionResponse(200, controlPlane.profilerStart(timeoutSec).toString());

    } else if ("stop".equals(sub))
      return new ExecutionResponse(200, controlPlane.profilerStop().toString());
    else if ("reset".equals(sub))
      return new ExecutionResponse(200, controlPlane.profilerReset().toString());
    else if ("results".equals(sub))
      return new ExecutionResponse(200, controlPlane.profilerResults().toString());
    else if ("list".equals(sub))
      return new ExecutionResponse(200, new JSONObject().put("result", controlPlane.profilerList()).toString());
    else if (sub.startsWith("load "))
      return new ExecutionResponse(200, controlPlane.profilerLoad(sub.substring(5).trim()).toString());
    else
      return new ExecutionResponse(400, new JSONObject().put("error", "Unknown profiler command: " + subCommand).toString());
  }

  private ExecutionResponse listDatabases(final ServerSecurityUser user) {
    final ArcadeDBServer server = httpServer.getServer();
    Metrics.counter("http.list-databases").increment();

    // Open or not (issue #11068): the next request opens one closed for idleness or not opened at startup
    final Set<String> installedDatabases = filterAuthorizedDatabases(user, server.getAvailableDatabaseNames());

    final JSONObject response = new JSONObject().put("result", new JSONArray(installedDatabases));

    return new ExecutionResponse(200, response.toString());
  }


  private void createDatabase(final String databaseName) {
    if (databaseName.isEmpty())
      throw new IllegalArgumentException("Database name empty");

    checkServerIsLeaderIfInHA();

    Metrics.counter("http.create-database").increment();

    // The cluster-wide create lives in the control plane so gRPC's CreateDatabase runs the same
    // thing rather than a second implementation that forgot the replication half (issue #7389).
    controlPlane.createDatabase(databaseName);
  }

  /**
   * Holds the leader's answer to a forwarded {@code create database} or {@code drop database} until this node has applied
   * what the leader had committed, bounded by the quorum timeout (issue #11739). The leader answers once the entry is
   * committed, but this node installs or drops the database only when it applies it, which can be after the answer: relaying it
   * at once let the client's next request to this node be refused with {@code DatabaseNotFoundException} after a creation, and
   * {@code GET /api/v1/exists} still answer {@code true} after a drop.
   * <p>
   * The wait is on the Raft log, not on the state of the database here. A database of that name can already be on this node
   * when the creation is applied (the leader dropped it and it was created again while this node lagged), and one that was
   * closed here with {@code close database} reads as gone although its files stay until the drop is applied. It asks the
   * leader for its commit index instead of reading one from the forwarded answer, so it also holds for an answer the leader
   * replayed for a retried {@code X-Request-Id} and for a leader that changed while the command ran.
   * <p>
   * The change is made on the leader either way, so a wait that could not finish still answers success. These commands are
   * root-only and rare, which is what bounds the HTTP worker threads that can sit in the wait.
   */
  private void awaitForwardedCommandApplied(final String databaseName, final boolean created) {
    final HAServerPlugin ha = httpServer.getServer().getHA();
    if (ha != null && !ha.awaitLeaderCommitApplied())
      LogManager.instance().log(this, Level.WARNING,
          "Database '%s' was %s by the leader, but this server could not confirm that it has applied the change: a request for "
              + "it here may see the previous state until this server catches up",
          databaseName, created ? "created" : "dropped");
  }

  /**
   * Restores a database from a backup URL. Format: {@code restore database <name> <url>}.
   * Streams progress as SSE when the client sends {@code Accept: text/event-stream}.
   * <p>
   * The restore itself lives in {@link ServerControlPlane#restoreDatabase}, shared with the gRPC
   * {@code RestoreDatabase} RPC (issue #7308); what is left here is the command grammar and the
   * choice of progress sink.
   */
  private ExecutionResponse restoreDatabase(final String args, final HttpServerExchange exchange) {
    final int space = endOfNameBeforeUrl(args);
    if (space <= 0)
      throw new BackupRefusedException("Usage: restore database <name> <url>");

    final String databaseName = args.substring(0, space).trim();
    final String url = args.substring(space + 1).trim();

    if (databaseName.isEmpty() || url.isEmpty())
      throw new BackupRefusedException("Usage: restore database <name> <url>");

    // The leader gate now precedes the URL guard, which the shared implementation applies (it used to
    // run here, first). Deliberate: a node that is going to refuse the command should not first
    // resolve a hostname the caller chose, and the caller has to take the command to the leader
    // either way, where the URL refusal is what they will get. Issue #7308.
    checkServerIsLeaderIfInHA();
    Metrics.counter("http.restore-database").increment();

    return streamOrRun(exchange, databaseName + " restored successfully",
        listener -> { controlPlane.restoreDatabase(databaseName, url, listener); return null; });
  }

  /**
   * Restores a previously created backup file into a database. The backup file is resolved
   * server-side from the configured auto-backup directory, so the client never supplies a
   * filesystem path. Format: {@code restore backup <database> <fileName> as <targetDatabase>}.
   * The optional payload flag {@code "overwrite": true} drops the target database first if it
   * already exists; without it the command fails when the target database exists.
   * <p>
   * Shared with the gRPC {@code RestoreBackup} RPC through {@link ServerControlPlane#restoreBackup}.
   */
  private ExecutionResponse restoreBackup(final String args, final JSONObject payload, final HttpServerExchange exchange) {
    final int asIdx = args.toLowerCase(Locale.ENGLISH).lastIndexOf(" as ");
    if (asIdx <= 0)
      throw new BackupRefusedException("Usage: restore backup <database> <fileName> as <targetDatabase>");

    final String head = args.substring(0, asIdx).trim();
    final String targetDatabase = args.substring(asIdx + 4).trim();
    if (head.indexOf(' ') <= 0 || targetDatabase.isEmpty())
      throw new BackupRefusedException("Usage: restore backup <database> <fileName> as <targetDatabase>");

    final boolean overwrite = payload.getBoolean("overwrite", false);

    checkServerIsLeaderIfInHA();

    // After the leader gate: the archives that tell the database name from the file name are the leader's (issue #15762)
    final int space = endOfBackupDatabaseName(head, "Usage: restore backup <database> <fileName> as <targetDatabase>");
    final String databaseName = head.substring(0, space).trim();
    final String fileName = head.substring(space + 1).trim();
    if (databaseName.isEmpty() || fileName.isEmpty())
      throw new BackupRefusedException("Usage: restore backup <database> <fileName> as <targetDatabase>");

    Metrics.counter("http.restore-backup").increment();

    return streamOrRun(exchange, targetDatabase + " restored successfully",
        listener -> { controlPlane.restoreBackup(databaseName, fileName, targetDatabase, overwrite, listener); return null; });
  }

  /**
   * Where the database name of {@code <database> <fileName>} ends, for {@code delete backup} and {@code restore backup}
   * (issue #15762).
   * <p>
   * The command grammar has no quoting and both parts can hold a space: {@code create database} accepts one, {@code trigger
   * backup} names its archive {@code <database>-backup-<timestamp>.zip}, and the SQL {@code BACKUP DATABASE} statement lets the
   * caller choose the name. No position of the split is right for every command, so the archives decide: the name ends at the
   * space where what follows is an archive of what precedes, as {@link ServerControlPlane#resolveBackupFile} resolves it, with
   * its checks of both names.
   * <p>
   * With one space there is nothing to decide. When no split names an archive the first space is returned, so the command is
   * refused with the message it always had. When more than one does, the command is refused: {@code delete backup} must not
   * guess which archive to remove, and {@code restore backup} which one to restore. The gRPC RPCs take the two names apart
   * and reach either.
   *
   * @return the index of the space that ends the database name
   *
   * @throws BackupRefusedException with {@code usage} when there is no space, or when the command is ambiguous
   */
  private int endOfBackupDatabaseName(final String args, final String usage) {
    final int first = args.indexOf(' ');
    if (first <= 0)
      throw new BackupRefusedException(usage);

    if (args.indexOf(' ', first + 1) == -1)
      return first;

    // A run of spaces is one place to split at: the names are trimmed
    int found = -1;
    for (int space = first; space > -1; space = args.indexOf(' ', space + 1))
      if (args.charAt(space - 1) != ' ' && isBackupOf(args, space)) {
        if (found > -1)
          throw new BackupRefusedException("Ambiguous database and backup file names: both '" + args.substring(0, found).trim()
              + "' and '" + args.substring(0, space).trim() + "' have such a backup file");
        found = space;
      }

    return found > -1 ? found : first;
  }

  /** Whether what follows the space at {@code space} is a backup archive of the database named by what precedes it. */
  private boolean isBackupOf(final String args, final int space) {
    final String databaseName = args.substring(0, space).trim();
    final String fileName = args.substring(space + 1).trim();
    if (databaseName.isEmpty() || fileName.isEmpty())
      return false;

    try {
      controlPlane.resolveBackupFile(databaseName, fileName);
      return true;
    } catch (final IllegalArgumentException e) {
      // Not a database name, not an archive name, or no such archive: not the split
      return false;
    }
  }

  /**
   * Where the database name of {@code <name> <url>} ends, for {@code restore database} and {@code import database}
   * (issue #15762).
   * <p>
   * The command grammar has no quoting, and {@code create database} accepts a name with a space, so the first space is not
   * the end of the name. A database name holds no {@code /} and no {@code \}, and a URL or a path nearly always does: the
   * name ends at the last space before the first of them, which is the space before the URL scheme or the path. What follows
   * it can hold spaces too, as a local path may when the server allows local URLs. Without any separator the name ends at
   * the last space.
   * <p>
   * When no space precedes the first separator, the name is taken up to the first space as it always was, so a name that
   * holds a separator is still refused as an invalid name by {@link ServerControlPlane}.
   *
   * @return the index of the space that ends the name, or -1 when there is none
   */
  static int endOfNameBeforeUrl(final String args) {
    int separator = -1;
    for (int i = 0; i < args.length() && separator == -1; i++) {
      final char c = args.charAt(i);
      if (c == '/' || c == '\\')
        separator = i;
    }

    final int space = separator == -1 ? args.lastIndexOf(' ') : args.lastIndexOf(' ', separator);
    return space > 0 ? space : args.indexOf(' ');
  }

  /**
   * Returns true when {@code host} resolves to (or is) an address in a range that must not be reached
   * from a client-supplied restore/import URL.
   * <p>
   * Delegates to {@link ServerControlPlane#isBlockedRestoreImportHost}, which is where the guard moved
   * when restore and import became transport-independent (issue #7308). Kept here, package-private, so
   * the SSRF unit test keeps naming the class whose command surface the guard protects.
   */
  static boolean isBlockedHost(final String host) {
    return ServerControlPlane.isBlockedRestoreImportHost(host);
  }

  /**
   * Creates and imports a database in one step. Format: {@code import database <name> <url>}.
   * Streams progress as SSE when the client sends {@code Accept: text/event-stream}.
   * <p>
   * The import itself lives in {@link ServerControlPlane#importDatabase}, shared with the gRPC
   * {@code ImportDatabase} RPC (issue #7308).
   */
  private ExecutionResponse importDatabase(final String args, final HttpServerExchange exchange) {
    final int space = endOfNameBeforeUrl(args);
    if (space <= 0)
      throw new IllegalArgumentException("Usage: import database <name> <url>");

    final String databaseName = args.substring(0, space).trim();
    final String url = args.substring(space + 1).trim();

    if (databaseName.isEmpty() || url.isEmpty())
      throw new IllegalArgumentException("Usage: import database <name> <url>");

    // The leader gate now precedes the URL guard, which the shared implementation applies (it used to
    // run here, first). Deliberate: a node that is going to refuse the command should not first
    // resolve a hostname the caller chose, and the caller has to take the command to the leader
    // either way, where the URL refusal is what they will get. Issue #7308.
    checkServerIsLeaderIfInHA();
    Metrics.counter("http.import-database").increment();

    return streamOrRun(exchange, databaseName + " imported successfully",
        listener -> controlPlane.importDatabase(databaseName, url, listener));
  }

  // ═══════════════════════════════════════════════════════════════════
  //  Progress streaming (SSE)
  // ═══════════════════════════════════════════════════════════════════

  /** One long-running control-plane operation, run against a progress sink this handler supplies. */
  @FunctionalInterface
  private interface ProgressingOperation {
    /** @return the operation's final report, merged into the completion event, or null when it has none. */
    JSONObject run(ServerControlPlane.ProgressListener listener);
  }

  /**
   * Runs a restore or import, reporting its progress the way the client asked for it (issue #7308).
   * <p>
   * Without {@code Accept: text/event-stream} the operation runs to completion and answers with the
   * usual JSON body. With it, every progress event becomes an SSE frame and the answer is the stream
   * itself.
   * <p>
   * The stream is started <b>lazily</b>, on the first event rather than up front, which is what keeps
   * a rejected request an HTTP error instead of a 200 carrying an error frame: an invalid URL, an
   * invalid database name or an existing target all fail before the operation produces its first
   * progress line, so they still propagate to {@code AbstractServerHttpHandler}'s status mapping. A
   * failure <i>during</i> the restore or import - by which point the response has already begun - can
   * only be reported inside the stream, and becomes an {@code error} frame as before.
   * <p>
   * Either way a completed operation is answered to the idempotency cache in BOTH encodings (issue #8331): the JSON
   * body, and the {@code completed} event as a one-frame stream. A retry with the same {@code X-Request-Id} is then
   * replayed in the encoding IT asked for, instead of running the restore or import a second time - which is what a
   * streamed request did, because it returned no response for the cache to keep. A failure is not cached, exactly as
   * a failed buffered request is not.
   */
  private ExecutionResponse streamOrRun(final HttpServerExchange exchange, final String completionMessage,
      final ProgressingOperation operation) {
    if (!isEventStreamRequested(exchange)) {
      // Nothing to catch: a failure propagates to AbstractServerHttpHandler, which is what maps it
      // onto a status code, and every control-plane failure is unchecked.
      final JSONObject report = operation.run(ServerControlPlane.ProgressListener.NOOP);
      return completedResponse(completedEvent(completionMessage, report));
    }

    final SSEProgressSink sink = new SSEProgressSink(exchange);
    try {
      final JSONObject report = operation.run(sink);
      final JSONObject completed = completedEvent(completionMessage, report);
      final ExecutionResponse response = completedResponse(completed);
      sink.send(completed);
      // Written already: what is returned is only what the idempotency cache keeps of it
      return response.markAlreadySent();
    } catch (final RuntimeException e) {
      // Nothing has been written yet, so the request can still be answered with a status code.
      if (!sink.started())
        throw e;
      sink.send(errorEvent(e));
      return null; // response already sent via SSE, and a failure is not replayed
    } finally {
      sink.close();
    }
  }

  /** The JSON answer of a completed restore or import, carrying its SSE terminal event for a streamed retry. */
  private static ExecutionResponse completedResponse(final JSONObject completedEvent) {
    return new ExecutionResponse(200, new JSONObject().put("result", "ok").toString())
        .setEventStreamReplay(sseFrame(completedEvent));
  }

  private static JSONObject completedEvent(final String completionMessage, final JSONObject report) {
    final JSONObject completed = new JSONObject().put("status", "completed").put("message", completionMessage);
    if (report != null)
      for (final String key : report.keySet())
        completed.put(key, report.get(key));
    return completed;
  }

  private static String sseFrame(final JSONObject data) {
    return "data: " + data + "\n\n";
  }

  /**
   * The SSE {@code error} frame for a failure that happened after the stream had already begun, which is the only
   * point at which the response can no longer be a status code.
   * <p>
   * It carries what the JSON error body carries, and CONCEALS what the JSON error body conceals. The frame used to
   * report {@link #failureMessage} - the raw internal message - whatever {@code arcadedb.server.mode} said, so this
   * surface silently opted out of the production concealment the rest of the server applies. It is root-gated, so
   * the exposure is to an already-privileged caller; but the concealment is either a policy or it is not, and a
   * surface that opts out makes it unreliable as one (issue #7472).
   * <p>
   * The bounded {@code exception} class name is emitted in EVERY mode, exactly as
   * {@code AbstractServerHttpHandler.buildErrorBody} emits it: it is what tells a client WHICH failure this was,
   * and it carries no free-form text.
   * <p>
   * WHICH failure is {@link #reportedFailure}'s to say, so the event names the one the JSON error body names for the
   * same failure (issue #15761).
   */
  JSONObject errorEvent(final RuntimeException e) {
    final JSONObject event = new JSONObject().put("status", "error");
    final Throwable reported = reportedFailure(e);
    event.put("exception", reported.getClass().getName());
    final boolean conceal = isProductionMode();
    if (conceal)
      // THE CONCEALED TEXT PROMISES A LOG ENTRY, AND THIS BRANCH IS THE ONE PLACE THAT CAN WRITE IT: streamOrRun
      // HAS ALREADY SENT THE RESPONSE, SO THE FAILURE NEVER REACHES AbstractServerHttpHandler'S MAPPING, WHICH IS
      // WHERE EVERY OTHER CONCEALED HTTP FAILURE IS LOGGED (PR #7755 REVIEW).
      // AT THIS CLASS'S OWN INTERNAL-ERROR LEVEL RATHER THAN A FLAT SEVERE, SO THE LEVEL FOLLOWS THE SAME RULE THE
      // REST OF THE HTTP SURFACE USES AND A PRODUCTION SERVER UNDER FLOOD PROTECTION IS NOT DROWNED BY IT. THE
      // gRPC SIDE SPLITS ON ErrorCategory INSTEAD BECAUSE ITS PATH CARRIES ROUTINE CALLER-CAUSED FAILURES - A
      // DUPLICATED KEY ON EVERY UPSERT RETRY - WHICH A RESTORE OR IMPORT REACHING HERE NEVER IS
      LogManager.instance().log(this, getInternalErrorLogLevel(),
          "Error on a control-plane operation, concealed from the client in production mode", e);

    event.put("message", conceal ? ArcadeDBServer.CONCEALED_ERROR_MESSAGE : failureMessage(e, reported));
    return event;
  }

  /**
   * The throwable an SSE {@code error} frame names for a failure of a streamed restore or import.
   * <p>
   * It is the one {@link #classifyError} reports for the same failure answered with a status code, whenever a mapping
   * recognises the failure. The frame used to name the CAUSE of whatever was raised, which is wrong when the raised
   * exception is the one that carries the meaning: a restore the majority committed, whose last member did not confirm
   * in time, is a {@code TransactionCommittedRemotelyException} subtype caused by a {@code TimeoutException}. The
   * buffered request was answered 409 "committed cluster-wide - do not retry" and the streamed one read as a timeout,
   * with nothing else to go by in production mode, where the message is concealed (issue #15761).
   * <p>
   * A failure no mapping recognises - the generic 500 - keeps naming its cause. The control plane wraps what the
   * restore or import machinery raised in a {@link CommandExecutionException} that says only "Error restoring
   * database", so the cause is the one that names what actually went wrong - the same failure the pre-#7308 handler
   * read straight off the {@code InvocationTargetException}. The status is the test because it is what
   * {@code classifyError} itself looks through a wrapper for.
   */
  private Throwable reportedFailure(final RuntimeException e) {
    final ErrorClassification classification = classifyError(e);
    if (classification.status() != 500 && classification.reported() != null)
      return classification.reported();
    return e.getCause() != null ? e.getCause() : e;
  }

  /**
   * The message an SSE {@code error} frame carries outside production mode: the one of the failure the frame names
   * ({@link #reportedFailure}), so the two fields describe the same failure, or the raised exception's own when that
   * one has none.
   */
  private static String failureMessage(final RuntimeException e, final Throwable reported) {
    return reported.getMessage() != null ? reported.getMessage() : e.getMessage();
  }

  /**
   * A {@link ServerControlPlane.ProgressListener} that writes each event to the exchange as an SSE
   * frame, starting the stream on the first event.
   * <p>
   * An SSE event is two writes plus a flush, and the stream it goes to is the exchange's own -
   * shared, and not safe for concurrent use. More than one thread reaches here: an import polls
   * {@code ImporterContext} for counters on a timer thread while the importer logs on the calling
   * thread, and since #6086 a parallel restore logs one line per archive entry from its worker pool.
   * Without the lock two events interleave into a single corrupt {@code data:} frame, which the
   * client cannot parse, rather than merely arriving in an unexpected order.
   */
  private final class SSEProgressSink implements ServerControlPlane.ProgressListener {
    private final HttpServerExchange exchange;
    private       OutputStream       out;

    private SSEProgressSink(final HttpServerExchange exchange) {
      this.exchange = exchange;
    }

    @Override
    public void onProgress(final String message) {
      send(new JSONObject().put("status", "progress").put("message", message));
    }

    @Override
    public void onImportCounters(final long parsed, final long vertices, final long edges) {
      send(new JSONObject().put("status", "progress").put("parsed", parsed).put("vertices", vertices).put("edges", edges));
    }

    synchronized boolean started() {
      return out != null;
    }

    synchronized void send(final JSONObject data) {
      try {
        if (out == null) {
          setEventStreamHeaders(exchange);
          exchange.setStatusCode(200);
          // Bounded (issue #7806): a client that stops reading the progress stream gets its connection closed
          // rather than parking the thread that runs the command inside a write.
          out = streamedResponseOutput(exchange, () -> "the progress stream of a server command");
        }
        out.write(sseFrame(data).getBytes(StandardCharsets.UTF_8));
        out.flush();
      } catch (final IOException ignored) {
        // Client disconnected
      }
    }

    synchronized void close() {
      if (out == null)
        return;
      try {
        out.close();
      } catch (final IOException ignored) {
        // Client disconnected
      }
    }
  }

  private void dropDatabase(final String databaseName) {
    if (databaseName.isEmpty())
      throw new IllegalArgumentException("Database name empty");

    checkServerIsLeaderIfInHA();

    Metrics.counter("http.drop-database").increment();

    // Raft-first on a replicated database, local otherwise: shared with gRPC's DropDatabase, which
    // took the local branch unconditionally until issue #7389.
    controlPlane.dropDatabase(databaseName);
  }



  /**
   * If this node is an HA replica, forwards the server command to the leader and returns its response.
   * Returns null if this node is the leader or HA is not enabled (caller should execute locally), and
   * {@link LeaderCommandForwarder#STREAMED} when the leader's progress stream was relayed to the client as it arrived.
   * <p>
   * The mechanics live in {@link LeaderCommandForwarder}, shared with the REST {@code /server/users} routes
   * that perform the same operations and used to run them wherever the request landed (issue #7380).
   */
  private ExecutionResponse forwardToLeaderIfReplica(final HttpServerExchange exchange, final JSONObject payload,
      final ServerSecurityUser user, final boolean longRunningCommand) throws IOException {
    return httpServer.getLeaderCommandForwarder()
        .forwardIfReplica(exchange, user, LeaderCommandForwarder.currentPathWithQuery(exchange), payload.toString(),
            longRunningCommand, true);
  }

  /**
   * Which commands a replica hands to the leader instead of running them itself.
   * <p>
   * The first group writes cluster state, which only the leader may do. The backup commands are here for another
   * reason (issue #12417): a backup directory is local to its node, and {@code restore backup} reads the leader's.
   * While {@code trigger backup}, {@code list backups} and {@code delete backup} ran where the request landed, a
   * follower wrote an archive of its own copy of the database into its own directory, answered OK, and no restore
   * could reach the file; its listing named archives the restore refused as not found. Forwarded, the four commands
   * act on one directory, and the archive is taken from the leader's copy, like the scheduled one is by default
   * ({@code runOnServer: $leader}).
   *
   * @param command_lc the command, already lower-cased and trimmed the way {@link #execute} does it
   */
  static boolean isForwardedToLeader(final String command_lc) {
    return isCommand(command_lc, CREATE_DATABASE) || isCommand(command_lc, DROP_DATABASE) ||
        isCreateUser(command_lc) || isCommand(command_lc, DROP_USER) ||
        isCommand(command_lc, RESTORE_BACKUP) || isCommand(command_lc, RESTORE_DATABASE) ||
        isCommand(command_lc, IMPORT_DATABASE) ||
        isCommand(command_lc, TRIGGER_BACKUP) || isCommand(command_lc, LIST_BACKUPS) ||
        isCommand(command_lc, DELETE_BACKUP);
  }

  /**
   * Which of the forwarded commands gets the long response deadline rather than the ordinary one (issue #7507).
   * <p>
   * Every forward is bounded, because it is an Undertow worker thread that waits for the leader's answer. These
   * legitimately run for minutes though, so bounding them with {@code HA_PROXY_READ_TIMEOUT} would abort
   * exactly the operations that most need to reach the leader; they get
   * {@code HA_PROXY_LONG_COMMAND_TIMEOUT} instead. {@code trigger backup} is one of them since issue #12417: the
   * leader answers when the archive is written, however large the database. The set is a subset of the commands
   * that forward at all - see {@link #isForwardedToLeader} - so a command added to one list and not the other
   * simply keeps the ordinary deadline.
   *
   * @param command_lc the command, already lower-cased and trimmed the way {@link #execute} does it
   */
  static boolean isLongRunningForwardedCommand(final String command_lc) {
    return isCommand(command_lc, RESTORE_BACKUP) || isCommand(command_lc, RESTORE_DATABASE) ||
        isCommand(command_lc, IMPORT_DATABASE) || isCommand(command_lc, TRIGGER_BACKUP);
  }

  private void checkServerIsLeaderIfInHA() {
    final HAServerPlugin ha = httpServer.getServer().getHA();
    if (ha != null && !ha.isLeader())
      throw new ServerIsNotTheLeaderException("Creation of database can be executed only on the leader server", ha.getLeaderName(),
          true);
  }
}
