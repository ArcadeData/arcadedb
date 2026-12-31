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
package com.arcadedb.server.http.handler.openapi;

import com.arcadedb.database.Database;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.http.HttpSessionManager;
import com.arcadedb.server.http.handler.AbstractServerHttpHandler;
import com.arcadedb.server.http.handler.DatabaseAbstractHandler;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.headers.Header;
import io.swagger.v3.oas.models.media.Content;
import io.swagger.v3.oas.models.media.Discriminator;
import io.swagger.v3.oas.models.media.MediaType;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.parameters.Parameter;
import io.swagger.v3.oas.models.parameters.RequestBody;
import io.swagger.v3.oas.models.responses.ApiResponse;
import io.swagger.v3.oas.models.responses.ApiResponses;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Documents the endpoints every deployment exposes: server information and administration, the
 * probes, database enumeration, the query and command data plane, and the explicit transaction
 * lifecycle.
 */
public class CoreApiSpec implements OpenApiContributor {
  /** Media type of the streaming query encoding (issue #7306). */
  private static final String NDJSON = "application/x-ndjson";
  private static final String SESSION_HEADER = HttpSessionManager.ARCADEDB_SESSION_ID;

  // Issue #7714. The header is sent by DatabaseAbstractHandler itself, so EVERY operation whose
  // rejectsUnresolvableSession() is false carries it - not just the two /api/v1/ts read routes where the issue
  // was raised. GET /query degrades, and so do /begin, /commit and /rollback, whose degrade is what makes an
  // idempotent retry of a commit work. Documented on all of them, because a client generated from this contract
  // would otherwise not know to look for the one signal that says an answer came from OUTSIDE the transaction it
  // named (code review on PR #7730). The operations that REFUSE a stale id instead - POST /query, whose
  // rejectsUnresolvableSession() override keeps it refusing though requiresTransaction() is false (#8775), and
  // /command, whose requiresTransaction() is true - never send it, and do not name it here.
  // The paragraph itself lives in SpecBuilders, next to the other four, because issue #7681 needs it on ten
  // Grafana and Prometheus operations too.
  private static final String SESSION_EXPIRED_HEADER = SpecBuilders.SESSION_EXPIRED_HEADER;
  private static final String COMMIT_INDEX_HEADER = "X-ArcadeDB-Commit-Index";
  /** The 409 a query or command answers when it was stopped by 'terminate query' (issue #9680). */
  private static final String QUERY_TERMINATED_409_DESCRIPTION = """
      Query terminated: the statement was stopped by 'terminate query', 'terminate queries' or 'terminate transaction' \
      (POST /api/v1/server) and what it wrote was rolled back. Not retryable: somebody stopped this work on purpose""";
  private static final String STREAMED_RETRY_AFTER = AbstractServerHttpHandler.STREAMED_RETRY_AFTER_MEMBER;

  // Issue #8062. Set by DatabaseAbstractHandler on any session-bound request whose transaction published a
  // commit while it ran - a statement with an explicit BATCH boundary. Declared on the three data-plane
  // operations that can run one; /commit is excluded at the handler
  // (DatabaseAbstractHandler.reportsSessionPartialCommit()), so it is not named there either.
  private static final String SESSION_PARTIAL_COMMIT_HEADER = DatabaseAbstractHandler.SESSION_PARTIAL_COMMIT;
  /**
   * The statuses of the query and command operations that are decided BEFORE the read-your-writes bookmark
   * exists, so they can never carry it. See {@link #addCommitIndexBookmarkHeader}.
   */
  private static final Set<String> BOOKMARKLESS_STATUSES = Set.of("401", "404");

  // Placed BEFORE NDJSON_READ_ONLY_DESCRIPTION in the command description, never after it: CoreApiSpecTest
  // requires the text from "only a statement provably read-only may stream" onward to be identical across GET
  // query, POST query and POST command (#7569, #7571), and a suffix added here would diverge them.
  // INSERT INTO a TIMESERIES type is the one statement this endpoint runs that SESSION_REQUEST_DESCRIPTION
  // does not govern, so it is said here rather than on the header - a reader who never sends a session id still has
  // to know the samples are already durable. The engine-side statement of the same contract lives on
  // TimeSeriesShard.appendSamples (#7410, decided as final by #7657); /api/v1/ts/{database}/write says it too.
  private static final String TIMESERIES_INSERT_DESCRIPTION =
      "INSERT INTO a TIMESERIES type is NOT atomic with the transaction that contains it: the samples are "
          + "committed as they are appended and a rollback does not take them back. Every other INSERT target "
          + "behaves normally.";

  private static final String SESSION_REQUEST_DESCRIPTION = """
      Session id returned by 'beginTransaction'. Present it on every call that must run inside that \
      transaction, and on the commit or rollback that ends it. Omit it to run outside a transaction.""";

  // What the session header means on a bulk load (issue #7682). Not the query/command wording: the load runs under the
  // session but does not join its transaction, because GraphBatch commits as it goes.
  private static final String BATCH_SESSION_REQUEST_DESCRIPTION = """
      Session id returned by 'beginTransaction'. It makes the load run under that session's lock and \
      principal and refreshes its idle timer, and it turns a session id this server no longer knows - or one \
      owned by another user - into a 404 rather than a silent load outside the transaction you believe you \
      are in.

      It does NOT put the loaded records in that transaction. The load commits every 'commitEvery' records \
      whatever you have open, so the records are readable by everyone before you commit anything and rolling \
      the transaction back does not remove them; a failed load does not roll it back either. Records the \
      transaction wrote but has not committed are not visible to the load.

      The load holds the session's lock until it ends. Other calls of the same session, including its commit \
      and rollback, wait for it and fail with 503 if it outlasts the session's lock wait, so do not overlap \
      them with a load.""";

  private static final String BEGIN_SESSION_REQUEST_DESCRIPTION = """
      Normally omitted: 'beginTransaction' opens a new transaction and returns its own session id. \
      Supplying a session id here that still resolves to an open transaction does not start a nested \
      transaction; it makes the call fail with 409 instead.""";

  // Used only by commit and rollback: on those two, unlike query/command, omitting the header is
  // NOT a safe "run outside a transaction". requiresTransaction() is false and isTransactionActive()
  // is false on the fresh context, so the handler still answers 204 while committing or rolling back
  // nothing. A generated client that loses the session id would otherwise report success while the
  // caller's writes are gone.
  private static final String TRANSACTION_END_SESSION_REQUEST_DESCRIPTION = """
      Session id returned by 'beginTransaction', identifying the transaction to end. Omitting it, or \
      presenting an id that no longer resolves to an open transaction, is an idempotent no-op: the \
      call still answers 204, but commits or rolls back nothing.""";
  // Issue #10164: a commit naming a session the server does not hold answered 204 too, the same answer as a real commit,
  // so a client whose transaction had been rolled back - by 'terminate transaction', the idle timeout, a /rollback - was
  // told its work stood. Rollback keeps the no-op above: the outcome its caller asked for holds either way.
  private static final String COMMIT_SESSION_REQUEST_DESCRIPTION = """
      Session id returned by 'beginTransaction', identifying the transaction to commit. Omitting it commits \
      nothing and answers 204. An id that no longer resolves to an open transaction of the caller - never \
      issued, rolled back, ended by 'terminate transaction', expired, or another user's - answers 404: nothing \
      was committed. The exception is a retry of a commit that did end this session, sent to the same server \
      within the session timeout ('arcadedb.server.httpSessionExpireTimeout'): it answers 204 again, so a client whose \
      first answer was lost is not told its work is gone. A retry sent while the first commit is still running \
      waits for it, up to 5 seconds: it answers 204 when that commit succeeded, 404 when it failed, and a lock \
      timeout error when the commit outlasts the wait. The server remembers this in memory only: a retry sent to another server \
      of a cluster, after a restart or past the timeout answers 404 although the first commit may have landed.""";
  private static final String COMMIT_404_DESCRIPTION = """
      Database not found, or the session id header names a transaction that no longer resolves \
      ("Remote transaction session not found or expired"): it was rolled back, terminated, expired or never \
      existed, and nothing was committed. The same answer for a session id of a transaction begun on another \
      database: nothing was committed, and that transaction is left as it was""";
  // Issues #12440, #12441: the commit is where a conflict with a concurrent commit surfaces, and the route did not list it
  private static final String COMMIT_503_DESCRIPTION = """
      The commit lost a race with a concurrent commit that changed the same records (ConcurrentModificationException \
      in 'exception'), or another retryable refusal. Nothing was committed and the session is closed: begin a new \
      transaction, read the records again and re-apply the change. The Retry-After header says how long to wait, \
      0 for a conflict, which clears as soon as the competing commit has landed""";
  private static final String RETRY_AFTER_DESCRIPTION = """
      Seconds to wait before retrying: 0 for a refusal that clears by itself (a conflict with a concurrent commit), \
      1 or more for a server too busy to start the request. It is a floor, not a schedule: a client that retries in a \
      loop still backs off, with jitter, when the same refusal comes back""";

  // The 504 of a write whose outcome could not be learned (issue #11887), on the two operations that commit a write.
  private static final String OUTCOME_UNKNOWN_504_DESCRIPTION = """
      Transaction outcome unknown (exception com.arcadedb.exception.TransactionOutcomeUnknownException, or its HA subtype \
      com.arcadedb.server.ha.raft.ReplicationDispatchedTimeoutException): in an HA cluster the write was handed to the \
      replication, or forwarded by a follower to a leader that did not answer, and it may or may not have been applied. \
      Check whether it landed before sending it again""";

  // Shared by the POST query and command operations, which both reach the stale-session branch of
  // DatabaseAbstractHandler.setTransactionInThreadLocal. Held in one place so the two cannot desync:
  // the quoted text is the message AbstractServerHttpHandler actually sends, so a client matching on
  // it needs both operations to describe it identically. GET query does NOT use this - its handler
  // overrides requiresTransaction() to false, so a stale id there degrades and answers 200.
  private static final String STALE_SESSION_404_DESCRIPTION =
      "Database not found, or the session id header names a transaction that no longer resolves "
          + "(\"Remote transaction session not found or expired\")";

  // The values of the 'params' of a query and of a command, which carry the same typed markers (issue #12187). Held in one place
  // so the two request objects cannot list different ones.
  private static final String TYPED_MARKERS_DESCRIPTION = """
      Values may be JSON primitives, arrays, or typed-marker objects: \
      {"$bytes": "<base64>"} for byte[] (standard or URL-safe base64), \
      {"$int8": [v0, v1, ...]} for byte[] from integers in [-128, 127] (used to send \
      INT8-encoded vectors to LSM_VECTOR indexes without a float32 round-trip), \
      {"$date": "2024-01-15"} for a DATE, \
      {"$rid": "#12:0"} for a link to a record rather than its text, \
      {"$decimal": "0.10"} for a DECIMAL with its scale kept rather than a double, \
      {"$datetime": 1700000000123} for a DATETIME from epoch milliseconds, \
      {"$double": "NaN"}, {"$double": "PosInfinity"}, {"$double": "NegInfinity"} and the same under "$float" for the \
      non-finite DOUBLE and FLOAT values JSON has no number for, \
      {"$localDateTime": "2024-02-29T13:14:15"}, {"$instant": "2023-11-14T22:13:20.123Z"} and \
      {"$zonedDateTime": "2024-01-01T10:00:00+01:00[Europe/Rome]"} for the date-time types, as ISO-8601 text. \
      A marker that does not decode, or a '$decimal' beyond the limits of a JSON number (1000 characters, an \
      exponent up to 1000), is refused with 400 before the statement runs.""";

  // Shared by all three operations that advertise 'application/x-ndjson' under their 200. PostQueryHandler
  // extends PostCommandHandler and overrides only executeCommand(), and GetQueryHandler - a sibling under
  // AbstractQueryHandler, not a subclass - calls the same relocated requireStreamableStatement() before its own
  // query runs, so the three reach one gate. Held in one place so they cannot describe it differently
  // (issue #7569 documented it for the two POST operations, issue #7571 brought GET under the same gate and the
  // same words).
  //
  // BACKUP DATABASE is named explicitly because it is the one statement a reader would otherwise expect to
  // stream: it is idempotent, it mutates no record, and it reads as a query everywhere else in the SQL
  // reference - it is refused here because its declared operation types report the archive it writes to the
  // server filesystem.
  private static final String NDJSON_READ_ONLY_DESCRIPTION = """
      When 'Accept' requests the ndjson encoding, only a statement provably read-only may stream: one that \
      writes - INSERT, UPDATE, DELETE, DDL, BACKUP DATABASE, or one this analysis cannot classify - is refused \
      with 400 before it runs, because a streamed response puts its status code on the wire ahead of the rows \
      and so cannot report a statement that fails half-way through. Request the buffered 'application/json' \
      encoding for it instead.

      EXPLAIN is refused on the stream for a different reason and with its own 400 ("EXPLAIN produces a plan, \
      not a row stream"): it is read-only and passes the gate above, but its answer is a plan rather than rows, \
      and a stream of rows plus a stats trailer has nowhere to carry one. Request it buffered, where the plan \
      arrives in the 'explain' and 'explainPlan' properties of the envelope and 'result' is empty. All three \
      operations answer EXPLAIN this way; until issue #7575 the GET operation reached neither rule and answered \
      the plan as a result row instead.""";

  @Override
  public void contribute(final OpenAPI openAPI) {
    openAPI.getPaths().addPathItem("/api/v1/server", createServerPath());
    openAPI.getPaths().addPathItem("/api/v1/server/backups/{database}/{archive}", createBackupArchivePath());
    openAPI.getPaths().addPathItem("/api/v1/ready", createReadyPath());
    openAPI.getPaths().addPathItem("/api/v1/health", createHealthPath());
    openAPI.getPaths().addPathItem("/api/v1/databases", createDatabasesPath());
    openAPI.getPaths().addPathItem("/api/v1/exists/{database}", createExistsPath());
    openAPI.getPaths().addPathItem("/api/v1/query/{database}/{language}/{command}", createGetQueryPath());
    openAPI.getPaths().addPathItem("/api/v1/query/{database}", createPostQueryPath());
    openAPI.getPaths().addPathItem("/api/v1/command/{database}", createCommandPath());
    openAPI.getPaths().addPathItem("/api/v1/begin/{database}", createBeginPath());
    openAPI.getPaths().addPathItem("/api/v1/commit/{database}", createCommitPath());
    openAPI.getPaths().addPathItem("/api/v1/rollback/{database}", createRollbackPath());
    openAPI.getPaths().addPathItem("/api/v1/batch/{database}", createBatchPath());
    openAPI.getPaths().addPathItem("/api/v1/progress/{database}", createProgressPath());

    openAPI.getComponents().addSchemas("QueryRequest", createQueryRequestSchema());
    openAPI.getComponents().addSchemas("QueryResponse", createQueryResponseSchema());
    openAPI.getComponents().addSchemas("NdJsonQueryEvent", createNdJsonQueryEventSchema());
    openAPI.getComponents().addSchemas("Facets", createFacetsSchema());
    openAPI.getComponents().addSchemas("FacetsMeta", createFacetsMetaSchema());
    openAPI.getComponents().addSchemas("FacetResult", createFacetResultSchema());
    openAPI.getComponents().addSchemas("FacetBucket", createFacetBucketSchema());
    openAPI.getComponents().addSchemas("FacetValueSuggestion", createFacetValueSuggestionSchema());
    openAPI.getComponents().addSchemas("CommandRequest", createCommandRequestSchema());
    openAPI.getComponents().addSchemas("ServerCommandResponse", createServerCommandResponseSchema());
    openAPI.getComponents().addSchemas("RunningQuery", createRunningQuerySchema());
    openAPI.getComponents().addSchemas("BeginRequest", createBeginRequestSchema());
    openAPI.getComponents().addSchemas("TransactionSession", createTransactionSessionSchema());
    openAPI.getComponents().addSchemas("TerminationStatus", createTerminationStatusSchema());
    openAPI.getComponents().addSchemas("ErrorResponse", createErrorResponseSchema());
    openAPI.getComponents().addSchemas("ServerInfo", createServerInfoSchema());
    openAPI.getComponents().addSchemas("DatabaseList", createDatabaseListSchema());
    openAPI.getComponents().addSchemas("DatabaseExists", createDatabaseExistsSchema());
    openAPI.getComponents().addSchemas("BatchResponse", createBatchResponseSchema());
    openAPI.getComponents().addSchemas("BatchError", createBatchErrorSchema());
    openAPI.getComponents().addSchemas("ProgressResponse", createProgressResponseSchema());
    openAPI.getComponents().addSchemas("NdJsonBatchEvent", createNdJsonBatchEventSchema());
    openAPI.getComponents().addSchemas("BatchLine", createBatchLineSchema());
    openAPI.getComponents().addSchemas("BatchVertexLine", createBatchVertexLineSchema());
    openAPI.getComponents().addSchemas("BatchEdgeLine", createBatchEdgeLineSchema());
  }

  /** GET and DELETE of BackupArchiveHandler (issue #15629). */
  private PathItem createBackupArchivePath() {
    final String where = """
        Root only. The node that is asked serves its own archives and never forwards the request to the leader: an \
        archive is on the node that wrote it, which the answer of the 'trigger backup' command names in 'server'. \
        The archive is addressed by the database name and the file name that 'trigger backup' and 'list backups' \
        report. A name that is not a plain '.zip' file name, an archive that does not exist, and an archive that is a \
        symbolic link are all answered 404 the same way. """;
    final Parameter database = SpecBuilders.pathParam("database", "Database name");
    final Parameter archive = SpecBuilders.pathParam("archive", "File name of the archive, as 'trigger backup' and 'list backups' report it");

    final Operation getOp = SpecBuilders.operation("downloadBackupArchive", "Server", "Download a backup archive", where + """
        The body is the zip file, streamed without being held in memory. Its length is announced before the first \
        byte, so a transfer that stops early is a broken connection, never a short answer that looks complete. One \
        byte range is supported for a client that resumes a download ('Range', optionally with 'If-Range'); several \
        ranges, a malformed 'Range' and an 'If-Range' that is not the 'ETag' of this archive answer 200 with the whole \
        archive. A range that selects no byte of the archive answers 416. 'ETag' is the SHA-256 of the archive in double \
        quotes, present only when the backup recorded one (an archive written by an older server has none). Clients \
        should verify the SHA-256 of what they downloaded against it.""");
    getOp.addParametersItem(database);
    getOp.addParametersItem(archive);
    getOp.addParametersItem(SpecBuilders.headerParam("Range", """
        One byte range of the archive: 'bytes=first-last', 'bytes=first-' or 'bytes=-suffixLength'""", false));
    getOp.addParametersItem(SpecBuilders.headerParam("If-Range", """
        The 'ETag' of the archive the first part of the download came from. The range is honored only if it is the \
        'ETag' of this archive, otherwise the whole archive is answered""", false));

    final ApiResponses getResponses = new ApiResponses();
    getResponses.addApiResponse("200", zipResponse("The whole archive", false));
    getResponses.addApiResponse("206", zipResponse("The requested byte range of the archive", true));
    getResponses.addApiResponse("401", SpecBuilders.errorResponse("Unauthorized"));
    getResponses.addApiResponse("403", SpecBuilders.errorResponse("Forbidden: not the root user"));
    getResponses.addApiResponse("404", SpecBuilders.errorResponse("Backup archive not found on this node"));
    final ApiResponse unsatisfiable = SpecBuilders.errorResponse("The range selects no byte of the archive");
    unsatisfiable.addHeaderObject("Content-Range", SpecBuilders.stringHeader("'bytes */<size of the archive>'"));
    getResponses.addApiResponse("416", unsatisfiable);
    getResponses.addApiResponse("500", SpecBuilders.errorResponse("""
        The archive cannot be read before the transfer starts. The message is 'Cannot read the backup archive'; \
        the cause is in the log of the server"""));
    getOp.setResponses(getResponses);

    final Operation deleteOp = SpecBuilders.operation("deleteBackupArchive", "Server", "Delete a backup archive", where + """
        Removes the archive and its SHA-256 file. The archive decides the answer: if only the SHA-256 file cannot be \
        removed, the answer is still 200 and the log of the server says so.""");
    deleteOp.addParametersItem(database);
    deleteOp.addParametersItem(archive);
    final ApiResponses deleteResponses = new ApiResponses();
    deleteResponses.addApiResponse("200", SpecBuilders.jsonResponse("Deleted: {\"result\":\"ok\"}", "ServerCommandResponse"));
    deleteResponses.addApiResponse("401", SpecBuilders.errorResponse("Unauthorized"));
    deleteResponses.addApiResponse("403", SpecBuilders.errorResponse("Forbidden: not the root user"));
    deleteResponses.addApiResponse("404", SpecBuilders.errorResponse("Backup archive not found on this node"));
    deleteResponses.addApiResponse("500", SpecBuilders.errorResponse("""
        The archive cannot be deleted. The message is 'Cannot delete the backup archive'; the cause is in the \
        log of the server"""));
    deleteOp.setResponses(deleteResponses);

    final PathItem pathItem = new PathItem();
    pathItem.setGet(getOp);
    pathItem.setDelete(deleteOp);
    return pathItem;
  }

  private static ApiResponse zipResponse(final String description, final boolean partial) {
    final ApiResponse response = new ApiResponse();
    response.setDescription(description);
    response.setContent(new Content().addMediaType("application/zip", new MediaType().schema(new Schema<>().type("string").format("binary"))));
    response.addHeaderObject("ETag", SpecBuilders.stringHeader("""
        The SHA-256 of the archive in double quotes. Present only when the backup recorded one"""));
    response.addHeaderObject("Accept-Ranges", SpecBuilders.stringHeader("Always 'bytes'"));
    response.addHeaderObject("Content-Disposition", SpecBuilders.stringHeader("'attachment' with the file name of the archive"));
    if (partial)
      response.addHeaderObject("Content-Range", SpecBuilders.stringHeader("'bytes <first>-<last>/<size of the archive>'"));
    return response;
  }

  private PathItem createServerPath() {
    final PathItem pathItem = new PathItem();

    // GET /api/v1/server
    final Operation getOp = new Operation();
    getOp.setSummary("Get server information");
    getOp.setDescription("""
        Retrieves this server's identity and, depending on 'mode', its metrics and settings or its cluster \
        state. The identity members - user, version, serverName, languages - are on every answer.""");
    getOp.setOperationId("getServerInfo");
    getOp.addTagsItem("Server");
    // Documented because it decides which members the response carries, and a client generated without it had
    // no way to ask for anything but the default (issue #7578 sweep).
    final Parameter mode = SpecBuilders.queryParam("mode", """
        Which optional sections to include. 'default' adds 'metrics' and 'settings', 'cluster' adds 'ha', \
        'basic' adds nothing and is the cheapest form. An unrecognised value behaves like 'basic'.""", false);
    mode.getSchema().setEnum(List.of("default", "basic", "cluster"));
    mode.getSchema().setDefault("default");
    getOp.addParametersItem(mode);
    getOp.setResponses(createServerGetResponses());
    pathItem.setGet(getOp);

    // POST /api/v1/server
    final Operation postOp = new Operation();
    postOp.setSummary("Execute server command");
    postOp.setDescription("""
        Executes administrative commands on the server (root user only, except 'list databases' and the \
        commands on running work below). \
        Available commands: create database, drop database, open database, close database, \
        restore database <name> <url>, import database <name> <url>, \
        create user, drop user, shutdown, set server setting, get server events, align database, \
        connect cluster <address>, disconnect cluster. \
        Both restore and import support SSE progress streaming via Accept: text/event-stream header. \
        connect cluster <address> adds the server at <address> to this server's cluster - the operator \
        alias of POST /api/v1/cluster/peer - where <address> is one entry of arcadedb.ha.serverList \
        ([name@]host[:raftPort[:httpPort]] or the host:{raft:..,http:..} object form). It answers 400 \
        for a blank or malformed address, 500 when this server is not running an HA implementation \
        that supports runtime membership, and 503 when the server joined but one of the three security \
        documents could not be seeded to it - the same answer POST /api/v1/cluster/peer gives that \
        condition, with the failing documents in 'failedSeeds'. The join itself stands in that case; \
        re-running the command is idempotent on the membership change and reissues the seed. Note the \
        direction: it never makes THIS server join another cluster, and an address that resolves to this \
        server is answered 400 rather than accepted as a no-op. To make a running server join a cluster \
        it is not configured for, issue this same command on a server that is already a member of that \
        cluster, or declare arcadedb.ha.serverList and restart. \
        Running work (any authenticated user; root sees and stops every statement, another user only their own, \
        and someone else's is answered 'not found'): 'list queries [database <name>] [tag <label>]' lists the \
        statements this server is running, with the label a client gave them in the X-ArcadeDB-Query-Tag request \
        header; 'terminate query <id>' and 'terminate queries tag <label>' stop them and wait for them to end, up to \
        the payload's 'wait' in milliseconds (default 5000, at most 10000), answering each with a status: \
        'terminated' (it stopped and what it wrote was rolled back), 'completed' (it ended on its own before it \
        noticed: what it did stands), 'terminating' (not stopped yet) or 'not found'; 'list transactions' lists the \
        open transaction sessions and 'terminate transaction <session id>' rolls one back and ends it. A command \
        terminated inside a session ends the session too, rolling it back, while a terminated read leaves the session to \
        its client: the answer for a statement that ran in a session carries its 'sessionId' and 'sessionOpen' (for a \
        'terminating' statement only the state at the time of the answer: a command ends its session as it stops). A \
        terminated request is answered 409 'Query terminated'. \
        These commands are never forwarded to the leader: each server lists and stops its own work""");
    postOp.setOperationId("executeServerCommand");
    postOp.addTagsItem("Server");
    postOp.setRequestBody(SpecBuilders.jsonBody("Command request with command and optional parameters", "CommandRequest", true));
    postOp.setResponses(createCommandResponses());
    // Not QueryResponse: every server command answers {"result": ...}, whose shape depends on the command (issue #10164)
    postOp.getResponses().addApiResponse("200", SpecBuilders.jsonResponse("Command executed successfully", "ServerCommandResponse"));
    // Besides the 'Query terminated' the shared set declares, 'create database' and 'import database' answer 409 for a
    // name that is already taken (issue #10074). 'restore database' and 'restore backup' keep their 400 for a taken
    // target (issue #7395).
    postOp.getResponses().addApiResponse("409", SpecBuilders.errorResponse(
        QUERY_TERMINATED_409_DESCRIPTION + ". Also 'create database' and 'import database' on a database name that is "
            + "already taken (detail names the database)"));
    // Only this operation forwards to the HA leader, so the 504 is added here rather than in the shared
    // createCommandResponses() that POST /api/v1/command/{database} also uses (issue #7507).
    postOp.getResponses().addApiResponse("504", SpecBuilders.errorResponse(SpecBuilders.LEADER_FORWARD_TIMEOUT_DESCRIPTION));
    // 'connect cluster' answers 503 when the join succeeded but a security document could not be seeded to
    // the new peer (issue #7532). Documented here rather than in the shared createCommandResponses(), for the
    // same reason as the 504 above: only this operation can produce it.
    postOp.getResponses().addApiResponse("503", SpecBuilders.errorResponse(
        "'connect cluster' joined the server, but one or more of the cluster's security documents could not be "
            + "seeded to it. The new peer is a committed cluster member enforcing its own copy of them. The "
            + "'failedSeeds' array names the documents; re-run the command to reissue the seed."));
    pathItem.setPost(postOp);

    return pathItem;
  }

  private PathItem createReadyPath() {
    final PathItem pathItem = new PathItem();

    final Operation getOp = new Operation();
    getOp.setSummary("Check server readiness");
    getOp.setDescription("Health check endpoint to verify if the server is ready to accept requests");
    getOp.setOperationId("checkReady");
    getOp.addTagsItem("Health");
    getOp.setResponses(createReadyResponses());
    SpecBuilders.publicOperation(getOp);
    pathItem.setGet(getOp);

    // Same handler as GET (issue #8133): container healthchecks such as `wget --spider` issue HEAD,
    // so it must answer the same status without a body rather than 405.
    final Operation headOp = new Operation();
    headOp.setSummary("Check server readiness (no body)");
    headOp.setDescription(
        "Identical to GET /ready but without a response body, for probes (e.g. 'wget --spider') that use HEAD.");
    headOp.setOperationId("checkReadyHead");
    headOp.addTagsItem("Health");
    headOp.setResponses(createReadyResponses());
    SpecBuilders.publicOperation(headOp);
    pathItem.setHead(headOp);

    return pathItem;
  }

  private PathItem createHealthPath() {
    final PathItem pathItem = new PathItem();

    final Operation getOp = new Operation();
    getOp.setSummary("Check server liveness");
    getOp.setDescription(
        "Liveness probe: returns 204 when the server process and HTTP layer are up. Performs no database I/O and requires no authentication.");
    getOp.setOperationId("checkHealth");
    getOp.addTagsItem("Health");
    getOp.setResponses(createHealthResponses());
    SpecBuilders.publicOperation(getOp);
    pathItem.setGet(getOp);

    // Same handler as GET (issue #8133): container healthchecks such as `wget --spider` issue HEAD,
    // so it must answer the same status without a body rather than 405.
    final Operation headOp = new Operation();
    headOp.setSummary("Check server liveness (no body)");
    headOp.setDescription(
        "Identical to GET /health but without a response body, for probes (e.g. 'wget --spider') that use HEAD.");
    headOp.setOperationId("checkHealthHead");
    headOp.addTagsItem("Health");
    headOp.setResponses(createHealthResponses());
    SpecBuilders.publicOperation(headOp);
    pathItem.setHead(headOp);

    return pathItem;
  }

  private ApiResponses createHealthResponses() {
    final ApiResponses responses = new ApiResponses();

    final ApiResponse liveResponse = new ApiResponse();
    liveResponse.setDescription("Server process and HTTP layer are up");
    responses.addApiResponse("204", liveResponse);

    // ServerControlPlane.isLive() also fails liveness for a crash-loop the HA layer has just escalated and
    // given up on (issue #7622), so an orchestrator restarts the process instead of an operator having to
    // notice a SEVERE alert and do it by hand - once per escalation, never in a loop (issue #7736).
    final ApiResponse notLiveResponse = new ApiResponse();
    notLiveResponse.setDescription(
        "The server is in a crash loop the HA layer has given up recovering from automatically in this process; one "
            + "process restart is requested. A restarted process that still crash-loops answers 204 again and stays "
            + "out of the Service for the operator");
    responses.addApiResponse("503", notLiveResponse);

    return responses;
  }

  private PathItem createDatabasesPath() {
    final PathItem pathItem = new PathItem();

    final Operation getOp = new Operation();
    getOp.setSummary("List databases");
    getOp.setDescription("Retrieves a list of all available databases");
    getOp.setOperationId("listDatabases");
    getOp.addTagsItem("Database");
    getOp.setResponses(createDatabasesResponses());
    pathItem.setGet(getOp);

    return pathItem;
  }

  private PathItem createExistsPath() {
    final PathItem pathItem = new PathItem();

    final Operation getOp = new Operation();
    getOp.setSummary("Check database existence");
    getOp.setDescription("Checks if a database exists");
    getOp.setOperationId("checkDatabaseExists");
    getOp.addTagsItem("Database");
    getOp.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    getOp.setResponses(createExistsResponses());
    pathItem.setGet(getOp);

    return pathItem;
  }

  private PathItem createGetQueryPath() {
    final PathItem pathItem = new PathItem();

    final Operation getOp = new Operation();
    getOp.setSummary("Execute query via GET");
    getOp.setDescription("Executes a query using GET method with parameters in URL. " + NDJSON_READ_ONLY_DESCRIPTION);
    getOp.setOperationId("executeQueryGet");
    getOp.addTagsItem("Query");
    getOp.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    getOp.addParametersItem(SpecBuilders.pathParam("language", "Query language (sql, cypher, gremlin, graphql, mongo)",
        List.of("sql", "cypher", "gremlin", "graphql", "mongo")));
    getOp.addParametersItem(SpecBuilders.pathParam("command", "Query or command to execute"));
    getOp.addParametersItem(SpecBuilders.headerParam(SESSION_HEADER, SESSION_REQUEST_DESCRIPTION, false));
    getOp.addParametersItem(SpecBuilders.queryTagHeaderParam());
    getOp.addParametersItem(ndJsonAcceptParam());
    getOp.setResponses(createGetQueryResponses());
    addNdJsonAlternative(getOp.getResponses());
    addCommitIndexBookmarkHeader(getOp.getResponses());
    addSessionPartialCommitHeader(getOp.getResponses());
    pathItem.setGet(getOp);

    return pathItem;
  }

  private PathItem createPostQueryPath() {
    final PathItem pathItem = new PathItem();

    final Operation postOp = new Operation();
    postOp.setSummary("Execute query via POST");
    postOp.setDescription("Executes a query using POST method with query in request body. " + NDJSON_READ_ONLY_DESCRIPTION);
    postOp.setOperationId("executeQueryPost");
    postOp.addTagsItem("Query");
    postOp.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    postOp.addParametersItem(SpecBuilders.headerParam(SESSION_HEADER, SESSION_REQUEST_DESCRIPTION, false));
    postOp.addParametersItem(SpecBuilders.queryTagHeaderParam());
    postOp.addParametersItem(ndJsonAcceptParam());
    postOp.setRequestBody(SpecBuilders.jsonBody("Query request with command and optional parameters", "QueryRequest", true));
    postOp.setResponses(createQueryResponses());
    addNdJsonAlternative(postOp.getResponses());
    addCommitIndexBookmarkHeader(postOp.getResponses());
    addSessionPartialCommitHeader(postOp.getResponses());
    pathItem.setPost(postOp);

    return pathItem;
  }

  private PathItem createCommandPath() {
    final PathItem pathItem = new PathItem();

    final Operation postOp = new Operation();
    postOp.setSummary("Execute command");
    postOp.setDescription("Executes a database command. " + TIMESERIES_INSERT_DESCRIPTION + " "
        + NDJSON_READ_ONLY_DESCRIPTION);
    postOp.setOperationId("executeCommand");
    postOp.addTagsItem("Command");
    postOp.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    postOp.addParametersItem(SpecBuilders.headerParam(SESSION_HEADER, SESSION_REQUEST_DESCRIPTION, false));
    postOp.addParametersItem(SpecBuilders.queryTagHeaderParam());
    postOp.addParametersItem(ndJsonAcceptParam());
    postOp.setRequestBody(SpecBuilders.jsonBody("Command request with command and optional parameters", "CommandRequest", true));
    postOp.setResponses(createCommandResponses());
    postOp.getResponses().addApiResponse("504", SpecBuilders.errorResponse(OUTCOME_UNKNOWN_504_DESCRIPTION));
    addNdJsonAlternative(postOp.getResponses());
    addCommitIndexBookmarkHeader(postOp.getResponses());
    addSessionPartialCommitHeader(postOp.getResponses());
    pathItem.setPost(postOp);

    return pathItem;
  }

  private PathItem createBeginPath() {
    final PathItem pathItem = new PathItem();

    final Operation postOp = new Operation();
    postOp.setSummary("Begin transaction");
    postOp.setDescription("Begins a new transaction");
    postOp.setOperationId("beginTransaction");
    postOp.addTagsItem("Transaction");
    postOp.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    postOp.addParametersItem(SpecBuilders.headerParam(SESSION_HEADER, BEGIN_SESSION_REQUEST_DESCRIPTION, false));
    postOp.addParametersItem(SpecBuilders.queryTagHeaderParam());
    // PostBeginHandler reads an optional 'isolationLevel' from this body; with no body, or one that omits it, the
    // transaction runs at the database's default isolation (issue #10295)
    postOp.setRequestBody(SpecBuilders.jsonBody("Optional transaction settings. Omit the body to begin at the database's "
        + "default isolation level", "BeginRequest", false));
    postOp.setResponses(createBeginResponses());
    pathItem.setPost(postOp);

    return pathItem;
  }

  private PathItem createCommitPath() {
    final PathItem pathItem = new PathItem();

    final Operation postOp = new Operation();
    postOp.setSummary("Commit transaction");
    postOp.setDescription("Commits the current transaction");
    postOp.setOperationId("commitTransaction");
    postOp.addTagsItem("Transaction");
    postOp.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    postOp.addParametersItem(SpecBuilders.headerParam(SESSION_HEADER, COMMIT_SESSION_REQUEST_DESCRIPTION, false));
    // A fresh set: rollback shares createTransactionResponses() and keeps its plain 404 (issue #10164)
    postOp.setResponses(createTransactionResponses());
    postOp.getResponses().addApiResponse("404", SpecBuilders.errorResponse(COMMIT_404_DESCRIPTION));
    final ApiResponse conflict = SpecBuilders.errorResponse(COMMIT_503_DESCRIPTION);
    conflict.addHeaderObject("Retry-After", SpecBuilders.stringHeader(RETRY_AFTER_DESCRIPTION));
    postOp.getResponses().addApiResponse("503", conflict);
    postOp.getResponses().addApiResponse("504", SpecBuilders.errorResponse(OUTCOME_UNKNOWN_504_DESCRIPTION));
    pathItem.setPost(postOp);

    return pathItem;
  }

  private PathItem createRollbackPath() {
    final PathItem pathItem = new PathItem();

    final Operation postOp = new Operation();
    postOp.setSummary("Rollback transaction");
    postOp.setDescription("Rolls back the current transaction");
    postOp.setOperationId("rollbackTransaction");
    postOp.addTagsItem("Transaction");
    postOp.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    postOp.addParametersItem(SpecBuilders.headerParam(SESSION_HEADER, TRANSACTION_END_SESSION_REQUEST_DESCRIPTION, false));
    postOp.setResponses(createTransactionResponses());
    pathItem.setPost(postOp);

    return pathItem;
  }

  private PathItem createBatchPath() {
    final Operation post = SpecBuilders.operation("executeBatch", "Batch",
        "Bulk-load vertices and edges",
        """
            Streams vertices and then edges into the database using the GraphBatch API. The body is \
            never buffered, so a load is bounded by the server's memory only through the batching \
            parameters below.

            A batch is NOT atomic: GraphBatch commits every 'commitEvery' records, so a failure \
            mid-stream leaves earlier chunks durably committed. A client-input failure answers 400 \
            with 'verticesCreated', 'edgesCreated', and a 'partialCommit' flag; those counts are the \
            records attempted before the failure and are an upper bound on what is durable. Because \
            temporary ids are not keys, retrying the whole payload duplicates already-committed \
            vertices.

            A body that ends before its announced length answers 408 with the same partial-commit \
            counts, never a 200 with a truncated count. Compare the returned 'bytesRead' against the \
            bytes sent to verify a chunked upload arrived whole.

            Send 'Accept: application/x-ndjson' to be acknowledged while you are still uploading. The \
            answer is then a newline-delimited stream: a 'progress' line at every vertex commit and \
            every 'commitEvery' edges, then exactly one 'summary' or 'error' line carrying the same \
            object this endpoint would otherwise have returned. That is the HTTP counterpart of the \
            per-chunk acknowledgement of the gRPC InsertBidirectional RPC. A progress line counts \
            records attempted, the same upper bound the partial-commit counters carry. Anything else \
            in Accept, including an absent header, returns the buffered object unchanged.

            A load that fails before it has acknowledged anything still answers with its real status \
            code and the buffered error body, because the status line has not been sent yet: the 400 \
            and 408 below apply to a streaming request too. Only a failure raised after the first \
            progress line is reported in band under a 200.

            Read the answer while you upload. The streamed answer grows with the size of the load and \
            is written over the same connection the body arrives on, so a client that sends everything \
            before reading anything can fill the socket buffers and stall both directions. A response \
            write that makes no progress for 'arcadedb.server.httpStreamingWriteTimeout' therefore \
            closes the connection and fails the load rather than holding the server thread.

            This endpoint is NOT idempotent, in either encoding: an 'X-Request-Id' is echoed and \
            logged but gives no replay protection here, because the body is never buffered and so \
            cannot be part of the replay key. Two loads sharing one correlation id are two loads.""");

    post.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    post.addParametersItem(batchNdJsonAcceptParam());
    post.addParametersItem(SpecBuilders.headerParam(SESSION_HEADER, BATCH_SESSION_REQUEST_DESCRIPTION, false));
    post.addParametersItem(SpecBuilders.queryTagHeaderParam());
    post.addParametersItem(SpecBuilders.queryParam("batchSize",
        "Records buffered per GraphBatch flush. Default 100000, at most 5000000.", false, "integer"));
    post.addParametersItem(SpecBuilders.queryParam("lightEdges",
        "Create edges without their own record. Default false.", false, "boolean"));
    post.addParametersItem(SpecBuilders.queryParam("wal",
        "Write through the WAL. Default false.", false, "boolean"));
    post.addParametersItem(SpecBuilders.queryParam("parallelFlush",
        "Flush buckets in parallel. Default true.", false, "boolean"));
    post.addParametersItem(SpecBuilders.queryParam("preAllocateEdgeChunks",
        "Pre-allocate edge chunks. Default true.", false, "boolean"));
    post.addParametersItem(SpecBuilders.queryParam("edgeListInitialSize",
        "Initial edge-list size in bytes. Default 2048.", false, "integer"));
    post.addParametersItem(SpecBuilders.queryParam("bidirectional",
        "Create edges in both directions. Default true.", false, "boolean"));
    post.addParametersItem(SpecBuilders.queryParam("commitEvery",
        """
            Records written per transaction during the edge flush. On a replicated database that \
            transaction becomes one Raft entry, so lower this when the server warns that an entry \
            approaches the maximum entry size. Default 50000.""", false, "integer"));
    post.addParametersItem(SpecBuilders.queryParam("expectedEdgeCount",
        "Hint for the number of edges in the payload. Default 0.", false, "integer"));
    post.addParametersItem(SpecBuilders.queryParam("commitRetries",
        """
            Retries of a vertex-creation commit that fails with a transient retryable error, such as \
            a Raft leader re-election, so a cluster hiccup does not abort a streaming load. \
            Default 10.""", false, "integer"));
    post.addParametersItem(SpecBuilders.queryParam("commitRetryDelayMs",
        "Initial back-off before the first commit retry. Default 1000.", false, "integer"));
    post.addParametersItem(SpecBuilders.queryParam("vertexBatchSize",
        """
            Vertices accumulated before they are created and committed in one transaction. On a \
            replicated database that transaction becomes one Raft entry. Default 10000, at most 1000000.""",
        false, "integer"));
    post.addParametersItem(SpecBuilders.queryParam("expectedVertexCount",
        """
            Hint used to pre-size the vertex references, saving the copies of their growth. Only a \
            hint: the payload may carry more. Default 0.""", false, "integer"));
    post.addParametersItem(SpecBuilders.queryParam("expectedRecords",
        """
            How many records, vertices plus edges, the payload carries. When given, a load that ends \
            with a different count is reported as incomplete instead of successful. This is the only \
            way to catch a chunked upload that stopped early, since a chunked body announces no \
            length.""", false, "integer"));
    post.addParametersItem(SpecBuilders.queryParam("ordinalBase",
        """
            With refMode=ordinal, the position of the first vertex of this payload. A client that \
            splits one load across several requests keeps a single counter across all of them. \
            Positions below the base belong to an earlier request and must be referenced by RID. \
            Default 0.""", false, "integer"));

    final Parameter idMapping = SpecBuilders.queryParam("idMapping",
        """
            Whether the response echoes the temporary-id to RID mapping. 'auto' echoes it only below \
            10000 entries, because a larger mapping would hold a second full copy of the map as JSON \
            in one string.""", false);
    idMapping.getSchema().setEnum(List.of("auto", "true", "false"));
    post.addParametersItem(idMapping);

    final Parameter refMode = SpecBuilders.queryParam("refMode",
        """
            How edges name the vertices they connect. 'id' resolves @from and @to against the @id each \
            vertex declared, costing the id plus a hash slot per vertex. 'ordinal' resolves them \
            against the 0-based position of the vertex in the payload, storing no id at all.""",
        false);
    refMode.getSchema().setEnum(List.of("id", "ordinal"));
    post.addParametersItem(refMode);

    post.setRequestBody(createBatchRequestBody());

    // 400 and 408 carry the partial-commit counts rather than the generic error body: a batch is
    // not atomic, so a client that cannot read how much was committed cannot reconcile before
    // retrying. Every other failure keeps the base handler's standard error shape.
    final ApiResponses responses = new ApiResponses();
    responses.addApiResponse("200", SpecBuilders.jsonResponse("Load completed", "BatchResponse"));
    responses.get("200").addHeaderObject(SESSION_HEADER, SpecBuilders.sessionEchoHeader());
    // The streaming encoding answers 200 for a FAILED load too: by the time the verdict is reached the status
    // line is already sent, so the failure is the terminal 'error' line and its 'status' field instead.
    final MediaType ndjsonBatch = new MediaType();
    ndjsonBatch.setSchema(SpecBuilders.ref("NdJsonBatchEvent"));
    responses.get("200").getContent().addMediaType(NDJSON, ndjsonBatch);
    responses.addApiResponse("400", SpecBuilders.jsonResponse("""
        Client-input failure, with the counts attempted before it. Also the answer to a line that used a reserved \
        key: an '@'-prefixed key outside the five control keys, or a 'properties' key carrying an object.""",
        "BatchError"));
    responses.addApiResponse("408", SpecBuilders.jsonResponse(
        "The body ended before it was fully consumed, with the counts attempted before that", "BatchError"));
    responses.addApiResponse("401", SpecBuilders.errorResponse("Unauthorized"));
    responses.addApiResponse("403", SpecBuilders.errorResponse("Forbidden"));
    responses.addApiResponse("404", SpecBuilders.errorResponse(
        "Database not found, or the 'arcadedb-session-id' names a session this server cannot resolve"));
    responses.addApiResponse("409", SpecBuilders.errorResponse(
        "Concurrent modification: a page the load touched changed underneath it. Also another GraphBatch load already in "
            + "progress on this database ('A GraphBatch load is already in progress on this database', exception "
            + "com.arcadedb.exception.GraphBatchInProgressException): nothing of this load ran, send it again once the other "
            + "one has finished"));
    responses.addApiResponse("413", SpecBuilders.errorResponse("Request body too large"));
    responses.addApiResponse("500", SpecBuilders.errorResponse("Internal server error"));
    responses.addApiResponse("503", SpecBuilders.errorResponse(
        "Service unavailable: on a replicated database, no leader was reachable"));
    // Issue #11899: the follower forwarding the load to the leader could not learn its outcome
    responses.addApiResponse("504", SpecBuilders.errorResponse(
        "On an HA follower the load is forwarded to the leader. 'Cannot connect' (no exception field): it did not reach the "
            + "leader. With exception com.arcadedb.exception.TransactionOutcomeUnknownException: the connection to the leader "
            + "was lost or the leader did not answer in time, and the load may have been applied in whole or in part. Check "
            + "before sending it again"));
    post.setResponses(responses);

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createProgressPath() {
    final Operation get = SpecBuilders.operation("getOperationProgress", "Server",
        "List in-progress maintenance operations",
        """
            Returns the long-running maintenance operations currently running on this server for one \
            database, with their step-by-step progress. Reads a lock-free snapshot: no database is opened \
            and no transaction is started, so polling at any frequency is safe and cannot interfere with \
            the operation being watched. A caller who may not read every type of the database gets an \
            empty stepName, done=0 and total=-1.""");
    get.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    get.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Progress snapshot", "ProgressResponse"),
        "400", "401", "403", "500"));

    final PathItem pathItem = new PathItem();
    pathItem.setGet(get);
    return pathItem;
  }

  private ApiResponses createServerGetResponses() {
    final ApiResponses responses = new ApiResponses();
    responses.addApiResponse("200", SpecBuilders.jsonResponse("Server information retrieved successfully", "ServerInfo"));
    responses.addApiResponse("401", SpecBuilders.errorResponse("Unauthorized"));
    responses.addApiResponse("500", SpecBuilders.errorResponse("Internal server error"));
    return responses;
  }

  private ApiResponses createReadyResponses() {
    final ApiResponses responses = new ApiResponses();

    final ApiResponse readyResponse = new ApiResponse();
    readyResponse.setDescription("Server is ready to accept requests");
    responses.addApiResponse("204", readyResponse);

    final ApiResponse notReadyResponse = new ApiResponse();
    notReadyResponse.setDescription("""
        Server is not ready: it has not finished starting, has not yet joined the Raft group, \
        or has not caught up on replication""");
    responses.addApiResponse("503", notReadyResponse);

    return responses;
  }

  private ApiResponses createDatabasesResponses() {
    final ApiResponses responses = new ApiResponses();
    responses.addApiResponse("200", SpecBuilders.jsonResponse("List of databases retrieved successfully", "DatabaseList"));
    responses.addApiResponse("401", SpecBuilders.errorResponse("Unauthorized"));
    responses.addApiResponse("500", SpecBuilders.errorResponse("Internal server error"));
    return responses;
  }

  private ApiResponses createExistsResponses() {
    final ApiResponses responses = new ApiResponses();

    responses.addApiResponse("200", SpecBuilders.jsonResponse("""
        Whether the database exists and is visible to the authenticated user""", "DatabaseExists"));
    responses.addApiResponse("400", SpecBuilders.errorResponse("Missing database parameter"));
    responses.addApiResponse("401", SpecBuilders.errorResponse("Unauthorized"));
    responses.addApiResponse("500", SpecBuilders.errorResponse("Internal server error"));

    return responses;
  }

  // GetQueryHandler.requiresTransaction() returns false, so a stale session id on GET query degrades
  // session-less (DatabaseAbstractHandler.setTransactionInThreadLocal) and answers 200, never 404. The
  // POST endpoint overrides rejectsUnresolvableSession() to true (PostQueryHandler), so its 404 does cover the
  // stale-session case. A session of ANOTHER database is not a stale one: it is refused with 404 on both (issue #12810).
  private ApiResponses createQueryResponses() {
    return createQueryResponses(true);
  }

  private ApiResponses createGetQueryResponses() {
    return createQueryResponses(false);
  }

  private ApiResponses createQueryResponses(final boolean sessionAware) {
    final ApiResponses responses = new ApiResponses();
    responses.addApiResponse("200", SpecBuilders.jsonResponse("Query executed successfully", "QueryResponse"));
    responses.addApiResponse("400", SpecBuilders.errorResponse("Bad request"));
    responses.addApiResponse("401", SpecBuilders.errorResponse("Unauthorized"));
    responses.addApiResponse("404", SpecBuilders.errorResponse(sessionAware
        ? STALE_SESSION_404_DESCRIPTION
        : "Database not found." + SpecBuilders.SESSION_OF_ANOTHER_DATABASE_DESCRIPTION));
    if (!sessionAware)
      // The GET operation is the degrading one: it overrides requiresTransaction() to false, so a stale id runs
      // session-less and says so in this header rather than answering 404 (issue #7714).
      responses.get("200").addHeaderObject(SESSION_EXPIRED_HEADER,
          SpecBuilders.sessionExpiredHeader());
    responses.addApiResponse("409", SpecBuilders.errorResponse(QUERY_TERMINATED_409_DESCRIPTION));
    responses.addApiResponse("413", SpecBuilders.errorResponse(
        "The result exceeds 'arcadedb.server.httpQueryMaxResultRows': narrow or page the query"));
    responses.addApiResponse("500", SpecBuilders.errorResponse("Internal server error"));
    return responses;
  }

  private ApiResponses createCommandResponses() {
    final ApiResponses responses = new ApiResponses();
    responses.addApiResponse("200", SpecBuilders.jsonResponse("Command executed successfully", "QueryResponse"));
    responses.addApiResponse("400", SpecBuilders.errorResponse("Bad request"));
    responses.addApiResponse("401", SpecBuilders.errorResponse("Unauthorized"));
    responses.addApiResponse("404", SpecBuilders.errorResponse(STALE_SESSION_404_DESCRIPTION));
    // A create or rename onto a taken schema object name is the other conflict a command answers (issue #10153)
    responses.addApiResponse("409", SpecBuilders.errorResponse(QUERY_TERMINATED_409_DESCRIPTION + ". Also a create, or a rename, "
        + "onto a schema object name already taken - a type, property, index, constraint, bucket, trigger, view or function: "
        + "'error' names the kind (e.g. 'Type already exists'), 'exception' is com.arcadedb.exception.AlreadyExistsException "
        + "and 'exceptionArgs' the kind (TYPE, PROPERTY, INDEX, ...). Not retryable: the name is held"));
    responses.addApiResponse("413", SpecBuilders.errorResponse(
        "The result exceeds 'arcadedb.server.httpQueryMaxResultRows': narrow or page the command"));
    responses.addApiResponse("500", SpecBuilders.errorResponse("Internal server error"));
    return responses;
  }

  private ApiResponses createTransactionResponses() {
    final ApiResponses responses = new ApiResponses();

    final ApiResponse successResponse = new ApiResponse();
    successResponse.setDescription("Transaction operation completed successfully");
    // All three transaction operations degrade rather than refuse an id they cannot resolve, which is what makes
    // an idempotent retry of a commit or a rollback a no-op instead of an error (issue #7714). A commit answers the
    // degrade 404 unless it is the retry of a commit that ended that session (issue #10164).
    successResponse.addHeaderObject(SESSION_EXPIRED_HEADER, SpecBuilders.sessionExpiredHeader());
    responses.addApiResponse("204", successResponse);

    responses.addApiResponse("400", SpecBuilders.errorResponse("Bad request"));
    responses.addApiResponse("401", SpecBuilders.errorResponse("Unauthorized"));
    // An id that does not resolve is the degrade above, never a 404. One that resolves to another database's transaction is (#12810)
    responses.addApiResponse("404", SpecBuilders.errorResponse(
        "Database not found." + SpecBuilders.SESSION_OF_ANOTHER_DATABASE_DESCRIPTION));
    responses.addApiResponse("500", SpecBuilders.errorResponse("Internal server error"));

    return responses;
  }

  /**
   * The transaction responses plus the session-id header that 'begin' alone returns, and the 409
   * PostBeginHandler returns when the request carries a session id that still resolves. Built from a
   * fresh {@link #createTransactionResponses()} every call, so neither addition lands on the shared
   * instance that commit and rollback also use.
   */
  private ApiResponses createBeginResponses() {
    final ApiResponses responses = createTransactionResponses();
    responses.get("204").addHeaderObject(SESSION_HEADER, SpecBuilders.stringHeader("""
        Session id identifying the transaction just opened. Present it on the '%s' request header \
        of every subsequent call that belongs to this transaction.""".formatted(SESSION_HEADER)));
    responses.addApiResponse("409", SpecBuilders.errorResponse(
        "A transaction is already open on this session"));
    // The 400 is begin's own wording: commit and rollback share createTransactionResponses() and take no body (issue #10295)
    responses.addApiResponse("400", SpecBuilders.errorResponse(
        "Bad request, including an 'isolationLevel' that is not one of the values the request body declares"));
    return responses;
  }

  private Schema<?> createBeginRequestSchema() {
    final Schema<Object> schema = SpecBuilders.object("Begin transaction request object");
    final Schema<String> isolationLevel = SpecBuilders.string("Isolation level of the transaction. Optional: when absent "
        + "the transaction runs at the database's default isolation level. The value is case-sensitive, and any other "
        + "value is refused with 400.");
    // Taken from the engine enum PostBeginHandler resolves the value against, so the two cannot drift apart
    isolationLevel.setEnum(Arrays.stream(Database.TRANSACTION_ISOLATION_LEVEL.values()).map(Enum::name).toList());
    schema.addProperty("isolationLevel", isolationLevel);
    return schema;
  }

  private Schema<?> createQueryRequestSchema() {
    final Schema<Object> schema = SpecBuilders.object("Query request object");
    schema.addProperty("command", SpecBuilders.string("Query or command to execute"));
    schema.addProperty("language", SpecBuilders.string("Query language").example("sql"));
    schema.addProperty("params", SpecBuilders.mapOf(SpecBuilders.anyValue("One parameter value"),
        "Query parameters. " + TYPED_MARKERS_DESCRIPTION));
    schema.addProperty("serializer", SpecBuilders.string("Response serializer").example("json"));
    schema.addProperty("limit", SpecBuilders.integer(
        """
        Maximum number of rows to serialize into the response. When omitted, a LIMIT stated by the query is \
        honored as written and only a query stating none is capped by the server default \
        ('arcadedb.server.httpQueryDefaultLimit'). Use -1 for no cap. The response always reports the cap \
        that was applied ('limit'), how many rows it carries ('returned') and whether rows were left \
        behind ('truncated'). No value here can widen a single response past the server's hard ceiling \
        ('arcadedb.server.httpQueryMaxResultRows'): a result that would exceed it is refused with 413 \
        instead of being truncated.""").example(100));
    schema.setRequired(List.of("command"));
    return schema;
  }

  private Schema<?> createCommandRequestSchema() {
    final Schema<Object> schema = SpecBuilders.object("Command request object");
    schema.addProperty("command", SpecBuilders.string("Command to execute"));
    schema.addProperty("language", SpecBuilders.string("Command language").example("sql"));
    schema.addProperty("params", SpecBuilders.mapOf(SpecBuilders.anyValue("One parameter value"),
        "Command parameters. " + TYPED_MARKERS_DESCRIPTION));
    // PostQueryHandler extends PostCommandHandler and overrides only executeCommand(), not execute(), so
    // both /api/v1/query/{database} and /api/v1/command/{database} honor 'limit' identically (issue #6584).
    schema.addProperty("limit", SpecBuilders.integer(
        """
        Maximum number of rows to serialize into the response. When omitted, a LIMIT stated by the query is \
        honored as written and only a query stating none is capped by the server default \
        ('arcadedb.server.httpQueryDefaultLimit'). Use -1 for no cap. The response always reports the cap \
        that was applied ('limit'), how many rows it carries ('returned') and whether rows were left \
        behind ('truncated'). No value here can widen a single response past the server's hard ceiling \
        ('arcadedb.server.httpQueryMaxResultRows'): a result that would exceed it is refused with 413 \
        instead of being truncated.""").example(100));
    // Read only by POST /api/v1/server, which shares this request object (issue #10164)
    schema.addProperty("wait", SpecBuilders.integer("""
        Server commands only (POST /api/v1/server): how long 'terminate query', 'terminate queries tag' and \
        'terminate transaction' wait for the work to end before answering, in milliseconds. %d when absent, at \
        most %d. Work still running when it is over is answered 'terminating'.""".formatted(
        ServerControlPlane.DEFAULT_TERMINATE_WAIT_MS, ServerControlPlane.MAX_TERMINATE_WAIT_MS)).example(1000));
    schema.setRequired(List.of("command", "language"));
    return schema;
  }

  /**
   * The answer of POST /api/v1/server, which used to be declared as a QueryResponse for every command (issue #10164). Its
   * 'result' is anyOf rather than oneOf: an empty array validates against every array branch.
   */
  private Schema<?> createServerCommandResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("Answer of a server command");
    final Schema<Object> result = SpecBuilders.anyValue("""
        What the command answered. "ok" for the commands that only act; the names of the databases for 'list \
        databases'; RunningQuery rows for 'list queries'; TransactionSession rows for 'list transactions'; one \
        TerminationStatus for 'terminate query' and 'terminate transaction'; an array of them for 'terminate \
        queries tag'; an object for the commands that report one, such as 'get server events'""");
    result.setAnyOf(List.of(//
        SpecBuilders.string("\"ok\""),//
        SpecBuilders.arrayOf(SpecBuilders.string("Database name"), "list databases"),//
        SpecBuilders.arrayOf(SpecBuilders.ref("RunningQuery"), "list queries"),//
        SpecBuilders.arrayOf(SpecBuilders.ref("TransactionSession"), "list transactions"),//
        SpecBuilders.ref("TerminationStatus"),//
        SpecBuilders.arrayOf(SpecBuilders.ref("TerminationStatus"), "terminate queries tag"),//
        SpecBuilders.freeFormObject("The report of a command that answers one, such as 'get server events'")));
    schema.addProperty("result", result);

    // The answer of 'trigger backup' carries these beside the result (issue #15629)
    schema.addProperty("backupFile", SpecBuilders.string("'trigger backup' only: the path of the archive on the node that wrote it"));
    schema.addProperty("server", SpecBuilders.string("""
        'trigger backup' only: the name of the node that wrote the archive. The archive is downloaded from that node with \
        GET /api/v1/server/backups/{database}/{archive}. During a rolling upgrade a leader of an older version answers \
        none of 'server', 'fileName', 'size' and 'sha256': a client that gets no 'server' must not guess the node"""));
    schema.addProperty("fileName", SpecBuilders.string("'trigger backup' only: the name of the archive"));
    schema.addProperty("size", SpecBuilders.integer("'trigger backup' only: the size of the archive in bytes, when known"));
    schema.addProperty("sha256", SpecBuilders.string("""
        'trigger backup' only: the SHA-256 of the archive, 64 lowercase hex characters, when the backup recorded one"""));
    schema.setRequired(List.of("result"));
    return schema;
  }

  /** One row of 'list queries': RunningQuery.toJSON() plus the server that runs it (issue #10164). */
  private Schema<?> createRunningQuerySchema() {
    final Schema<Object> schema = SpecBuilders.object("A statement this server is running");
    schema.addProperty("id", SpecBuilders.string("Id to pass to 'terminate query'"));
    schema.addProperty("database", SpecBuilders.string("Database the statement runs against"));
    schema.addProperty("user", SpecBuilders.string("User that sent it"));
    schema.addProperty("protocol", SpecBuilders.string("Protocol it arrived on, such as 'http'"));
    schema.addProperty("language", SpecBuilders.string("Query language"));
    schema.addProperty("text", SpecBuilders.string("Statement text"));
    schema.addProperty("startedAt", SpecBuilders.integer("When it started, in milliseconds since the epoch"));
    schema.addProperty("elapsedMs", SpecBuilders.integer("How long it has been running, in milliseconds"));
    schema.addProperty("terminating", SpecBuilders.bool("True once a terminate asked it to stop"));
    schema.addProperty("server", SpecBuilders.string("Name of the server running it"));
    schema.addProperty("sessionId", SpecBuilders.string("Transaction session it runs in. Absent outside one"));
    schema.addProperty("tag", SpecBuilders.string("Label from the X-ArcadeDB-Query-Tag request header. Absent without one"));
    schema.addProperty("terminatedBy", SpecBuilders.string("User that asked it to stop. Absent until one did"));
    schema.addProperty("connectionId", SpecBuilders.string("Connection it arrived on, where the protocol has one"));
    schema.addProperty("clientAddress", SpecBuilders.string("Address of the client, where known"));
    schema.addProperty("forwardedFrom", SpecBuilders.string("Id it has on the server that forwarded it here"));
    schema.addProperty("forwardedTo", SpecBuilders.string("Server this one forwarded it to"));
    schema.setRequired(List.of("id", "database", "user", "protocol", "language", "text", "startedAt", "elapsedMs", "terminating",
        "server"));
    return schema;
  }

  /** One row of 'list transactions' (issue #10164). */
  private Schema<?> createTransactionSessionSchema() {
    final Schema<Object> schema = SpecBuilders.object("An open transaction session");
    schema.addProperty("id", SpecBuilders.string("Session id, to pass to 'terminate transaction'"));
    schema.addProperty("user", SpecBuilders.string("User that opened it"));
    schema.addProperty("database", SpecBuilders.string("Database of its transaction"));
    schema.addProperty("idleMs", SpecBuilders.integer("Milliseconds since it was last used"));
    schema.addProperty("busy", SpecBuilders.bool("True while a request runs in it"));
    schema.addProperty("runningQueries", SpecBuilders.arrayOf(SpecBuilders.string("RunningQuery id"),
        "Ids of the statements running in it"));
    schema.addProperty("server", SpecBuilders.string("Name of the server holding it"));
    schema.addProperty("tag", SpecBuilders.string("Label it was opened with. Absent without one"));
    schema.setRequired(List.of("id", "user", "database", "idleMs", "busy", "runningQueries", "server"));
    return schema;
  }

  /** What 'terminate query', 'terminate queries tag' and 'terminate transaction' answer for each piece of work (issue #10164). */
  private Schema<?> createTerminationStatusSchema() {
    final Schema<Object> schema = SpecBuilders.object("How a terminate ended");
    schema.addProperty("id", SpecBuilders.string("Statement id, or session id for 'terminate transaction'"));
    final Schema<String> status = SpecBuilders.string("""
        'terminated': it stopped and what it wrote was rolled back. 'completed': it ended on its own before it \
        noticed, and what it did stands (statements only). 'terminating': not stopped within 'wait'. 'not found': \
        no such work, or not the caller's to see.""");
    status.setEnum(List.of("terminated", "completed", "terminating", "not found"));
    schema.addProperty("status", status);
    schema.addProperty("sessionId", SpecBuilders.string("""
        Statements only: the transaction session the statement ran in. Absent outside one"""));
    schema.addProperty("sessionOpen", SpecBuilders.bool("""
        Statements only, with 'sessionId': whether the session is still open. A terminated command ends its \
        session, a terminated read leaves it to its client. For 'terminating', only the state when the answer was built"""));
    schema.setRequired(List.of("id", "status"));
    return schema;
  }

  /**
   * One row of a query result. A fresh schema per call rather than a shared instance, for the reason
   * {@code PrometheusApiSpec.samplePair} states: one mutable schema object reachable from several points in the
   * document is how a later tweak to one of them silently rewrites the others.
   * <p>
   * An open map rather than a bare object: a row's keys are whatever the statement projected, plus the '@rid'
   * and '@type' markers JsonSerializer writes into every serialized record (issue #7577).
   */
  private static Schema<Object> resultRow() {
    return SpecBuilders.freeFormObject("""
        One result row: the projections the statement asked for, plus the '@rid' and '@type' markers \
        JsonSerializer writes into every serialized record.""");
  }

  private Schema<?> createQueryResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("Query response object");
    // Not an array unconditionally, which is what this said before issue #7577 looked at it: the 'graph' and
    // 'studio' serializers put ONE object here holding the deduplicated elements, not a row list. A client
    // generated from the old declaration parsed two of the three serializers into the wrong type.
    final Schema<Object> graphResult = SpecBuilders.object("""
        The 'graph' and 'studio' serializers answer with one object instead of a row list: the elements every \
        row referenced, deduplicated across the whole result.""");
    graphResult.addProperty("vertices", SpecBuilders.arrayOf(resultRow(), "Vertices, deduplicated"));
    graphResult.addProperty("edges", SpecBuilders.arrayOf(resultRow(), "Edges, deduplicated"));
    graphResult.addProperty("records", SpecBuilders.arrayOf(resultRow(),
        "Non-element rows. Written by the 'studio' serializer only"));
    graphResult.setRequired(List.of("vertices", "edges"));

    final Schema<Object> result = new Schema<>();
    result.setDescription("""
        The rows, shaped by the 'serializer' the request asked for: an array with the default 'record' \
        serializer, and one {vertices, edges} object - plus 'records' under 'studio' - with the two graph \
        serializers. The rows of SELECT expand(facet.searchValues(...)) are FacetValueSuggestion objects \
        (#/components/schemas/FacetValueSuggestion).""");
    result.setOneOf(List.of(SpecBuilders.arrayOf(resultRow(), "Query results"), graphResult));
    schema.addProperty("result", result);
    schema.addProperty("limit", SpecBuilders.integer(
        """
        Effective row cap applied while serializing, -1 when uncapped. This is the serializer's cap, not the \
        query's own LIMIT: a query stating a LIMIT below the server default reports the default here, and \
        'returned' with 'truncated' describe what the response actually carries."""));
    // 'executionTime' and 'recordCount' used to be documented here but no handler has ever emitted them:
    // 'returned' is the real row count, and timings are reported under 'profile' when profileExecution is set.
    schema.addProperty("returned", SpecBuilders.integer(
        """
        Number of rows carried by this response. With the 'graph' serializer, whose cap counts graph elements \
        rather than rows, it is the number of serialized vertices plus edges, and it can exceed 'limit': a \
        single row can expand into several elements, and the expansion of the row that reaches the cap is not \
        cut in half."""));
    schema.addProperty("truncated", SpecBuilders.bool(
        "True when the cap stopped the serialization with rows still pending, so the response is incomplete"));
    // The two EXPLAIN envelope properties. They were produced by the POST operations from the day EXPLAIN was
    // handled and documented nowhere, so a client generated from this contract could not read the plan it had
    // asked for through typed access - the same defect as a missing 'required' list, pointing the other way
    // (issue #7575).
    schema.addProperty("explain", SpecBuilders.string("""
        The execution plan as indented text, one line per step. Present on an EXPLAIN or PROFILE statement, and \
        on any statement run with 'profileExecution'; absent otherwise. 'result' is then empty: the plan is the \
        answer, and it is not also repeated as a row."""));
    schema.addProperty("explainPlan", SpecBuilders.freeFormObject("""
        The same plan in structured form, for a caller that reads the steps rather than prints them. Present \
        exactly when 'explain' is."""));
    // reportLimits writes all three on every buffered answer, whatever the statement did and whatever
    // serializer produced the body, so a client that null-checks them is null-checking a case this server
    // cannot produce (issue #7578).
    //
    // 'result' is deliberately NOT here. It is written by every serializer branch, but serializeResultSet
    // returns without touching the response when the query engine handed back no result set at all - a state
    // only a query-language plugin can produce - and a 'required' that is true of the three engines in the
    // distribution and false of a fourth is the lie #7578 warns about in the other direction.
    schema.setRequired(List.of("limit", "returned", "truncated"));
    schema.addProperty("facets", SpecBuilders.ref("Facets"));
    return schema;
  }

  private Schema<?> createFacetsSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        The facets of a SELECT with a FACETS clause: one entry per facet alias, plus 'meta'. Present only when \
        the statement asked for facets. Facets cover the full WHERE match set, not the LIMIT page: 'returned' \
        and 'truncated' describe the rows only, the facets always count every match. Inside a REPEATABLE_READ \
        transaction the facets count the latest committed data, corrected by patching for the records written \
        since the projection was applied (and for the transaction's own writes), not the transaction's snapshot.""");
    schema.addProperty("meta", SpecBuilders.ref("FacetsMeta"));
    schema.setAdditionalProperties(SpecBuilders.ref("FacetResult"));
    schema.setRequired(List.of("meta"));
    return schema;
  }

  private Schema<?> createFacetsMetaSchema() {
    final Schema<Object> schema = SpecBuilders.object("How exact the facets of this response are");
    schema.addProperty("exact", SpecBuilders.bool("""
        False when the counts may lag the committed data because the patch budget was exceeded, or when a DISTINCT \
        facet is approximate. True when every count is exact."""));
    schema.addProperty("patched", SpecBuilders.integer(
        "Number of records read from the record itself to correct the columnar projection"));
    schema.addProperty("lagMs", SpecBuilders.integer(
        "How many milliseconds the columnar projection was behind the committed data"));
    schema.setRequired(List.of("exact", "patched", "lagMs"));
    return schema;
  }

  private Schema<?> createFacetResultSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        One facet. Terms, range, histogram and hierarchy facets carry 'buckets'; a distinct facet carries 'value' \
        and 'exact'; a stats facet carries 'count', 'min', 'max', 'sum' and 'avg'. A facet that could not be \
        computed has source 'unavailable', a 'reason' and no other result member.""");
    final Schema<String> type = SpecBuilders.string("Kind of the facet");
    type.setEnum(List.of("terms", "range", "histogram", "hierarchy", "distinct", "stats"));
    schema.addProperty("type", type);
    final Schema<String> source = SpecBuilders.string("""
        How the facet was computed: 'index' from the columnar projection, 'scan' when at least one bucket of the \
        type was read from the records, 'unavailable' when it could not be computed (see 'reason').""");
    source.setEnum(List.of("index", "scan", "unavailable"));
    schema.addProperty("source", source);
    schema.addProperty("reason", SpecBuilders.string("Why the facet is unavailable. Present only when source is 'unavailable'"));
    schema.addProperty("buckets", SpecBuilders.arrayOf(SpecBuilders.ref("FacetBucket"),
        "The buckets, ranked as the FACETS clause asked. Absent from distinct, stats and unavailable facets"));
    schema.addProperty("otherCount", SpecBuilders.integer(
        "Sum of the counts of the values not returned in 'buckets'. Written by terms and hierarchy facets only"));
    schema.addProperty("missing", SpecBuilders.integer("Number of matching records without a value for the faceted property"));
    schema.addProperty("after", SpecBuilders.anyValue("""
        Cursor to pass to AFTER to get the next page of buckets: the last value of this page, written as a row's \
        value of the property; null when no value follows. Present on every terms facet ordered by VALUE ASC (the \
        default for VALUE, and implied by AFTER) without INCLUDE; a VALUE DESC facet has none. Echo it exactly as received: a value rewritten by the client, such as \
        a date-time reformatted or truncated to its sub-second part, can start the next page elsewhere."""));
    schema.addProperty("@props", SpecBuilders.string("""
        Present only when the request asked for type hints ('typeHints') and a member of the facet is of a type \
        JSON does not round-trip (a date, a decimal, a long, a float, ...): comma separated entries in the form a \
        result row's hint takes, 'value:<type id>' for the values of the property (bucket values, a stats facet's \
        min and max, the cursor), 'sum:<type id>' and 'avg:<type id>' for a stats facet's sum and average, to \
        restore each as a column of that type."""));
    schema.addProperty("value", SpecBuilders.integer("DISTINCT: the number of distinct values"));
    schema.addProperty("exact", SpecBuilders.bool("DISTINCT: false when the number of distinct values is approximate"));
    schema.addProperty("count", SpecBuilders.integer("STATS: the number of matching records with a value"));
    schema.addProperty("min", SpecBuilders.anyValue("""
        STATS: the smallest value, a value of the type of the property written as a row's value of it (a date in \
        the database's date format); null when no matching record has a value"""));
    schema.addProperty("max", SpecBuilders.anyValue("""
        STATS: the largest value, a value of the type of the property written as a row's value of it; null when \
        no matching record has a value"""));
    schema.addProperty("sum", SpecBuilders.anyValue("""
        STATS: the sum of the values, the value and type SELECT sum() gives (a non-finite one by its name, as a \
        row's); null for a date property or when no matching record has a value"""));
    schema.addProperty("avg", SpecBuilders.anyValue("""
        STATS: the average of the values, the value and type SELECT avg() gives (a non-finite one by its name, as \
        a row's); null for a date property or when no matching record has a value"""));
    schema.setRequired(List.of("type", "source"));
    return schema;
  }

  private Schema<?> createFacetBucketSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        One bucket of a facet. A term bucket carries 'value'; a range or histogram bucket carries 'key' and its \
        bounds; the bucket of the records without a value carries 'value' null and 'missing' true. Open: a facet \
        kind may add attributes of its own (a hierarchy bucket carries 'parent', 'depth' and 'orphan').""");
    schema.addProperty("value", SpecBuilders.anyValue("""
        The term, written as a row's value of the faceted property is (a date in the database's date format, a \
        date-time in its date-time format, a non-finite number by its name); null for the missing bucket"""));
    schema.addProperty("missing", SpecBuilders.bool("True on the bucket of the records without a value"));
    schema.addProperty("key", SpecBuilders.string("Label of a range or histogram bucket"));
    schema.addProperty("from", SpecBuilders.anyValue("Inclusive lower bound of a range or histogram bucket; absent when unbounded"));
    schema.addProperty("to", SpecBuilders.anyValue("Exclusive upper bound of a range or histogram bucket; absent when unbounded"));
    schema.addProperty("default", SpecBuilders.bool("True on the bucket of the values that fall in no range"));
    schema.addProperty("parent", SpecBuilders.anyValue("""
        Hierarchy facets: the key of the node's first parent (parents ordered by key), null for a root and for an \
        orphan"""));
    schema.addProperty("depth", SpecBuilders.integer("""
        Hierarchy facets: the shortest distance from a root, 0 for a root and for an orphan, -1 for a node no root \
        reaches (it lies on or under a cycle of the hierarchy)"""));
    schema.addProperty("orphan", SpecBuilders.bool("""
        Hierarchy facets: true on a value that has no vertex in the hierarchy; it is counted as its own root bucket. \
        Absent otherwise"""));
    schema.addProperty("count", SpecBuilders.integer("Number of matching records in the bucket"));
    schema.setRequired(List.of("count"));
    // the attributes of a bucket (FacetBucket.withAttributes) are merged into it: kinds added later add members
    schema.setAdditionalProperties(Boolean.TRUE);
    return schema;
  }

  /** A row of the SQL function {@code facet.searchValues(type, property, prefix, limit)}, in the 'result' array of a query response. */
  private Schema<?> createFacetValueSuggestionSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        A row of SELECT expand(facet.searchValues(type, property, prefix, limit)): a value of a COLUMNAR \
        dictionary property that starts with the prefix (case-sensitive, in value order) and the number of \
        documents of the type carrying it now. Values come only from the applied dictionaries of indexed buckets: \
        a value held only by a type without the COLUMNAR index, or only by the caller's own uncommitted writes, is \
        not suggested. A value no live document carries any more is not returned.""");
    schema.addProperty("value", SpecBuilders.string("The suggested value"));
    schema.addProperty("count", SpecBuilders.integer("Number of documents of the type carrying the value, as a facet counts it"));
    schema.addProperty("exact", SpecBuilders.bool("""
        Present, and false, only when the count of the batch the value came from may lag the committed data (the \
        patch budget was exceeded); absent when the count is exact"""));
    schema.setRequired(List.of("value", "count"));
    return schema;
  }

  /**
   * One line of the {@code application/x-ndjson} streaming encoding (issue #7306). Every line is an object with
   * exactly one key naming the kind of event, which is what makes the stream self-delimiting: a consumer can
   * tell a row from the trailer without guessing, and a stream that ends with no {@code stats} line is one that
   * did not complete.
   */
  private Schema<?> createNdJsonQueryEventSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        One line of a newline-delimited streaming response. Exactly one of 'record', 'stats' or 'error' is \
        present; the 'stats' trailer of a SELECT with a FACETS clause also carries its facets.""");
    schema.addProperty("record", SpecBuilders.freeFormObject("""
        One result row, identical to an element of the 'result' array of the buffered application/json \
        response. An open map: a row's keys are the projections the statement asked for, plus the '@rid' and \
        '@type' markers JsonSerializer writes into every serialized record."""));

    final Schema<Object> stats = SpecBuilders.object("""
        Trailer, always the last line of a complete stream. Carries the same three numbers the buffered \
        response reports at top level, and the facets of a SELECT with a FACETS clause.""");
    stats.addProperty("limit", SpecBuilders.integer("Effective row cap applied while streaming, -1 when uncapped"));
    stats.addProperty("returned", SpecBuilders.integer("Number of rows that reached the client"));
    stats.addProperty("truncated", SpecBuilders.bool(
        "True when the cap stopped the stream with rows still pending, so the result is incomplete"));
    final Schema<?> facets = SpecBuilders.ref("Facets");
    facets.setDescription("""
        The facets of a SELECT with a FACETS clause, exactly the 'facets' member of the buffered response. Present only \
        when the statement asked for facets; a client that does not know them ignores the member.""");
    stats.addProperty("facets", facets);
    schema.addProperty("stats", stats);

    final Schema<Object> error = SpecBuilders.object("""
        A failure raised after the 200 had already been sent. The status code cannot be taken back at that \
        point, so the failure is reported in band and no 'stats' line follows.""");
    error.addProperty("message", SpecBuilders.string("""
        Why the stream failed. Outside production mode the failure's own message; in production mode the \
        classified label also carried in 'error', because the raw text can carry file paths and engine internals \
        the buffered error body conceals for the same failure (issue #8899)."""));
    error.addProperty("status", SpecBuilders.integer("""
        HTTP status the buffered encoding would have answered the same failure with, decided by the same error \
        mapping: 503 for a retryable conflict, 409 for a duplicated key, 403 for a security refusal, 413 when \
        arcadedb.server.httpQueryMaxResultRows cut the result short, 500 for an unexpected failure (issue \
        #8235). Key on this rather than on 'message' to decide whether to retry."""));
    error.addProperty("error", SpecBuilders.string("""
        Classified label of the failure, the value the buffered error body carries in its 'error' member."""));
    error.addProperty("exception", SpecBuilders.string("""
        Class name of the reported exception, the value the buffered error body carries in its 'exception' \
        member."""));
    error.addProperty("exceptionArgs", SpecBuilders.string("""
        Structured arguments of the failure, as the buffered error body carries them: present only for a failure \
        that has any, e.g. 'index|keys|rid' for a duplicated key."""));
    error.addProperty(STREAMED_RETRY_AFTER, streamedRetryAfterSchema());
    error.addProperty("detail", SpecBuilders.string("""
        Cause chain of the failure, as the buffered error body carries it. Absent in production mode."""));
    error.addProperty("requestId", SpecBuilders.string("""
        Correlation id echoing X-Request-Id, for cross-referencing the failure against the server log. Absent when \
        the request carried no correlation id."""));
    error.setRequired(List.of("message", "status"));
    schema.addProperty("error", error);
    return schema;
  }

  /**
   * Adds the streaming encoding to a 200 that already documents the buffered one. Negotiated by {@code Accept}
   * rather than routed, so the buffered body every existing client parses is what a request that does not ask
   * for the stream still receives (issue #7306).
   */
  private static void addNdJsonAlternative(final ApiResponses responses) {
    final MediaType ndjson = new MediaType();
    ndjson.setSchema(SpecBuilders.ref("NdJsonQueryEvent"));
    responses.get("200").getContent().addMediaType(NDJSON, ndjson);
  }

  /**
   * Declares the read-your-writes bookmark on the responses that can actually carry it, which is more than the
   * 200 and less than all of them.
   * <p>
   * It is emitted on both encodings - on the streamed one before the first row, since a header cannot be set
   * once the body has started (issue #7351) - so it is a property of the response rather than of either media
   * type. And it is emitted whatever the outcome, because the value means the same thing on a refused request:
   * what this server had applied when it answered is a valid barrier for the client's next read either way.
   * <p>
   * The boundary is <b>where the bookmark starts existing</b>, not the status code.
   * {@link AbstractServerHttpHandler#emitCommitIndexBookmarkOnResponseCommit} is registered partway through
   * {@link DatabaseAbstractHandler#execute}, once the request has been authenticated and its database
   * resolved - deliberately, since registering it earlier would hand a Raft index to a caller who has not
   * authenticated. So a failure raised before that point carries no bookmark and never can:
   * <ul>
   * <li>{@code 401} is produced by {@code handleRequest} before the request is dispatched at all;</li>
   * <li>{@code 404} on these operations means "database not found" or a stale session id, both of which are
   *     resolved before the registration.</li>
   * </ul>
   * Those two are therefore left undeclared rather than promised and not delivered - the same mismatch, only
   * pointing the other way (#7425 review). The rest - {@code 200}, {@code 413}, {@code 500}, and the
   * {@code 400} raised by the bookmark-header parsing itself - are answered from inside the request, so the
   * header rides along.
   */
  private static void addCommitIndexBookmarkHeader(final ApiResponses responses) {
    for (final Map.Entry<String, ApiResponse> entry : responses.entrySet()) {
      if (BOOKMARKLESS_STATUSES.contains(entry.getKey()))
        continue;
      // A new Header per response rather than one shared instance: aliasing them would make a later per-status
      // tweak to one silently rewrite the others (#7425 review).
      entry.getValue().addHeaderObject(COMMIT_INDEX_HEADER, SpecBuilders.stringHeader("""
          On a replicated (HA) database, the last Raft index this server had applied when it answered. Feed it \
          back as 'X-ArcadeDB-Read-After' on the next request to get read-your-writes consistency from a \
          follower. Sent on an error response too, once the request reached the database: it bookmarks what the \
          server had applied when it refused, which is still a valid barrier for the next read. Absent on a \
          standalone database, on a replicated one that has applied nothing yet, and on a failure that happens \
          before the request reaches the database at all.\
          """));
    }
  }

  /**
   * Declares the {@code arcadedb-session-partial-commit} response header of issue #8062 on every status that can
   * carry it.
   * <p>
   * Same boundary as {@link #addCommitIndexBookmarkHeader}, and for the same reason: the listener that emits it
   * is registered inside {@link DatabaseAbstractHandler#execute} once the request has been authenticated and
   * its session resolved, so the two statuses decided before that point - {@code 401}, and the {@code 404} that
   * means "database not found" or "stale session id" - can never carry it and are left undeclared rather than
   * promised. Every other status can: the header is emitted on a FAILED response as much as on a successful
   * one, which is the case it exists for, since a client consults it exactly when the request it just made
   * went wrong.
   */
  private static void addSessionPartialCommitHeader(final ApiResponses responses) {
    for (final Map.Entry<String, ApiResponse> entry : responses.entrySet()) {
      if (BOOKMARKLESS_STATUSES.contains(entry.getKey()))
        continue;
      // A new Header per response rather than one shared instance, as above (#7425 review).
      entry.getValue().addHeaderObject(SESSION_PARTIAL_COMMIT_HEADER, SpecBuilders.stringHeader("""
          Present, with the value 'true', only when this request ran inside a transaction named by \
          'arcadedb-session-id' AND that transaction published a commit while the request was executing - \
          which is what a statement carrying an explicit 'BATCH n' boundary does - or the request changed \
          the schema, which no rollback takes back. It says part of the \
          caller's transaction is already durable and cannot be rolled back, so a client that retries its \
          transaction block on a conflict must NOT replay it: the replay would apply the durable part a \
          second time. Absent on every other response, including one from a request that ran outside a \
          session.\
          """));
    }
  }

  /**
   * The {@code Accept} header that selects the streaming encoding. Declared as an explicit parameter as well as
   * a response content type because a generated client otherwise has no way to ask for it.
   */
  private static Parameter ndJsonAcceptParam() {
    final Parameter accept = SpecBuilders.headerParam("Accept", """
        Send 'application/x-ndjson' to receive the result as a stream of newline-delimited JSON events, one row \
        per line, flushed as the engine produces them instead of buffered in full server-side. Read the stream \
        as it arrives: a response write that makes no progress for 'arcadedb.server.httpStreamingWriteTimeout' \
        closes the connection, and the stream ends without its stats trailer. Anything else - including an \
        absent header - returns the buffered application/json body unchanged.""", false);
    accept.getSchema().setEnum(List.of(SpecBuilders.JSON, NDJSON));
    return accept;
  }

  private Schema<?> createErrorResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("Error response object");
    schema.addProperty("error", SpecBuilders.string("Error message. The one member every error body carries"));
    schema.addProperty("detail", SpecBuilders.string(
        "Error details, including the cause chain when there is one. Absent when there is nothing to add"));
    schema.addProperty("exception", SpecBuilders.string(
        "Exception class name, for distinguishing failure classes programmatically. Absent when the failure "
            + "was raised as a plain message rather than from an exception"));
    schema.addProperty("exceptionArgs", SpecBuilders.string(
        "Exception arguments, when the exception class carries any"));
    schema.addProperty("help", SpecBuilders.string("What to do about it, when the server can say"));
    // Both error writers in AbstractServerHttpHandler open with 'error' and guard every other member
    // (issue #7578).
    schema.setRequired(List.of("error"));
    return schema;
  }

  /**
   * What {@code GET /api/v1/server} actually answers.
   * <p>
   * Three of the four properties this used to declare - {@code status}, {@code mode} and {@code uptime} - are
   * not members {@code GetServerHandler} has ever written, so a generated client carried three fields that are
   * always null and none of the four the server does send on every answer. Found by the #7578 sweep, which is
   * what establishing the {@code required} list per schema turns up: a field cannot be declared required until
   * someone has read the handler, and reading the handler is what shows the properties are wrong.
   */
  private Schema<?> createServerInfoSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        Server information. The first four members are on every answer; which of the rest appear is decided by \
        the 'mode' query parameter.""");
    final Schema<String> user = SpecBuilders.string(
        "The authenticated caller. Null on a request that carried no principal");
    user.setNullable(true);
    schema.addProperty("user", user);
    schema.addProperty("version", SpecBuilders.string("Server version"));
    schema.addProperty("serverName", SpecBuilders.string("This server's configured name"));
    schema.addProperty("instanceId", SpecBuilders.string(
        "Instance id ('adb-' followed by a UUID) of this server, to copy into the ArcadeData support portal. "
            + "Never a credential"));
    schema.addProperty("languages", SpecBuilders.arrayOf(SpecBuilders.string("Query language name"),
        "Query languages this build can run, e.g. sql, sqlscript, cypher, gremlin"));
    schema.addProperty("metrics", SpecBuilders.freeFormObject("""
        Profiler counters, request meters, executor pools and sparse-vector index statistics. Present with \
        mode=default only. An open map: the counter set follows the build and the plugins loaded."""));
    schema.addProperty("settings", SpecBuilders.arrayOf(settingSchema(), """
        Every server setting with its current and default value. Present with mode=default only. A setting \
        marked hidden reports '*****' for both, and so does any setting whose key contains 'password'. The \
        value of arcadedb.server.defaultDatabases is '*****' for a caller other than the server administrator."""));
    schema.addProperty("ha", SpecBuilders.freeFormObject("""
        Cluster topology and per-database replication state. Present with mode=cluster only, and only when \
        this server runs an HA implementation. The per-database rows are scoped to the caller's authorized \
        databases; the topology members are not.

        Its 'securityRefresh' member says whether the replicated group changes THIS node received have been \
        enforced here, not merely received: entriesApplied, refreshesRequested, refreshesCoalesced, \
        sweepsCompleted, sweepsFailed, databasesRefreshed, databaseRefreshFailures, and the epoch-millisecond \
        lastEntryAppliedAt / lastSweepAt. entriesApplied rising while sweepsCompleted does not is a node \
        enforcing permissions it has already been told to replace; the same numbers are scrapable as the \
        arcadedb.ha.security.* meters."""));
    schema.addProperty("ports", SpecBuilders.mapOf(SpecBuilders.integer("Bound TCP port"), """
        The client-facing listeners of the active plugins other than HTTP, by service name (for example 'gremlin'), \
        with the port each one is bound to. Present with mode=cluster only, empty when no plugin listens. A remote \
        client that must reach such a listener reads it here instead of assuming the protocol's default port \
        (issue #8578). Service names are unique: a second plugin advertising a name already taken is ignored."""));
    schema.setRequired(List.of("user", "version", "serverName", "languages"));
    return schema;
  }

  /** One row of the {@code settings} array. */
  private Schema<?> settingSchema() {
    final Schema<Object> schema = SpecBuilders.object("One server setting");
    schema.addProperty("key", SpecBuilders.string("Setting key, e.g. 'arcadedb.server.httpQueryMaxResultRows'"));
    schema.addProperty("value", SpecBuilders.anyValue(
        "Current value, or '*****' when the setting is hidden or its key names a password"));
    schema.addProperty("description", SpecBuilders.string("What the setting does"));
    schema.addProperty("overridden", SpecBuilders.bool(
        "True when this server's context overrides the default rather than inheriting it"));
    schema.addProperty("default", SpecBuilders.anyValue("Default value, masked the same way as 'value'"));
    schema.setRequired(List.of("key", "value", "description", "overridden", "default"));
    return schema;
  }

  private Schema<?> createDatabaseListSchema() {
    final Schema<Object> schema = SpecBuilders.object("Database list response");
    // 'version' and 'user' are written by GetDatabasesHandler in the same expression as 'result' and were
    // documented nowhere, so a generated client could not read them at all (issue #7578 sweep).
    schema.addProperty("version", SpecBuilders.string("Server version"));
    schema.addProperty("user", SpecBuilders.string("The authenticated caller"));
    schema.addProperty("result", SpecBuilders.arrayOf(SpecBuilders.string("Database name"), """
        The databases this caller is authorized on, not every database installed. A database the caller cannot \
        see is indistinguishable here from one that does not exist."""));
    schema.setRequired(List.of("version", "user", "result"));
    return schema;
  }

  private Schema<?> createDatabaseExistsSchema() {
    final Schema<Object> schema = SpecBuilders.object("Database existence check result");
    schema.addProperty("result", SpecBuilders.bool("""
        True when the database exists and is among the authenticated user's authorized databases. \
        False both when the database does not exist and when it exists but the caller is not \
        authorized to see it, since the response does not distinguish the two cases."""));
    schema.setRequired(List.of("result"));
    return schema;
  }

  /**
   * The payload of a bulk load (issue #7570). All three media types used to be declared as a bare {@code string}, so
   * none of the five control keys appeared anywhere in the contract and every client in every language had to
   * reverse-engineer the encoding - while the gRPC sibling {@code GraphBatchRecord} had been schematized since it
   * shipped.
   * <p>
   * The JSON line encodings name the line schema rather than a string, which is the same convention this spec
   * already uses for its NDJSON <em>responses</em> ({@code NdJsonQueryEvent}, {@code NdJsonBatchEvent}): OpenAPI 3.0
   * cannot say "newline-delimited instances of this schema" for a body, so the media-type schema is the schema of one
   * line and the description carries the line orientation.
   */
  private RequestBody createBatchRequestBody() {
    final RequestBody body = new RequestBody();
    body.setDescription("""
        Vertices first, then edges. JSONL sends one JSON record per line; CSV sends a header row \
        followed by data rows. Vertices may declare a temporary '@id' that edges reference through \
        '@from' and '@to', or be referenced by position when refMode=ordinal. Edges may also \
        reference existing RIDs in #bucket:position form.

        The JSON schema below describes ONE LINE: the body is a sequence of them separated by newlines, not a JSON \
        array, and a line that is an array is refused as such.

        Properties sit FLAT beside the control keys - {"@type":"vertex","@class":"Person","name":"Alice"} - and are \
        NOT nested under a 'properties' object. The '@' prefix is reserved: a key starting with '@' that is not one \
        of @type, @class, @id, @from or @to is refused with a 400 naming the line, and so is a 'properties' key \
        carrying an object, because both can only ever be a misread of this encoding.

        JSON has no number for NaN and the infinities, and a bare NaN or Infinity token is read as the STRING of that \
        name. A non-finite DOUBLE or FLOAT property is sent as {"$double": "NaN"}, {"$double": "PosInfinity"}, \
        {"$double": "NegInfinity"} or the same under "$float", alone or as an item of a list or an object, the markers \
        the command parameters take. A marker that does not decode is refused with a 400 naming the line.

        The control keys and the '@type' values are matched case-sensitively: '@Type' is not '@type' and is refused \
        as an unknown control key, and 'Vertex' is not 'vertex'. Only the CSV boolean literals 'true' and 'false' \
        are matched ignoring case.

        A control key the encoding DOES understand, carrying a value on the kind of line that cannot use it, is \
        refused the same way: '@id' on an edge line, '@from' or '@to' on a vertex line. It used to be dropped in \
        silence, so a client that models both line shapes with one struct - which the gRPC sibling \
        GraphBatchRecord invites, since it carries temp_id for both kinds - got a load that looked clean. A key \
        carrying nothing is still accepted, so JSON null and the empty string are ignored and a single CSV header \
        naming all five control columns across both sections keeps working, as long as the inapplicable columns \
        are left empty.

        A temporary id is resolved only within the request that declared it, and only if the vertex appeared \
        earlier in the same payload: a vertex loaded by an EARLIER request has to be referenced by RID \
        (#bucket:position). Under refMode=ordinal, use 'ordinalBase' to keep one position counter across a load \
        split into several requests.""");
    body.setRequired(true);

    final Content content = new Content();
    for (final String jsonLineMediaType : List.of(NDJSON, "application/jsonl")) {
      final MediaType jsonl = new MediaType();
      jsonl.setSchema(SpecBuilders.ref("BatchLine"));
      jsonl.setExample("""
          {"@type":"vertex","@class":"Person","@id":"p1","name":"Alice"}
          {"@type":"vertex","@class":"Person","@id":"p2","name":"Bob"}
          {"@type":"edge","@class":"Knows","@from":"p1","@to":"p2","since":2020}""");
      content.addMediaType(jsonLineMediaType, jsonl);
    }

    final MediaType csv = new MediaType();
    csv.setSchema(new Schema<>().type("string").description("""
        A header row naming the columns, then one data row per record. The control keys are column names: @type and \
        @class are required, @id names a vertex's temporary id, and @from and @to name an edge's endpoints. Every \
        other column is a property, and the '@' prefix is reserved there too - an unrecognised '@' column is refused \
        with a 400, and a control column carrying a value the row's kind cannot use - '@id' on an edge row, '@from' \
        or '@to' on a vertex row - is refused too, while an EMPTY one is ignored, so one header naming all five \
        across both sections keeps working. A '---' row separates the vertex section from the edge section, and a \
        new header row follows it. \
        Values are typed by inspection: 'true'/'false' become booleans, numeric text becomes a number, an empty \
        field sets no property at all. Quoting follows RFC 4180, single-line fields only."""));
    csv.setExample("""
        @type,@class,@id,name
        vertex,Person,p1,Alice
        vertex,Person,p2,Bob
        ---
        @type,@class,@from,@to,since
        edge,Knows,p1,p2,2020""");
    content.addMediaType("text/csv", csv);

    body.setContent(content);
    return body;
  }

  /**
   * One line of the JSON batch encoding: a vertex or an edge, told apart by {@code @type}. The discriminator maps the
   * short spellings as well, because the parsers accept {@code v} and {@code e} and a generated client that only knew
   * the long ones would reject its own valid payloads.
   */
  private Schema<?> createBatchLineSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        One line of the JSON batch encoding. Vertices must appear before the edges that reference them.""");
    schema.setType(null);
    schema.setOneOf(List.of(SpecBuilders.ref("BatchVertexLine"), SpecBuilders.ref("BatchEdgeLine")));

    final Discriminator discriminator = new Discriminator();
    discriminator.setPropertyName("@type");
    discriminator.mapping("vertex", "#/components/schemas/BatchVertexLine");
    discriminator.mapping("v", "#/components/schemas/BatchVertexLine");
    discriminator.mapping("edge", "#/components/schemas/BatchEdgeLine");
    discriminator.mapping("e", "#/components/schemas/BatchEdgeLine");
    schema.setDiscriminator(discriminator);
    return schema;
  }

  private Schema<?> createBatchVertexLineSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        A vertex line. Its properties are the keys of this same object, flat beside the control keys below - they are \
        NOT nested under a 'properties' key, and sending one carrying an object is refused with a 400. '@from' and \
        '@to' name an edge's endpoints and a vertex has none: carrying either here is refused with a 400 naming the \
        line, not dropped.""");
    schema.addProperty("@type", SpecBuilders.string("Discriminator. 'v' is accepted as a synonym of 'vertex'")
        ._enum(List.of("vertex", "v")));
    schema.addProperty("@class", SpecBuilders.string("""
        Vertex type to create the record in. The type must already exist: a bulk load creates records, never \
        types."""));
    schema.addProperty("@id", SpecBuilders.string("""
        Temporary id, resolved only against the edges of THIS request. Optional - a vertex needs one only if an edge \
        in the same payload references it, and one that declares none is counted in 'verticesWithoutId'. Ignored \
        under refMode=ordinal, where an edge names a vertex by its 0-based position instead."""));
    // A vertex has no endpoints, so '@from'/'@to' on this line is a misplacement rather than data, and it is refused
    // rather than dropped in silence (issue #7574). Declared here as well as refused, so a generated client can
    // reject it locally instead of discovering it as a 400.
    schema.setRequired(List.of("@type", "@class"));
    addFlatPropertyPolicy(schema);
    return schema;
  }

  private Schema<?> createBatchEdgeLineSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        An edge line. Its properties are the keys of this same object, flat beside the control keys below - they are \
        NOT nested under a 'properties' key, and sending one carrying an object is refused with a 400. '@id' is a \
        vertex's temporary id and an edge is never referenced by one: carrying it here is refused with a 400 naming \
        the line, not dropped.""");
    schema.addProperty("@type", SpecBuilders.string("Discriminator. 'e' is accepted as a synonym of 'edge'")
        ._enum(List.of("edge", "e")));
    schema.addProperty("@class", SpecBuilders.string("""
        Edge type to create the record in. The type must already exist: a bulk load creates records, never \
        types."""));
    schema.addProperty("@from", SpecBuilders.string("""
        Source vertex. Under refMode=id (the default) this is the '@id' a vertex declared EARLIER IN THIS PAYLOAD, \
        or an existing RID in #bucket:position form; each request resolves only the ids of its own payload. Under \
        refMode=ordinal it is the vertex's 0-based position, offset by 'ordinalBase'."""));
    schema.addProperty("@to", SpecBuilders.string("Destination vertex, named the same way as '@from'"));
    // An edge is identified by its endpoints and is never referenced by a temporary id, so '@id' on this line is a
    // misplacement rather than data, and it is refused rather than dropped in silence (issue #7574).
    schema.setRequired(List.of("@type", "@class", "@from", "@to"));
    addFlatPropertyPolicy(schema);
    return schema;
  }

  /**
   * Declares that any other key of the line is a property. This is what makes the encoding schemaless, and it is also
   * what made the reserved-key refusals necessary: without a rule, a control key the loader does not understand is
   * indistinguishable from a property whose name happens to start with '@' (issue #7570).
   */
  private void addFlatPropertyPolicy(final Schema<Object> schema) {
    schema.setAdditionalProperties(SpecBuilders.object("""
        One property of the record, keyed by its name. Any JSON scalar, array or nested object; a nested object is \
        stored as an embedded document. The name may not start with '@' - that prefix is reserved for the control \
        keys - and a property named 'properties' may not carry an object, because that is the nested-form misreading \
        rather than data.""").type(null));
  }

  private Schema<?> createBatchResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("Result of a bulk load");
    schema.addProperty("verticesCreated", SpecBuilders.integer("Vertices created"));
    schema.addProperty("edgesCreated", SpecBuilders.integer("Edges created"));
    schema.addProperty("elapsedMs", SpecBuilders.integer("Elapsed time in milliseconds"));
    addLoadAccounting(schema);
    schema.addProperty("idMapping", SpecBuilders.mapOf(SpecBuilders.string("RID, in #bucket:position form"),
        "Temporary id to RID mapping, present only when temporary ids were used and the mapping was small enough to echo"));
    schema.addProperty("idMappingOmitted", SpecBuilders.bool(
        "True when the mapping was too large to return"));
    schema.addProperty("idMappingSize", SpecBuilders.integer(
        "Number of entries in the omitted mapping"));
    // The three counters plus the three accounting numbers addLoadAccounting contributes are written on every
    // successful load; everything about the id mapping is conditional on the load having used temporary ids
    // (issue #7578).
    schema.setRequired(List.of("verticesCreated", "edgesCreated", "elapsedMs", "bytesRead", "linesRead",
        "linesSkipped"));
    return schema;
  }

  /**
   * The {@code Accept} header that selects the streaming batch encoding (issue #7311). Declared as an explicit
   * parameter as well as a response content type because a generated client otherwise has no way to ask for it.
   */
  private static Parameter batchNdJsonAcceptParam() {
    final Parameter accept = SpecBuilders.headerParam("Accept", """
        Send 'application/x-ndjson' to receive per-chunk acknowledgements while the request body is still being \
        uploaded, instead of one object after the whole load. Anything else - including an absent header - \
        returns the buffered application/json body unchanged.""", false);
    accept.getSchema().setEnum(List.of(SpecBuilders.JSON, NDJSON));
    return accept;
  }

  /**
   * One line of the streaming batch encoding (issue #7311). Same self-delimiting discipline as the streaming
   * query: exactly one key per line naming the event, and a stream that ends with neither {@code summary} nor
   * {@code error} is one that did not arrive whole.
   */
  private Schema<?> createNdJsonBatchEventSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        One line of a streamed bulk load. Exactly one of 'progress', 'summary' or 'error' is present.""");

    final Schema<Object> progress = SpecBuilders.object("""
        A chunk acknowledgement, written while the request body is still being read. Emitted at every vertex \
        commit and every 'commitEvery' edges. The counters are records ATTEMPTED, the same upper bound on what \
        is durable that the partial-commit counters carry: vertices are committed at each flush, while edges are \
        buffered and written when the load ends.""");
    progress.addProperty("phase", SpecBuilders.string("'vertices' or 'edges'"));
    progress.addProperty("verticesCreated", SpecBuilders.integer("Vertices attempted so far"));
    progress.addProperty("edgesCreated", SpecBuilders.integer("Edges attempted so far"));
    progress.addProperty("idMapping", SpecBuilders.mapOf(SpecBuilders.string("RID, in #bucket:position form"), """
        Temporary id to RID mapping of the vertices this chunk resolved, and only of those: the mapping is \
        handed back one committed chunk at a time so neither end ever holds the whole load's worth of it \
        (issue #7353). Concatenate the 'idMapping' of every line, in order, to obtain what the buffered \
        encoding returns in one object, and check the total against 'idMappingSize' on the terminal line. \
        Absent on an edge-phase acknowledgement, on a chunk whose vertices declared no @id under \
        refMode=tempId, and when the request sent idMapping=false."""));
    addLoadAccounting(progress);
    schema.addProperty("progress", progress);

    final Schema<Object> summary = SpecBuilders.object("""
        Terminal line of a successful load: the same object the buffered application/json response carries, \
        plus 'commitIndex' on a replicated database - the read-your-writes bookmark, which cannot be a response \
        header here because the response has already started when its value becomes known.""");
    summary.addProperty("commitIndex", SpecBuilders.integer(
        "Last applied Raft index, the value the X-ArcadeDB-Commit-Index header carries on the buffered encoding"));
    summary.addProperty("idMappingStreamed", SpecBuilders.bool("""
        Always true on this encoding when the load resolved any temporary id: the mapping travelled in the \
        'idMapping' of the progress lines rather than in this object, so 'idMapping' here is only whatever the \
        last chunk resolved after the final acknowledgement - usually nothing. 'idMappingOmitted' is never sent \
        on this encoding: the size cap it reports exists because the buffered encoding has to build the whole \
        mapping before it can send anything, which streaming removes (issue #7353)."""));
    summary.addProperty("idMappingSize", SpecBuilders.integer("""
        Total number of temporary ids the load resolved. Check the number of mapping entries received across \
        all the lines against it: a mapping that arrives in pieces can lose one to a truncated response \
        without any single piece looking wrong."""));
    schema.addProperty("summary", summary);

    final Schema<Object> error = SpecBuilders.object("""
        Terminal line of a failed load: the same object the buffered encoding carries, plus the 'status' it \
        would have been sent under. The status line cannot be taken back once the stream has started, so the \
        status travels in band.""");
    error.addProperty("status", SpecBuilders.integer("""
        HTTP status the buffered encoding would have used for the same failure - 400 or 408 for a malformed or \
        truncated body, and for an engine failure raised after the stream started the status the standard error \
        mapping gives it: 409 for a duplicated key, 503 for a retryable conflict, 413 for a body past \
        arcadedb.server.httpBodyContentMaxSize, 403, 404, 500 (issue #7396)."""));
    error.addProperty("exceptionArgs", SpecBuilders.string("""
        Structured arguments of the failure, as the buffered error body carries them: present only for a failure \
        that has any, e.g. 'index|keys|rid' for a duplicated key."""));
    error.addProperty(STREAMED_RETRY_AFTER, streamedRetryAfterSchema());
    // Carried on a FAILED load too, and not by accident: a batch is not atomic, so a load that failed
    // mid-stream still committed the chunks before the failure, and a READ_YOUR_WRITES client has to be able
    // to read them back. That is the same rule the buffered encoding follows by emitting the header on its
    // 400/408 answers (issue #5862), and a client generated from a document that declared the bookmark only
    // on 'summary' would not know to look for it where it matters most.
    error.addProperty("commitIndex", SpecBuilders.integer(
        "Last applied Raft index, present on a replicated database. On a failed load it bookmarks the chunks "
            + "that were committed before the failure"));
    schema.addProperty("error", error);
    return schema;
  }

  /**
   * The {@code retryAfter} member of a streamed error line (issue #8899): the back-off the buffered encoding sends as
   * a {@code Retry-After} header, which a response that has already started can no longer carry. Declared once for
   * both streams so the query and the batch line cannot describe it differently.
   */
  private static Schema<?> streamedRetryAfterSchema() {
    return SpecBuilders.integer("""
        Seconds to wait before retrying, the value the buffered encoding sends as a Retry-After header for the same \
        failure: present only for a refusal that carries one - 503 when the node cannot execute the request yet \
        (e.g. a snapshot install), 409 when an identical request is still in flight. A header cannot be added \
        once the stream has started, so the back-off travels in band (issue #8899).""");
  }

  private Schema<?> createBatchErrorSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        Failed bulk load. Carries how much of the payload was attempted, because a batch is not \
        atomic and the caller has to reconcile before retrying.""");
    schema.addProperty("error", SpecBuilders.string("""
        Why the load failed. Carries the offending location, such as a line number or a temporary id, \
        because a batch failure echoes client input rather than engine internals."""));
    schema.addProperty("exception", SpecBuilders.string("""
        Exception class name, for distinguishing failure classes programmatically. On the 400 it is always \
        present; on the 408 it is absent when nothing threw - a body that simply ended before its announced \
        length, or a malformed record that turned out to be a cut upload. Key on the status for that \
        distinction, not on this member."""));
    schema.addProperty("requestId", SpecBuilders.string("""
        Correlation id echoing X-Request-Id, for cross-referencing the failure against the server \
        log. Absent when the request carried no correlation id."""));
    schema.addProperty("verticesCreated", SpecBuilders.integer("""
        Vertices attempted before the failure. An upper bound on what is durable: records handled \
        since the last commit boundary were rolled back."""));
    schema.addProperty("edgesCreated", SpecBuilders.integer("""
        Edges attempted before the failure, with the same upper-bound caveat as \
        'verticesCreated'."""));
    schema.addProperty("partialCommit", SpecBuilders.bool("""
        True when earlier chunks are durably committed. Retrying the whole payload then duplicates \
        the already-committed vertices, because temporary ids are not keys."""));
    addLoadAccounting(schema);
    // Every batch failure reports what it had attempted - that is the whole point of this shape - so the four
    // below plus the three accounting numbers are unconditional.
    //
    // 'exception' is NOT among them, and that is the correction the code review caught on PR #7749: it is
    // unconditional on the 400, but this schema is bound to the 408 as well, and two of the three paths that
    // answer 408 have no exception to name - a body that simply ended before its announced length, and a
    // malformed record that turned out to be a cut upload rather than a bad line. partialPayloadResponse writes
    // the member only when there is a class to write, so requiring it here would have been the very lie #7578
    // exists to remove, in the direction #7578 warns about. 'requestId' is echoed only when the request carried
    // a correlation id.
    schema.setRequired(List.of("error", "verticesCreated", "edgesCreated", "partialCommit",
        "bytesRead", "linesRead", "linesSkipped"));
    return schema;
  }

  /**
   * What the load did with the payload, on the successful answer and the failing ones alike: a client reconciling a
   * partial load needs them exactly where it needs the counts.
   */
  private void addLoadAccounting(final Schema<Object> schema) {
    schema.addProperty("bytesRead", SpecBuilders.integer("""
        Bytes of the upload the server consumed, so a client can verify its whole file arrived - and, on a \
        truncated load, how far the server got. Never more than the client sent."""));
    schema.addProperty("linesRead", SpecBuilders.integer(
        "Lines the parser read, so 'linesRead' minus 'linesSkipped' can be checked against the records created"));
    schema.addProperty("linesSkipped", SpecBuilders.integer(
        "Lines that carried no record: blank lines, plus CSV headers and '---' separators"));
    schema.addProperty("verticesWithoutId", SpecBuilders.integer("""
        Vertices created without an '@id' under refMode=id. They are loaded and durable, but no edge can \
        reference them. Absent when zero."""));
  }

  private Schema<?> createProgressResponseSchema() {
    final Schema<Object> operation = SpecBuilders.object("One in-progress operation");
    operation.addProperty("id", SpecBuilders.integer("Operation identifier"));
    operation.addProperty("database", SpecBuilders.string("Database the operation runs on"));
    operation.addProperty("operation", SpecBuilders.string("Operation name, for example CHECK DATABASE"));
    operation.addProperty("stepName", SpecBuilders.string("Current step name"));
    operation.addProperty("stepIndex", SpecBuilders.integer("Current step, 0-based"));
    operation.addProperty("totalSteps", SpecBuilders.integer("Total number of steps"));
    operation.addProperty("done", SpecBuilders.integer("Units completed in the current step"));
    operation.addProperty("total", SpecBuilders.integer("Units in the current step, -1 when unknown"));
    operation.addProperty("percentage", SpecBuilders.integer(
        "Completion percentage of the current step, -1 when the total is unknown"));
    operation.addProperty("startedOn", SpecBuilders.integer("Start time as epoch milliseconds"));
    operation.addProperty("elapsedMs", SpecBuilders.integer("Elapsed time in milliseconds"));

    // Each row is built from one ProgressTracker snapshot with no conditional member, so a row that is
    // present is present whole (issue #7578).
    operation.setRequired(List.of("id", "database", "operation", "stepName", "stepIndex", "totalSteps", "done",
        "total", "percentage", "startedOn", "elapsedMs"));

    final Schema<Object> schema = SpecBuilders.object("In-progress maintenance operations");
    schema.addProperty("result", SpecBuilders.arrayOf(operation,
        "In-progress operations. Empty when nothing is running"));
    schema.setRequired(List.of("result"));
    return schema;
  }
}
