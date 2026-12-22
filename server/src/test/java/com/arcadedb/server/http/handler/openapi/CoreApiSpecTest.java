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
import com.arcadedb.server.http.HttpSessionManager;
import com.arcadedb.server.http.handler.DatabaseAbstractHandler;
import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.Paths;
import io.swagger.v3.oas.models.headers.Header;
import io.swagger.v3.oas.models.media.MediaType;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.parameters.Parameter;
import io.swagger.v3.oas.models.parameters.RequestBody;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class CoreApiSpecTest {
  private final OpenAPI openAPI = new OpenAPI();

  @BeforeEach
  void contribute() {
    openAPI.setPaths(new Paths());
    openAPI.setComponents(new Components());
    new CoreApiSpec().contribute(openAPI);
  }

  @Test
  void batchDeclaresStreamingBodyMediaTypes() {
    final Operation post = openAPI.getPaths().get("/api/v1/batch/{database}").getPost();
    assertThat(post.getOperationId()).isEqualTo("executeBatch");
    assertThat(post.getTags()).containsExactly("Batch");
    assertThat(post.getRequestBody().getContent().keySet())
        .as("the body is streamed JSONL or CSV and is never parsed as JSON")
        .containsExactlyInAnyOrder("application/x-ndjson", "application/jsonl", "text/csv");
  }

  @Test
  void batchDeclaresTheDocumentedQueryParameters() {
    final Operation post = openAPI.getPaths().get("/api/v1/batch/{database}").getPost();
    assertThat(post.getParameters().stream().map(Parameter::getName).toList())
        .contains("database", "batchSize", "refMode", "commitEvery", "vertexBatchSize",
            "expectedRecords", "ordinalBase", "idMapping", "lightEdges", "wal", "parallelFlush",
            "preAllocateEdgeChunks", "edgeListInitialSize", "bidirectional", "expectedEdgeCount",
            "commitRetries", "commitRetryDelayMs", "expectedVertexCount");
  }

  /** Issue #7682: the load honours arcadedb-session-id, and says what it does and does not do with it. */
  @Test
  void batchDeclaresTheSessionHeaderAndThatTheLoadDoesNotJoinTheTransaction() {
    final Operation post = openAPI.getPaths().get("/api/v1/batch/{database}").getPost();
    final Parameter session = post.getParameters().stream()
        .filter(p -> HttpSessionManager.ARCADEDB_SESSION_ID.equals(p.getName())).findFirst().orElse(null);
    assertThat(session).as("the batch operation must declare the session header it now honours").isNotNull();
    assertThat(session.getIn()).isEqualTo("header");
    assertThat(session.getRequired()).isFalse();
    assertThat(session.getDescription()).contains("404").contains("does NOT put the loaded records in that transaction");

    assertThat(post.getResponses().get("200").getHeaders()).containsKey(HttpSessionManager.ARCADEDB_SESSION_ID);
    assertThat(post.getResponses().get("404").getDescription()).contains("arcadedb-session-id");
  }

  @Test
  void batchDeclaresTruncationTimeout() {
    final Operation post = openAPI.getPaths().get("/api/v1/batch/{database}").getPost();
    assertThat(post.getResponses().keySet())
        .as("a body that ends early is answered 408 with the partial-commit counts, never 200")
        .contains("200", "400", "408");
  }

  @Test
  void batchResponseCarriesTheCountsAndIdMapping() {
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("BatchResponse");
    assertThat(schema.getProperties().keySet()).containsExactlyInAnyOrder(
        "verticesCreated", "edgesCreated", "elapsedMs",
        "bytesRead", "linesRead", "linesSkipped", "verticesWithoutId",
        "idMapping", "idMappingOmitted", "idMappingSize");
  }

  @Test
  void batchFailuresCarryThePartialCommitCountsNotTheGenericError() {
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("BatchError");
    assertThat(schema.getProperties().keySet()).containsExactlyInAnyOrder(
        "error", "exception", "requestId", "verticesCreated", "edgesCreated", "partialCommit",
        "bytesRead", "linesRead", "linesSkipped", "verticesWithoutId");

    final Operation post = openAPI.getPaths().get("/api/v1/batch/{database}").getPost();
    for (final String code : List.of("400", "408")) {
      assertThat(post.getResponses().get(code).getContent().get("application/json")
          .getSchema().get$ref())
          .as("a client cannot reconcile after a failed load without these counts, so %s "
              + "must not point at the generic error body", code)
          .isEqualTo("#/components/schemas/BatchError");
    }
  }

  @Test
  void progressResponseMatchesOperationProgressJson() {
    final Operation get = openAPI.getPaths().get("/api/v1/progress/{database}").getGet();
    assertThat(get.getOperationId()).isEqualTo("getOperationProgress");

    final Schema<?> entry = openAPI.getComponents().getSchemas().get("ProgressResponse");
    assertThat(entry.getProperties()).containsKey("result");
    final Schema<?> item = entry.getProperties().get("result").getItems();
    assertThat(item.getProperties().keySet()).containsExactlyInAnyOrder(
        "id", "database", "operation", "stepName", "stepIndex", "totalSteps",
        "done", "total", "percentage", "startedOn", "elapsedMs");
  }

  @Test
  void existingOperationIdsAreUnchanged() {
    assertThat(openAPI.getPaths().get("/api/v1/query/{database}").getPost().getOperationId())
        .isEqualTo("executeQueryPost");
    assertThat(openAPI.getPaths().get("/api/v1/server").getGet().getOperationId())
        .isEqualTo("getServerInfo");
  }

  @Test
  void checkDatabaseExistsDeclaresOnlyTheStatusCodesTheHandlerCanReturn() {
    final Operation get = openAPI.getPaths().get("/api/v1/exists/{database}").getGet();
    assertThat(get.getOperationId()).isEqualTo("checkDatabaseExists");

    assertThat(get.getResponses().keySet())
        .as("the handler returns 200 always, and 400 only when the database parameter is missing; "
            + "it never returns 404")
        .containsExactlyInAnyOrder("200", "400", "401", "500");

    final Schema<?> okSchema = get.getResponses().get("200").getContent().get("application/json").getSchema();
    assertThat(okSchema.get$ref())
        .as("a client needs a typed boolean to read the result, not just the status code")
        .isEqualTo("#/components/schemas/DatabaseExists");

    final Schema<?> databaseExists = openAPI.getComponents().getSchemas().get("DatabaseExists");
    assertThat(databaseExists.getProperties().keySet()).containsExactly("result");
  }

  @Test
  void backupArchivePathIsDeclared() {
    final PathItem item = openAPI.getPaths().get("/api/v1/server/backups/{database}/{archive}");
    assertThat(item).isNotNull();
    assertThat(item.getGet().getOperationId()).isEqualTo("downloadBackupArchive");
    assertThat(item.getDelete().getOperationId()).isEqualTo("deleteBackupArchive");

    for (final Operation operation : List.of(item.getGet(), item.getDelete()))
      assertThat(operation.getParameters().stream().filter(p -> "path".equals(p.getIn())).map(Parameter::getName))
          .containsExactly("database", "archive");

    final Operation get = item.getGet();
    assertThat(get.getParameters().stream().filter(p -> "header".equals(p.getIn())).map(Parameter::getName))
        .containsExactlyInAnyOrder("Range", "If-Range");
    assertThat(get.getResponses().keySet()).containsExactlyInAnyOrder("200", "206", "401", "403", "404", "416", "500");

    for (final String code : List.of("200", "206")) {
      final Schema<?> body = get.getResponses().get(code).getContent().get("application/zip").getSchema();
      assertThat(body.getType()).isEqualTo("string");
      assertThat(body.getFormat()).isEqualTo("binary");
    }
    assertThat(get.getResponses().get("200").getHeaders().keySet())
        .containsExactlyInAnyOrder("ETag", "Accept-Ranges", "Content-Disposition");
    assertThat(get.getResponses().get("206").getHeaders().keySet())
        .containsExactlyInAnyOrder("ETag", "Accept-Ranges", "Content-Disposition", "Content-Range");
    assertThat(get.getResponses().get("416").getHeaders().keySet()).containsExactly("Content-Range");
    assertThat(get.getResponses().get("200").getHeaders().get("ETag").getDescription()).contains("only when");
    assertThat(get.getResponses().get("416").getContent().keySet()).containsExactly("application/json");

    final Operation delete = item.getDelete();
    assertThat(delete.getResponses().keySet()).containsExactlyInAnyOrder("200", "401", "403", "404", "500");
    assertThat(delete.getResponses().get("200").getContent().get("application/json").getSchema().get$ref())
        .isEqualTo("#/components/schemas/ServerCommandResponse");
  }

  @Test
  void checkHealthNeverDeclaresA200() {
    final Operation get = openAPI.getPaths().get("/api/v1/health").getGet();
    assertThat(get.getOperationId()).isEqualTo("checkHealth");
    assertThat(get.getResponses().keySet())
        .as("GetHealthHandler.execute returns 204, or 503 when ServerControlPlane.isLive() fails "
            + "liveness for an escalated HA crash loop (issue #7622)")
        .containsExactlyInAnyOrder("204", "503");
  }

  @Test
  void checkReadyNeverDeclaresA200() {
    final Operation get = openAPI.getPaths().get("/api/v1/ready").getGet();
    assertThat(get.getOperationId()).isEqualTo("checkReady");
    assertThat(get.getResponses().keySet())
        .as("GetReadyHandler.execute only ever returns 204 or 503")
        .containsExactlyInAnyOrder("204", "503");
  }

  /**
   * Issue #8133: HEAD must be documented for both probes, alongside GET, with the same public
   * (unauthenticated) access and the same set of possible status codes.
   */
  @Test
  void healthAndReadyAlsoDocumentHead() {
    final Operation healthHead = openAPI.getPaths().get("/api/v1/health").getHead();
    assertThat(healthHead.getOperationId()).isEqualTo("checkHealthHead");
    assertThat(healthHead.getSecurity()).as("HEAD must stay public like GET").isEmpty();
    assertThat(healthHead.getResponses().keySet()).containsExactlyInAnyOrder("204", "503");

    final Operation readyHead = openAPI.getPaths().get("/api/v1/ready").getHead();
    assertThat(readyHead.getOperationId()).isEqualTo("checkReadyHead");
    assertThat(readyHead.getSecurity()).as("HEAD must stay public like GET").isEmpty();
    assertThat(readyHead.getResponses().keySet()).containsExactlyInAnyOrder("204", "503");
  }

  @Test
  void beginDeclaresTheSessionIdResponseHeader() {
    final Operation post = openAPI.getPaths().get("/api/v1/begin/{database}").getPost();

    assertThat(post.getResponses().get("204").getHeaders())
        .as("a client that cannot read the session id cannot use the transaction it just opened")
        .containsKey("arcadedb-session-id");
  }

  @Test
  void beginDeclaresTheOptionalIsolationLevelBody() {
    // Issue #10295: PostBeginHandler reads 'isolationLevel' from an optional JSON body, so a client generated from the
    // spec could not open a transaction at a chosen isolation level while the spec declared no body at all
    final Operation post = openAPI.getPaths().get("/api/v1/begin/{database}").getPost();
    final RequestBody body = post.getRequestBody();

    assertThat(body).as("begin accepts an optional JSON body").isNotNull();
    assertThat(body.getRequired()).as("a begin with no body opens a transaction at the default isolation").isFalse();
    assertThat(body.getContent().get("application/json").getSchema().get$ref())
        .isEqualTo("#/components/schemas/BeginRequest");

    final Schema<?> schema = openAPI.getComponents().getSchemas().get("BeginRequest");
    assertThat(schema).as("the BeginRequest component is registered").isNotNull();
    assertThat(schema.getRequired()).as("isolationLevel is optional").isNullOrEmpty();

    final Schema<?> isolationLevel = schema.getProperties().get("isolationLevel");
    assertThat(isolationLevel).isNotNull();
    assertThat(isolationLevel.getType()).isEqualTo("string");
    assertThat(isolationLevel.getEnum().stream().map(String::valueOf).toList())
        .as("the accepted values are exactly the engine enum the handler resolves the value against")
        .containsExactlyElementsOf(Arrays.stream(Database.TRANSACTION_ISOLATION_LEVEL.values()).map(Enum::name).toList());
  }

  @Test
  void beginDocumentsThatAnUnknownIsolationLevelAnswers400() {
    final Operation post = openAPI.getPaths().get("/api/v1/begin/{database}").getPost();

    assertThat(post.getResponses().get("400").getDescription()).contains("isolationLevel");
  }

  @Test
  void commitAndRollbackDoNotDeclareARequestBody() {
    // The 400 wording and the body are begin's own: commit and rollback share createTransactionResponses()
    for (final String path : List.of("/api/v1/commit/{database}", "/api/v1/rollback/{database}")) {
      final Operation post = openAPI.getPaths().get(path).getPost();
      assertThat(post.getRequestBody()).as(path).isNull();
      assertThat(post.getResponses().get("400").getDescription()).as(path).doesNotContain("isolationLevel");
    }
  }

  @Test
  void beginDeclaresTheSessionIdRequestHeaderAsOptional() {
    final Operation post = openAPI.getPaths().get("/api/v1/begin/{database}").getPost();
    final Parameter header = post.getParameters().stream()
        .filter(p -> "arcadedb-session-id".equals(p.getName()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no session header declared on /api/v1/begin/{database}"));

    assertThat(header.getIn())
        .as("PostBeginHandler reads the session id from a request header, not a query parameter")
        .isEqualTo("header");
    assertThat(header.getRequired())
        .as("a client cannot otherwise know what triggers the 409: supplying an id that still "
            + "resolves is what triggers it, not omitting the header")
        .isFalse();
  }

  @Test
  void commitAndRollbackDeclareTheSessionIdRequestHeader() {
    for (final String path : List.of("/api/v1/commit/{database}", "/api/v1/rollback/{database}")) {
      final Operation post = openAPI.getPaths().get(path).getPost();
      final Parameter header = post.getParameters().stream()
          .filter(p -> "arcadedb-session-id".equals(p.getName()))
          .findFirst()
          .orElseThrow(() -> new AssertionError("no session header declared on " + path));

      assertThat(header.getIn())
          .as("the session id travels as a header on " + path)
          .isEqualTo("header");
    }
  }

  @Test
  void queryAndCommandAcceptAnOptionalSessionIdHeader() {
    for (final String path : List.of("/api/v1/query/{database}", "/api/v1/command/{database}")) {
      final Operation post = openAPI.getPaths().get(path).getPost();
      final Parameter header = post.getParameters().stream()
          .filter(p -> "arcadedb-session-id".equals(p.getName()))
          .findFirst()
          .orElseThrow(() -> new AssertionError("no session header declared on " + path));

      assertThat(header.getRequired())
          .as("running outside a transaction must remain legal on " + path)
          .isFalse();
    }
  }

  @Test
  void transactionOperationsDeclare204AndNot200() {
    for (final String path : List.of("/api/v1/begin/{database}", "/api/v1/commit/{database}",
        "/api/v1/rollback/{database}")) {
      final Operation post = openAPI.getPaths().get(path).getPost();

      assertThat(post.getResponses())
          .as("PostBeginHandler, PostCommitHandler and PostRollbackHandler all return "
              + "'new ExecutionResponse(204, \"\")', so " + path + " must declare 204")
          .containsKey("204");
      assertThat(post.getResponses())
          .as(path + " must not declare 200: the handler never returns it, and a generated client "
              + "would deserialize a body that is never sent")
          .doesNotContainKey("200");
    }
  }

  /**
   * Issue #11887: the two operations that commit a write answer 504 when the write was handed on and its outcome could not be
   * learned, and the spec says the write may have been applied, so a generated client does not read it as a failure to retry.
   */
  @Test
  void theOperationsThatCommitAWriteDocumentTheOutcomeUnknown504() {
    for (final String path : List.of("/api/v1/command/{database}", "/api/v1/commit/{database}")) {
      final Operation post = openAPI.getPaths().get(path).getPost();

      assertThat(post.getResponses()).as("%s declares the outcome-unknown 504", path).containsKey("504");
      assertThat(post.getResponses().get("504").getDescription()).as(path)
          .contains("TransactionOutcomeUnknownException")
          .contains("may or may not have been applied")
          .contains("before sending it again");
      final Map<String, Header> headers = post.getResponses().get("504").getHeaders();
      assertThat(headers == null || !headers.containsKey("Retry-After")).as("%s: no Retry-After, a retry is not safe", path)
          .isTrue();
    }
  }

  @Test
  void beginDeclaresA409ForAnAlreadyOpenSession() {
    final Operation post = openAPI.getPaths().get("/api/v1/begin/{database}").getPost();

    assertThat(post.getResponses())
        .as("PostBeginHandler returns 409 when the request carries a session id that still resolves")
        .containsKey("409");
  }

  /**
   * Narrowed from "declares no headers at all" to "declares not THAT header" when issue #7714 gave these two
   * operations one they genuinely do send. What both handlers remove before responding is
   * {@code ARCADEDB_SESSION_ID} and only that; {@code arcadedb-session-expired} is set by
   * {@code DatabaseAbstractHandler} on the way in and nothing takes it off, which is what a retried commit
   * naming an already-removed session is answered with.
   */
  @Test
  void commitAndRollbackDoNotAdvertiseTheSessionIdResponseHeader() {
    for (final String path : List.of("/api/v1/commit/{database}", "/api/v1/rollback/{database}")) {
      final Operation post = openAPI.getPaths().get(path).getPost();
      final Map<String, Header> headers = post.getResponses().get("204").getHeaders();

      assertThat(headers == null ? Set.<String>of() : headers.keySet())
          .as("PostCommitHandler/PostRollbackHandler strip the session header before responding on "
              + path + "; advertising it here would be a lie only 'begin' is entitled to make")
          .doesNotContain(HttpSessionManager.ARCADEDB_SESSION_ID);

      assertThat(headers)
          .as(path + " degrades rather than refuses a session it cannot resolve, so it DOES send "
              + DatabaseAbstractHandler.SESSION_EXPIRED + " and has to say so (issue #7714)")
          .isNotNull()
          .containsKey(DatabaseAbstractHandler.SESSION_EXPIRED);
    }
  }

  @Test
  void commitAndRollbackDoNotDeclareA409() {
    for (final String path : List.of("/api/v1/commit/{database}", "/api/v1/rollback/{database}")) {
      final Operation post = openAPI.getPaths().get(path).getPost();

      assertThat(post.getResponses())
          .as("only 'begin' can answer 409 for an already-open session; " + path
              + " must not share that response with it via a memoized createTransactionResponses()")
          .doesNotContainKey("409");
    }
  }

  /**
   * Issue #10164: a commit naming a session the server does not hold answers 404, so its contract must say so - on the
   * header a client sets and on the 404 it receives - and must not call it a no-op the way rollback's does.
   */
  @Test
  void commitDeclaresThatAStaleSessionIdAnswers404() {
    final Operation post = openAPI.getPaths().get("/api/v1/commit/{database}").getPost();
    final Parameter header = post.getParameters().stream()
        .filter(p -> "arcadedb-session-id".equals(p.getName()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("no session header declared on commit"));

    assertThat(header.getDescription()).contains("404").doesNotContain("no-op");
    assertThat(post.getResponses().get("404").getDescription())
        .contains("Remote transaction session not found or expired")
        .contains("nothing was committed");
    assertThat(openAPI.getPaths().get("/api/v1/rollback/{database}").getPost().getResponses().get("404").getDescription())
        .as("rollback still answers 204 for a stale id: its 404 is a missing database, or a session of another one (#12810)")
        .isEqualTo("Database not found." + SpecBuilders.SESSION_OF_ANOTHER_DATABASE_DESCRIPTION);
  }

  /**
   * Issue #12810: a session id that resolves to a transaction of another database is refused with 404 by every operation, the
   * ones that degrade an unresolvable id included, so their 404 must not read as "a missing database only".
   */
  @Test
  void theDegradingOperationsDeclareThatASessionOfAnotherDatabaseAnswers404() {
    final List<Operation> degrading = List.of(
        openAPI.getPaths().get("/api/v1/query/{database}/{language}/{command}").getGet(),
        openAPI.getPaths().get("/api/v1/begin/{database}").getPost(),
        openAPI.getPaths().get("/api/v1/commit/{database}").getPost(),
        openAPI.getPaths().get("/api/v1/rollback/{database}").getPost());
    for (final Operation operation : degrading)
      assertThat(operation.getResponses().get("404").getDescription()).as(operation.getOperationId())
          .contains("begun on another database").contains("left as it was");
  }

  /** Issue #10164: 'terminate query', 'terminate queries tag' and 'terminate transaction' read 'wait' from the payload. */
  @Test
  void commandRequestDeclaresTheTerminateWait() {
    final Schema<?> wait = (Schema<?>) openAPI.getComponents().getSchemas().get("CommandRequest").getProperties().get("wait");

    assertThat(wait).as("CommandRequest.wait").isNotNull();
    assertThat(wait.getType()).isEqualTo("integer");
    assertThat(wait.getDescription()).contains("terminate transaction").contains("5000").contains("10000");
  }

  /** Issue #10164: POST /api/v1/server declared QueryResponse for every command, so the running-work answers were undescribed. */
  @Test
  void serverCommandDescribesTheRunningWorkAnswers() {
    final Operation post = openAPI.getPaths().get("/api/v1/server").getPost();
    assertThat(post.getResponses().get("200").getContent().get("application/json").getSchema().get$ref())
        .isEqualTo("#/components/schemas/ServerCommandResponse");

    final Map<String, Schema> schemas = openAPI.getComponents().getSchemas();
    final Schema<?> result = (Schema<?>) schemas.get("ServerCommandResponse").getProperties().get("result");
    assertThat(result.getAnyOf().stream().map(branch -> branch.get$ref() != null ? branch.get$ref()
        : branch.getItems() != null && branch.getItems().get$ref() != null ? branch.getItems().get$ref() : String.valueOf(branch.getType())))
        .contains("#/components/schemas/RunningQuery", "#/components/schemas/TransactionSession",
            "#/components/schemas/TerminationStatus");

    assertThat(schemas.get("RunningQuery").getProperties()).containsKeys("id", "text", "elapsedMs", "terminating", "sessionId", "tag");
    assertThat(schemas.get("TransactionSession").getProperties()).containsKeys("id", "user", "idleMs", "busy", "runningQueries");
    final Schema<?> status = (Schema<?>) schemas.get("TerminationStatus").getProperties().get("status");
    assertThat(status.getEnum().stream().map(String::valueOf)).containsExactlyInAnyOrder("terminated", "completed", "terminating", "not found");
  }

  /** Issue #15629: 'trigger backup' answers its fields beside 'result', not in it, and an older leader answers only the first two. */
  @Test
  void serverCommandDeclaresTheFieldsOfATriggeredBackupBesideTheResult() {
    final Schema<?> response = openAPI.getComponents().getSchemas().get("ServerCommandResponse");
    final Map<String, Schema> properties = response.getProperties();

    for (final String name : List.of("backupFile", "server", "fileName", "sha256"))
      assertThat(properties.get(name)).as(name).isNotNull().satisfies(property -> assertThat(property.getType()).isEqualTo("string"));
    assertThat(properties.get("size")).isNotNull().satisfies(property -> assertThat(property.getType()).isEqualTo("integer"));
    assertThat(response.getRequired()).containsExactly("result");
    assertThat(properties.get("result").getDescription()).doesNotContain("trigger backup");
    assertThat(properties.get("server").getDescription()).contains("must not guess the node");
  }

  @Test
  void rollbackWarnsThatALostOrStaleSessionIdIsASilentNoOp() {
    for (final String path : List.of("/api/v1/rollback/{database}")) {
      final Operation post = openAPI.getPaths().get(path).getPost();
      final Parameter header = post.getParameters().stream()
          .filter(p -> "arcadedb-session-id".equals(p.getName()))
          .findFirst()
          .orElseThrow(() -> new AssertionError("no session header declared on " + path));

      assertThat(header.getDescription())
          .as(path + " must warn that an omitted or stale session id still answers 204 while "
              + "committing or rolling back nothing, or a generated client will report success on data loss")
          .contains("no-op");
    }
  }

  @Test
  void queryAndCommand404CoversAStaleSessionIdNotOnlyAMissingDatabase() {
    for (final String path : List.of("/api/v1/query/{database}", "/api/v1/command/{database}")) {
      final Operation post = openAPI.getPaths().get(path).getPost();

      assertThat(post.getResponses().get("404").getDescription())
          .as(path + " also answers 404 for a stale session id, not only a missing database")
          .contains("Remote transaction session not found or expired");
    }
  }

  /**
   * Issue #7569: both operations declare 'application/x-ndjson' under their 200, but
   * PostCommandHandler.requireStreamableStatement() refuses to stream a statement that is not
   * provably read-only with a 400 before it ever runs - and nothing in the contract said so. A
   * client author reading the contract alone had no way to know the restriction existed short of
   * sending a mutating statement at a live server and reading the 400.
   * <p>
   * Checked on both /command and /query: PostQueryHandler extends PostCommandHandler and overrides
   * only executeCommand(), so the very same requireStreamableStatement() call at execute() time
   * guards both operations identically (the same sharing this file already pins down for 'limit'
   * in commandRequestDeclaresLimitMatchingQueryRequest).
   */
  @Test
  void commandAndQueryDescribeTheReadOnlyStreamingRestriction() {
    // The literal text CoreApiSpec appends to both operations' description. Duplicated here rather
    // than referencing the (private) production constant, matching how this file already pins other
    // shared text verbatim (e.g. STALE_SESSION_404_DESCRIPTION's message in
    // queryAndCommand404CoversAStaleSessionIdNotOnlyAMissingDatabase).
    final String restriction = "only a statement provably read-only may stream";

    final Operation command = openAPI.getPaths().get("/api/v1/command/{database}").getPost();
    final Operation query = openAPI.getPaths().get("/api/v1/query/{database}").getPost();

    for (final Operation operation : List.of(command, query)) {
      assertThat(operation.getDescription())
          .as(operation.getOperationId() + " must warn that the ndjson encoding is refused before "
              + "it runs for a statement that is not provably read-only")
          .contains(restriction)
          .contains("400");
    }

    final String commandSuffix = command.getDescription().substring(command.getDescription().indexOf(restriction));
    final String querySuffix = query.getDescription().substring(query.getDescription().indexOf(restriction));
    assertThat(commandSuffix)
        .as("both operations run through the exact same requireStreamableStatement() check, so the "
            + "restriction text must not diverge between them and confuse a reader of the generated docs")
        .isEqualTo(querySuffix);
  }

  /**
   * Issue #7571: the read-only streaming restriction #7569 documented reached only the two POST operations,
   * because only they went through the gate. GET /query advertises the very same 'application/x-ndjson' media
   * type under its 200 and reached database.query() with nothing but SQLQueryEngine's idempotency check
   * standing in for it - which admits BACKUP DATABASE, the one statement that answers isIdempotent() true while
   * declaring a write. The gate now lives on AbstractQueryHandler and all three operations call it, so all
   * three must describe the same restriction with the same words: a client author generating from the contract
   * has no other way to learn that the three agree.
   */
  @Test
  void allThreeNdJsonOperationsDescribeTheSameReadOnlyRestriction() {
    final String restriction = "only a statement provably read-only may stream";

    final Operation getQuery = openAPI.getPaths().get("/api/v1/query/{database}/{language}/{command}").getGet();
    final Operation postQuery = openAPI.getPaths().get("/api/v1/query/{database}").getPost();
    final Operation command = openAPI.getPaths().get("/api/v1/command/{database}").getPost();

    for (final Operation operation : List.of(getQuery, postQuery, command)) {
      assertThat(operation.getResponses().get("200").getContent().keySet())
          .as(operation.getOperationId() + " is one of the ndjson-capable operations this restriction is about")
          .contains("application/x-ndjson");
      assertThat(operation.getDescription())
          .as(operation.getOperationId() + " must warn that the ndjson encoding is refused before it runs for "
              + "a statement that is not provably read-only")
          .contains(restriction)
          .contains("400");
    }

    final String getSuffix = suffixFrom(getQuery, restriction);
    assertThat(getSuffix)
        .as("GetQueryHandler now calls the very same AbstractQueryHandler.requireStreamableStatement() the two "
            + "POST operations call, so the three descriptions must not diverge")
        .isEqualTo(suffixFrom(postQuery, restriction))
        .isEqualTo(suffixFrom(command, restriction));
  }

  /**
   * Issue #7571: BACKUP DATABASE is the single SQL statement that answers isIdempotent() true while
   * getOperationTypes() declares a write, so it is the one statement a client author would reasonably expect to
   * stream and cannot. Naming it is the difference between a rule a reader can apply and one they have to
   * discover by sending it at a live server.
   */
  @Test
  void theReadOnlyStreamingRestrictionNamesBackupDatabase() {
    final Operation command = openAPI.getPaths().get("/api/v1/command/{database}").getPost();

    assertThat(command.getDescription())
        .as("BACKUP DATABASE is idempotent and reads as a query to anyone reading the SQL reference, so the "
            + "contract has to say outright that it cannot stream")
        .contains("BACKUP DATABASE");
  }

  private static String suffixFrom(final Operation operation, final String restriction) {
    final String description = operation.getDescription();
    return description.substring(description.indexOf(restriction));
  }

  @Test
  void commandRequestDeclaresLanguageAsRequired() {
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("CommandRequest");

    assertThat(schema.getProperties())
        .as("PostCommandHandler.execute rejects a request with no language (400 \"Language is null\"), "
            + "so a client generated strictly from the contract must be told to send it")
        .containsKey("language");
    assertThat(schema.getRequired())
        .as("PostCommandHandler.execute treats a missing or empty language exactly like a missing "
            + "command: both fail requireStringField / the explicit null-or-empty check with a 400")
        .contains("language");
  }

  @Test
  void commandRequestDeclaresLimitMatchingQueryRequest() {
    // Issue #6584: PostQueryHandler extends PostCommandHandler and overrides only executeCommand(),
    // so both /api/v1/query/{database} and /api/v1/command/{database} run through the very same
    // execute() and honor an optional 'limit' field identically. QueryRequest documents it; CommandRequest
    // did not, leaving a client generated strictly from the contract with no typed way to cap a command's
    // result set even though the server supports it.
    final Schema<?> commandRequest = openAPI.getComponents().getSchemas().get("CommandRequest");
    final Schema<?> queryRequest = openAPI.getComponents().getSchemas().get("QueryRequest");

    assertThat(commandRequest.getProperties())
        .as("PostCommandHandler.execute() reads an optional 'limit' field for both the command and "
            + "query endpoints, so CommandRequest must declare it exactly like QueryRequest does")
        .containsKey("limit");

    final Schema<?> commandLimit = (Schema<?>) commandRequest.getProperties().get("limit");
    final Schema<?> queryLimit = (Schema<?>) queryRequest.getProperties().get("limit");

    assertThat(commandLimit.getType())
        .as("CommandRequest.limit must be typed the same as QueryRequest.limit: both feed the same "
            + "optionalIntField(requestMap, \"limit\") call")
        .isEqualTo(queryLimit.getType());
    assertThat(commandLimit.getDescription())
        .as("the two endpoints share the exact same limit/truncation semantics, so the contract text "
            + "must not diverge and confuse a reader of the generated docs")
        .isEqualTo(queryLimit.getDescription());
  }

  @Test
  void getQuery404DoesNotClaimTheStaleSessionCasePostAndCommandDo() {
    final Operation get = openAPI.getPaths().get("/api/v1/query/{database}/{language}/{command}").getGet();

    assertThat(get.getResponses().get("404").getDescription())
        .as("GetQueryHandler.requiresTransaction() returns false, so a stale session id degrades "
            + "session-less and answers 200, never 404: the GET query 404 must not claim otherwise")
        .doesNotContain("Remote transaction session not found or expired");

    for (final String path : List.of("/api/v1/query/{database}", "/api/v1/command/{database}")) {
      final Operation post = openAPI.getPaths().get(path).getPost();

      assertThat(post.getResponses().get("404").getDescription())
          .as(path + " has no requiresTransaction() override, so its 404 must still cover the "
              + "stale-session case")
          .contains("Remote transaction session not found or expired");
    }
  }

  /**
   * Issue #7351: the read-your-writes bookmark is emitted on the streamed encoding as well as the buffered one,
   * so it belongs on the response rather than on either media type - and a generated client has no way to know
   * it exists unless the document says so.
   * <p>
   * Asserted in both directions, because the document can be wrong either way. The response-commit listener is
   * registered partway through {@code DatabaseAbstractHandler.execute}, once the request has been authenticated
   * and its database resolved, so a 401 or a 404 for a database that does not exist is decided before the
   * bookmark exists and can never carry it. Declaring it there would be the same doc/runtime mismatch this test
   * exists to prevent, only pointing the other way.
   */
  @Test
  void theQueryOperationsDeclareTheBookmarkExactlyWhereItCanBeSent() {
    final List<Operation> operations = List.of(
        openAPI.getPaths().get("/api/v1/query/{database}/{language}/{command}").getGet(),
        openAPI.getPaths().get("/api/v1/query/{database}").getPost(),
        openAPI.getPaths().get("/api/v1/command/{database}").getPost());

    for (final Operation operation : operations) {
      assertThat(operation.getResponses().keySet())
          .as("the statuses below are the ones this assertion is written against")
          .contains("200", "400", "401", "404", "500");

      for (final String status : operation.getResponses().keySet()) {
        final Header bookmark = operation.getResponses().get(status).getHeaders() == null
            ? null
            : operation.getResponses().get(status).getHeaders().get("X-ArcadeDB-Commit-Index");

        if ("401".equals(status) || "404".equals(status)) {
          assertThat(bookmark)
              .as("%s answers %s before the request reaches the database, so it never carries the bookmark and "
                  + "must not promise it", operation.getOperationId(), status)
              .isNull();
          continue;
        }

        assertThat(bookmark)
            .as("%s must declare the read-your-writes bookmark on its %s: the listener emits it whatever the "
                + "outcome once the request is inside the database, and a document that named only the 200 "
                + "would hide that", operation.getOperationId(), status)
            .isNotNull();
        assertThat(bookmark.getDescription())
            .as("the description has to name the request-side header the value is fed back as, or a client "
                + "cannot act on it")
            .contains("X-ArcadeDB-Read-After");
      }
    }
  }

  /*
   * Issue #7400, contract surface 2: the cluster pair is dispatched by
   * {@code PostServerCommandHandler} but neither half appeared in the {@code POST /api/v1/server}
   * command list the spec publishes, so a client reading only the spec could not know the verbs exist
   * on this transport at all.
   * <p>
   * The pair is asserted together rather than {@code connect cluster} alone: the omission this catches
   * is a verb dispatched by the handler and missing from the spec, and that was true of both halves.
   */
  // Regression: #7400 the server command list names the cluster connect/disconnect pair
  @Test
  void theServerCommandListNamesTheClusterPair() {
    final Operation post = openAPI.getPaths().get("/api/v1/server").getPost();

    assertThat(post.getOperationId()).isEqualTo("executeServerCommand");
    assertThat(post.getDescription())
        .as("both halves of the cluster pair are dispatched by PostServerCommandHandler and must be documented")
        .contains("connect cluster")
        .contains("disconnect cluster");
  }

  /*
   * Issue #7570: everything <em>about</em> a bulk load was documented - non-atomicity, the partial-commit counters,
   * {@code bytesRead} verification, the streaming acknowledgement protocol - except what to send. All three request
   * media types declared {@code type: string}, so none of {@code @type}, {@code @class}, {@code @id}, {@code @from} or
   * {@code @to} appeared anywhere in the contract and every client in every language had to reverse-engineer the
   * payload. The gRPC sibling {@code GraphBatchRecord} has been schematized since it shipped; only the HTTP encoding of
   * the same model was not.
   * <p>
   * The two line shapes are now a {@code oneOf} discriminated on {@code @type}, following the convention the spec
   * already uses for its NDJSON <em>responses</em> ({@code NdJsonQueryEvent}, {@code NdJsonBatchEvent}): the media-type
   * schema is the schema of one line, because OpenAPI 3.0 cannot say "newline-delimited instances of this" for a
   * request body.
   */
  private static final String BATCH_PATH = "/api/v1/batch/{database}";


  // Regression: #7570 the batch request body names its line schema instead of an opaque string
  /** The defect as reported: three media types, one {@code type: string} between them. */
  @Test
  void theJsonLineMediaTypesReferenceTheLineSchemaInsteadOfAnOpaqueString() {
    final Map<String, MediaType> content = batchOperation().getRequestBody().getContent();

    assertThat(content).containsKeys("application/x-ndjson", "application/jsonl", "text/csv");

    for (final String mediaType : List.of("application/x-ndjson", "application/jsonl")) {
      final Schema<?> schema = content.get(mediaType).getSchema();
      assertThat(schema.get$ref())
          .as("%s must name the line schema so a generated client can type the payload", mediaType)
          .isEqualTo("#/components/schemas/BatchLine");
    }
  }

  // Regression: #7570 the batch request body names its line schema instead of an opaque string
  /** A generated client picks the branch by the discriminator, so the mapping has to name every accepted spelling. */
  @Test
  void theLineSchemaIsAOneOfDiscriminatedOnAtType() {
    final Schema<?> line = schema("BatchLine");

    assertThat(line.getOneOf()).as("a vertex line and an edge line are different shapes").hasSize(2);
    assertThat(line.getOneOf()).extracting(Schema::get$ref)
        .containsExactly("#/components/schemas/BatchVertexLine", "#/components/schemas/BatchEdgeLine");

    assertThat(line.getDiscriminator()).isNotNull();
    assertThat(line.getDiscriminator().getPropertyName()).isEqualTo("@type");
    assertThat(line.getDiscriminator().getMapping())
        .as("the parsers accept the short spellings too, so the contract has to map them")
        .containsEntry("vertex", "#/components/schemas/BatchVertexLine")
        .containsEntry("v", "#/components/schemas/BatchVertexLine")
        .containsEntry("edge", "#/components/schemas/BatchEdgeLine")
        .containsEntry("e", "#/components/schemas/BatchEdgeLine");
  }

  // Regression: #7570 the batch request body names its line schema instead of an opaque string
  /** The control keys the issue could not find anywhere in the contract. */
  @Test
  void theVertexLineNamesItsControlKeysAndRequiresTheOnesTheParserRequires() {
    final Schema<?> vertex = schema("BatchVertexLine");

    assertThat(vertex.getProperties()).containsKeys("@type", "@class", "@id");
    assertThat(vertex.getRequired())
        .as("JsonlBatchRecordStream.parseLine throws when either is missing")
        .containsExactlyInAnyOrder("@type", "@class");
    assertThat(vertex.getProperties().get("@type").getEnum()).containsExactly("vertex", "v");
  }

  // Regression: #7570 the batch request body names its line schema instead of an opaque string
  @Test
  void theEdgeLineNamesItsEndpointsAndRequiresThem() {
    final Schema<?> edge = schema("BatchEdgeLine");

    assertThat(edge.getProperties()).containsKeys("@type", "@class", "@from", "@to");
    assertThat(edge.getRequired())
        .as("an edge with no @from or no @to is refused at the line")
        .containsExactlyInAnyOrder("@type", "@class", "@from", "@to");
    assertThat(edge.getProperties().get("@type").getEnum()).containsExactly("edge", "e");
  }

  // Regression: #7570 the batch request body names its line schema instead of an opaque string
  /**
   * The half of the contract that turns the silent-corruption report into a document a client can read: properties
   * sit flat beside the control keys, and the nested form the {@code GraphBatchRecord} {@code properties} map invites
   * is refused rather than stored.
   */
  @Test
  void bothLineShapesSayPropertiesAreFlatAndThatTheNestedFormIsRefused() {
    for (final String name : List.of("BatchVertexLine", "BatchEdgeLine")) {
      final Schema<?> line = schema(name);

      assertThat(line.getAdditionalProperties())
          .as("%s must allow the arbitrary property keys a schemaless load carries", name)
          .isNotNull();
      assertThat(line.getDescription())
          .as("%s must say where the properties go", name)
          .contains("flat")
          .contains("properties");
    }
  }

  // Regression: #7570 the batch request body names its line schema instead of an opaque string
  /** An unrecognised control key is refused now, so the contract has to say the namespace is reserved. */
  @Test
  void theRequestBodyDescribesTheReservedAtPrefixAndTheCsvGrammar() {
    final String description = batchOperation().getRequestBody().getDescription();

    assertThat(description)
        .as("the @ namespace is reserved and an unknown key in it is a 400")
        .contains("@");

    // Both parsers match the control keys with equals() and an exact switch, while only the CSV boolean literals
    // go through equalsIgnoreCase. A client cannot guess that asymmetry, and under the new refusal '@Type' is a
    // 400 rather than a silently stored property, so the contract has to state it.
    assertThat(description)
        .as("control-key matching is case-sensitive and the contract must say so")
        .contains("case-sensitiv");

    final Schema<?> csv = batchOperation().getRequestBody().getContent().get("text/csv").getSchema();
    assertThat(csv.getDescription())
        .as("'Header row followed by data rows' did not say how a header names @class or an edge's endpoints")
        .contains("@type")
        .contains("@class")
        .contains("---");
  }

  // Regression: #7570 the batch request body names its line schema instead of an opaque string
  /** The 400 already existed; it now has to name this cause, or a client cannot tell it from a malformed line. */
  @Test
  void theBadRequestResponseNamesTheReservedKeyRefusal() {
    assertThat(batchOperation().getResponses().get("400").getDescription())
        .contains("reserved");
  }

  private Operation batchOperation() {
    return openAPI.getPaths().get(BATCH_PATH).getPost();
  }

  private Schema<?> schema(final String name) {
    final Schema<?> schema = openAPI.getComponents().getSchemas().get(name);
    assertThat(schema).as("component schema %s", name).isNotNull();
    return schema;
  }
}
