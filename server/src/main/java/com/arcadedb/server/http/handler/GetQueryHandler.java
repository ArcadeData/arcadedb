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

import com.arcadedb.database.Database;
import com.arcadedb.database.LocalOnlyScope;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.ExplainResultSet;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.monitor.QueryProfile;
import com.arcadedb.server.monitor.ServerQueryProfiler;
import com.arcadedb.server.security.ServerSecurityUser;
import io.micrometer.core.instrument.Metrics;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.URLUtils;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

public class GetQueryHandler extends AbstractQueryHandler {
  public GetQueryHandler(final HttpServer httpServer) {
    super(httpServer);
  }

  /**
   * A query cannot write ({@code database.query} refuses a statement that is not idempotent), so a failure of it - a 413 once
   * the result is over the ceiling, a 400 for a streaming precondition - leaves nothing half applied in the caller's
   * transaction, and rolling it back would only destroy what the caller wrote before (issue #9784). The request still joins that
   * transaction: it must read the caller's own writes, and it is refused once a failed command has rolled the transaction back.
   * <p>
   * The invariant this relies on: {@code database.query} accepts idempotent statements only (a function that writes is refused
   * as well, see {@code QueryEndpointReadOnlyTest}), so nothing in the session transaction can be half applied by
   * a failing request here. If a route that can write is ever built on this handler it must answer true again, because there
   * would be no rollback to clean up after it.
   */
  @Override
  protected boolean rollsBackSessionTransactionOnFailure() {
    return false;
  }

  @Override
  public ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user, final Database database,
      final JSONObject payload)
      throws IOException {
    final QueryProfile profile = new QueryProfile();
    QueryProfile.pushCurrent(profile);
    // The heap the buffered answer takes, charged to the budget the queries share: given back here, or when the answer has been sent
    try (final ResponseHeap heap = new ResponseHeap("HTTP response")) {
      // "Deserialization" for the GET endpoint is the URL query-parameter parsing (decode + lookup).
      final long deserializationStart = System.nanoTime();
      final String text = commandSegment(exchange);
      if (text == null)
        return new ExecutionResponse(400, "{ \"error\" : \"Command text is null\"}");

      final String language = getQueryParameter(exchange, "language");
      if (language == null)
        return new ExecutionResponse(400, "{ \"error\" : \"Language is null\"}");

      // As the caller sent it: the position of a syntax error is rebased onto this text (issue #15691)
      exchange.putAttachment(COMMAND_TEXT, text);

      String serializer = getQueryParameter(exchange, "serializer");
      if (serializer == null)
        serializer = "record";

      // Issue #5812: off unless the caller explicitly asks for the @props type hint on non-element rows.
      final boolean includeTypeHints = Boolean.parseBoolean(getQueryParameter(exchange, "typeHints"));

      final String limitPar = getQueryParameter(exchange, "limit");
      profile.addDeserializationNanos(System.nanoTime() - deserializationStart);

      // Negotiated up front so both streaming preconditions refuse the request before any query runs: a
      // serializer that has no row stream to give, and a statement that is not provably read-only. Both have to
      // be decided while a refusal can still be a status code - once the first ndjson line is written the 200 is
      // already on the wire.
      //
      // The read-only gate lives on AbstractQueryHandler rather than on PostCommandHandler, where it started,
      // precisely so this handler reaches it: GetQueryHandler is a sibling of PostCommandHandler, not a
      // subclass, so this operation advertised the same media type under its 200 with only
      // SQLQueryEngine.query()'s idempotency check standing in for the gate - which admits BACKUP DATABASE
      // (issue #7571).
      final boolean streaming = isNdJsonRequested(exchange);
      if (streaming) {
        ndJsonRowSerializer(serializer, includeTypeHints);
        requireStreamableStatement(database, language, text);
      }
      boolean streamed = false;

      final JSONObject response = new JSONObject();

      ResultSet qResult = null;
      // A GET query answers from the database alone. The rows are pulled while they are serialized, so the scope covers that too
      final boolean outerScope = LocalOnlyScope.enter();
      try {
        final long engineStart = System.nanoTime();
        describeRunningQuery(language, text);
        qResult = database.query(language, text);

        // Same precedence as the POST endpoint: the caller's own 'limit' parameter, then the LIMIT the query
        // carries, then the configured default - the only case that can drop rows the caller never asked to
        // drop, and it is reported back with 'truncated' (issue #5711).
        final Integer requestLimit = parseLimitParameter(limitPar, "limit");
        final int planLimit = getPlanLimit(qResult);
        final int limit = resolveLimit(requestLimit, planLimit);
        profile.addEngineNanos(System.nanoTime() - engineStart);

        // Issue #7575. EXPLAIN is the one statement whose answer is a plan rather than rows, and this handler
        // had no branch for it in either arm: a streamed one put the plan row on the wire as an
        // NdJsonQueryEvent 'record' no consumer knows how to read, and a buffered one serialized it as if it
        // were a record, so the 'explain'/'explainPlan' envelope properties the POST operations produce were
        // unreachable from here. Both arms now do what POST does, through the same three methods on
        // AbstractQueryHandler, so the three ndjson-capable query operations cannot drift apart again.
        if (streaming)
          requireStreamableResultSet(qResult);

        final long serializationStart = System.nanoTime();
        if (qResult instanceof ExplainResultSet) {
          final ExecutionPlan executionPlan = drainExplainResultSet(qResult);
          final SerializationOutcome outcome = serializeResultSetBounded(database, serializer, limit,
              getMaxResultRows(), response, qResult, includeTypeHints, heap);
          reportLimits(response, limit, outcome);
          reportExplainPlan(response, executionPlan);
          profile.addSerializationNanos(System.nanoTime() - serializationStart);
        } else if (streaming) {
          // The response is written here, row by row, and the method returns null below so the request pipeline
          // does not send a second one (issue #7306).
          final SerializationOutcome outcome = streamResultSetAsNdJson(exchange, database, serializer, limit,
              getMaxResultRows(), qResult, includeTypeHints);
          logIfTruncatedByDefault(database.getName(), text, limit, requestLimit, planLimit, outcome);
          profile.addSerializationNanos(System.nanoTime() - serializationStart);
          streamed = true;
        } else {
          // ... and above all of them the hard ceiling, which no caller can widen: a response that would exceed
          // it is refused with 413 rather than truncated (issue #5719).
          final SerializationOutcome outcome = serializeResultSetBounded(database, serializer, limit, getMaxResultRows(),
              response, qResult, includeTypeHints, heap);
          reportLimits(response, limit, outcome);
          logIfTruncatedByDefault(database.getName(), text, limit, requestLimit, planLimit, outcome);
          profile.addSerializationNanos(System.nanoTime() - serializationStart);
        }

      } finally {
        try {
          Metrics.counter("http.query").increment();
          Metrics.timer("http.query.deserialization").record(profile.getDeserializationNanos(), TimeUnit.NANOSECONDS);
          Metrics.timer("http.query.engine").record(profile.getEngineNanos(), TimeUnit.NANOSECONDS);
          Metrics.timer("http.query.serialization").record(profile.getSerializationNanos(), TimeUnit.NANOSECONDS);
          recordServerProfile(database.getName(), language, text, profile, qResult);
        } finally {
          // Nested finally so that an unchecked exception from profile recording does not
          // skip the close and leak the ResultSet (caught in #4197 audit follow-up review).
          try {
            if (qResult != null)
              qResult.close();
          } finally {
            LocalOnlyScope.exit(outerScope);
          }
        }
      }

      return streamed ? null : new ExecutionResponse(200, response.toString()).holding(heap, exchange);
    } finally {
      QueryProfile.popCurrent();
    }
  }

  private void recordServerProfile(final String databaseName, final String language, final String queryText,
      final QueryProfile profile, final ResultSet qResult) {
    final ServerQueryProfiler serverProfiler = httpServer.getServer().getQueryProfiler();
    if (serverProfiler == null || !serverProfiler.isRecording())
      return;

    JSONObject planJson = null;
    try {
      if (qResult != null) {
        final var plan = qResult.getExecutionPlan();
        if (plan.isPresent())
          planJson = plan.get().toResult().toJSON();
      }
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.FINE, "Could not extract execution plan for profiling", e);
    }
    serverProfiler.recordQuery(databaseName, language, queryText, profile, planJson);
  }

  /**
   * The command is the last segment of the request path, decoded exactly once from the raw request URI. The template parameter
   * cannot be used: Undertow decodes the path before matching but deliberately keeps {@code %2F} and {@code %5C} encoded, so the
   * engine got {@code a%2Fb} for {@code a/b} (issue #12913). A {@code +} stays a plus, as in any path. The route has a single
   * {@code {command}} segment, so an unencoded slash is still a 404 and only the encoded spelling reaches the statement.
   */
  private String commandSegment(final HttpServerExchange exchange) {
    final String uri = exchange.getRequestURI();
    final String raw = uri == null ? "" : uri.substring(uri.lastIndexOf('/') + 1);
    if (raw.isEmpty())
      return getQueryParameter(exchange, "command");
    try {
      return URLUtils.decode(raw, StandardCharsets.UTF_8.name(), true, false, new StringBuilder());
    } catch (final IllegalArgumentException e) {
      return getQueryParameter(exchange, "command");
    }
  }

  @Override
  protected boolean requiresTransaction() {
    return false;
  }

  /**
   * A buffered, session-less GET query is short enough to answer on the IO thread, which is what this handler has
   * always done. Two kinds of request are not:
   * <ul>
   * <li>a STREAMED one, which writes blocking output for as long as the client takes to read it;</li>
   * <li>one that names a session (issue #7684), because {@code DatabaseAbstractHandler.execute} then runs it
   * inside {@code HttpSession.execute}, which waits up to five seconds on the session lock. "Short" is a
   * property of the query; the lock wait is not, and it is reached by nothing worse than a client issuing two
   * requests on one session at the same time, or retrying one whose predecessor is still running.</li>
   * </ul>
   * Blocking an IO thread starves every other connection multiplexed onto it, so neither cost is paid by the
   * caller that incurred it. A session-less buffered GET keeps answering on the IO thread, so nothing gets
   * slower for the common case.
   */
  @Override
  protected boolean mustExecuteOnWorkerThread(final HttpServerExchange exchange) {
    return isNdJsonRequested(exchange) || carriesSessionId(exchange);
  }
}
