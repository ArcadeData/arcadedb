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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.LinkedRecordsNotSupportedException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.graph.Vertex;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.facet.FacetResults;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.ExplainResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalEdgeType;
import com.arcadedb.schema.LocalVertexType;
import com.arcadedb.serializer.JsonEncodingBudget;
import com.arcadedb.serializer.JsonGraphSerializer;
import com.arcadedb.serializer.JsonSerializer;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.serializer.json.NonFiniteNumbers;
import com.arcadedb.server.UndeclaredLinkedRIDs;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.RequestRefusedBeforeExecutionException;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.Headers;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.function.Function;
import java.util.logging.Level;

import static com.arcadedb.schema.Property.RID_PROPERTY;

public abstract class AbstractQueryHandler extends DatabaseAbstractHandler {

  /**
   * Default value of {@link GlobalConfiguration#SERVER_HTTP_QUERY_DEFAULT_LIMIT}, kept as a constant for the
   * tests and the clients that referenced it before the cap became configurable. Handlers must read the
   * effective value from the server configuration via {@link #getDefaultRowLimit()}, never from this constant.
   */
  public static final int DEFAULT_LIMIT = (Integer) GlobalConfiguration.SERVER_HTTP_QUERY_DEFAULT_LIMIT.getDefValue();

  /**
   * Name of the response field carrying the number of rows serialized into the response.
   */
  public static final String RETURNED_FIELD = "returned";

  /**
   * Name of the response field carrying the effective row cap applied while serializing.
   */
  public static final String LIMIT_FIELD = "limit";

  /**
   * Name of the response field telling whether the cap cut the result short.
   */
  public static final String TRUNCATED_FIELD = "truncated";

  /**
   * Name of the response field (and of the ndjson event) carrying the facets of a {@code SELECT ... FACETS} query.
   */
  public static final String FACETS_FIELD = "facets";

  /**
   * What an {@code EXPLAIN} (or {@code PROFILE}) request is told when it asks for the streaming encoding.
   * <p>
   * One constant rather than one message per handler, because the two ndjson-capable query operations have to
   * refuse it identically: {@code POST /command} and {@code POST /query} reached it through
   * {@code PostCommandHandler}, {@code GET /query} did not reach it at all and streamed the plan row instead
   * (issue #7575).
   */
  protected static final String EXPLAIN_NOT_STREAMABLE =
      "EXPLAIN produces a plan, not a row stream: request it with 'Accept: application/json'";

  /**
   * Upper bound on how much of a command is echoed in the truncation warning, so a large payload cannot flood
   * the log: the leading characters are what identifies the query for an operator.
   */
  private static final int MAX_LOGGED_COMMAND_CHARS = 120;
  /** How far past {@link #MAX_LOGGED_COMMAND_CHARS} the mask looks, for a value that starts before the cap and ends after it. */
  private static final int LOGGED_COMMAND_MASKING_MARGIN = 256;

  /**
   * Outcome of serializing a {@link ResultSet} into an HTTP response: how many rows reached the response and
   * whether the effective limit cut the result short.
   * <p>
   * {@code truncated} is true only when the cap was reached <i>and</i> the result set still had at least one
   * more row, so a result whose size happens to match the cap exactly is not reported as truncated. For the
   * row-oriented serializers ({@code record}, {@code studio} and the default one) the flag is exact and
   * {@code returned} never exceeds the cap. For the {@code graph} serializer the cap counts graph elements
   * rather than rows, so {@code returned} can exceed the cap by up to the expansion of the element that
   * reached it (an edge brings its two endpoints).
   * <p>
   * A row whose own expansion the cap cut short is reported too, since #5719: the result set cannot show it -
   * everything a row refers to is expanded while that row is the current one - so the flag is raised by the
   * expansion itself rather than by probing what is left to read.
   */
  public record SerializationOutcome(int returned, boolean truncated) {
    static final SerializationOutcome EMPTY = new SerializationOutcome(0, false);
  }

  public AbstractQueryHandler(final HttpServer httpServer) {
    super(httpServer);
  }

  /**
   * Resolves the row cap to apply while serializing, in decreasing order of explicitness:
   * <ol>
   * <li>the {@code limit} field of the request, when present: the caller stated the size of the page it
   * wants, and that statement wins over everything else (a value {@code <= 0} means unlimited);</li>
   * <li>otherwise the configured default, raised to the LIMIT the query itself carries when the engine
   * exposes it ({@link ResultSet#getStatementLimit()}: SQL from its execution plan, openCypher from its statement):
   * honoring it is what keeps the HTTP surface from silently returning fewer rows than the query asked for (issues
   * #5711, #12154).</li>
   * </ol>
   * The plan LIMIT can only raise the cap, never lower it. A LIMIT smaller than the default is already
   * enforced by the engine, so capping at it would be redundant - and the plan of a query whose LIMIT is a
   * parameter can be a cached copy still carrying the value of an earlier execution, so trusting it downwards
   * would cut a result the engine had sized correctly.
   *
   * @param requestLimit {@code limit} field of the request, or {@code null} when absent
   * @param planLimit    LIMIT exposed by the execution plan, or 0 when the query carries none / the language
   *                     does not expose it
   */
  protected int resolveLimit(final Integer requestLimit, final int planLimit) {
    return resolveLimit(requestLimit, planLimit, getDefaultRowLimit());
  }

  /** As {@link #resolveLimit(Integer, int)}, with another default than the configured one. */
  protected static int resolveLimit(final Integer requestLimit, final int planLimit, final int defaultLimit) {
    if (requestLimit != null)
      return requestLimit;
    // A non-positive default means the operator removed the cap: nothing to raise.
    return defaultLimit > 0 ? Math.max(planLimit, defaultLimit) : defaultLimit;
  }

  /**
   * Parses the textual row limit of the GET endpoint, or returns {@code null} when the parameter is absent or
   * empty - an empty parameter states nothing, so it must not be read as a value. A value that is not an
   * int-representable integer is a client error carrying the same message as the JSON field of the POST
   * endpoints, instead of the raw {@link NumberFormatException} wording of the JDK.
   */
  protected static Integer parseLimitParameter(final String raw, final String field) {
    if (raw == null || raw.isBlank())
      return null;
    try {
      return Integer.valueOf(raw.trim());
    } catch (final NumberFormatException e) {
      throw unusableLimit(field, e);
    }
  }

  /**
   * LIMIT the statement of the given result set declares ({@link ResultSet#getStatementLimit()}), or 0 when
   * unavailable. SQL exposes it on its execution plan for both single statements and single-statement scripts, and
   * openCypher from the LIMIT of its RETURN (the sum of its branches' for a UNION, issue #12154); a language that
   * exposes none returns 0, and its results are capped by the configured default with {@code truncated} reported when
   * it bites.
   * <p>
   * A multi-statement script reports 0 today, but a value belonging to one of its statements would be
   * harmless anyway: {@link #resolveLimit} only ever raises the cap with it, so a wrong value can widen the
   * response but never cut it below what the configured default already allows.
   */
  protected int getPlanLimit(final ResultSet qResult) {
    if (qResult == null)
      return 0;
    try {
      return qResult.getStatementLimit();
    } catch (final Exception e) {
      // A language whose plan computes the limit lazily may fail here: fall back to "no limit exposed".
      LogManager.instance().log(this, Level.FINE, "Cannot read the LIMIT from the execution plan", e);
      return 0;
    }
  }

  /**
   * Reports the effective cap, the number of rows serialized and whether the result was cut short, so a
   * truncated response is never indistinguishable from a complete one (issue #5711). Always present on the
   * query/command endpoints, so a client can test {@code truncated} unconditionally.
   */
  protected static void reportLimits(final JSONObject response, final int limit, final SerializationOutcome outcome) {
    response.put(LIMIT_FIELD, limit > 0 ? limit : -1);
    response.put(RETURNED_FIELD, outcome.returned());
    response.put(TRUNCATED_FIELD, outcome.truncated());
  }

  /**
   * Adds the {@code facets} member of a {@code SELECT ... FACETS} query, over every match of the WHERE whatever cap cut the rows (the
   * matches the serializer did not reach are counted now), its values encoded as the rows encode theirs ({@link #facetsJson}). Absent
   * for any other statement, so their response is unchanged. Must run after the rows are serialized and before the result set is
   * closed, which is why {@link #serializeResultSetBounded} calls it: every buffered query operation serializes through it.
   */
  protected static void reportFacets(final Database database, final JSONObject response, final ResultSet qResult,
      final boolean includeTypeHints, final ResponseHeap heap) {
    final FacetResults facets = qResult != null ? qResult.getFacets() : null;
    if (facets != null) {
      final JSONObject facetsJson = facetsJson(database, facets, includeTypeHints);
      heap.add(facetsJson);
      response.put(FACETS_FIELD, facetsJson);
    }
  }

  /**
   * The JSON of the facets, the same on the buffered and the streamed encoding: {@code FacetResults.toJSON()} with every value of the
   * data written as the row serializer writes a row's value of the same property, and, with type hints, the {@code @props} hint of the
   * facets with a member JSON does not round-trip (final review C-I8; a STATS sum and average have entries of their own).
   */
  static JSONObject facetsJson(final Database database, final FacetResults facets, final boolean includeTypeHints) {
    return JsonSerializer.createJsonSerializer().setIncludeTypeHints(includeTypeHints).serializeFacets(database, UndeclaredLinkedRIDs.checked(facets));
  }

  /**
   * Logs a warning when the result was cut by the configured default rather than by a cap the caller asked
   * for: that is the only truncation the client did not ask for, so an operator must be able to find it in
   * the log. Truncation against an explicit request {@code limit} (or against the query's own LIMIT) is the
   * expected outcome and stays silent.
   */
  protected void logIfTruncatedByDefault(final String databaseName, final String command, final int limit,
      final Integer requestLimit, final int planLimit, final SerializationOutcome outcome) {
    // planLimit > limit cannot happen (resolveLimit raises the cap to it), so this only skips the queries whose
    // own LIMIT is what the cap came from.
    if (!outcome.truncated() || requestLimit != null || planLimit >= limit)
      return;

    // The advice leads with the request field, which every language honors. A LIMIT in the query raises the cap for SQL
    // and openCypher (issue #12154), which read it back from the statement; Gremlin, GraphQL and the other languages do
    // not expose one.
    LogManager.instance().log(this, Level.WARNING,
        "Query on database '%s' returned more rows than the default HTTP limit of %d: the response has been truncated to %d rows. "
            + "Set 'limit' in the request, write a LIMIT in the query (honored for SQL and openCypher) or raise '%s'. Query: %s",
        databaseName, limit, outcome.returned(), GlobalConfiguration.SERVER_HTTP_QUERY_DEFAULT_LIMIT.getKey(),
        abbreviateForLog(command));
  }

  /**
   * Prepares a client-supplied command to be echoed in a log line: masks the values after the keywords that introduce a
   * credential ({@link RunningQuery#maskCredentials}), the way the running-query listing does, caps the length so a large
   * payload cannot flood the log, and replaces control characters with a space so an embedded line break cannot forge log
   * lines of its own. Same concern - and same shape - as
   * {@link AbstractServerHttpHandler#sanitizeRequestId(String)} for the {@code X-Request-Id} header. The mask is applied before
   * the cap, to the start of the command and a margin past it, so the cap cannot split a value and leave its start in the line,
   * and a command of any size costs the same; it allocates only when the command needs masking or cleaning. Package-private for
   * direct unit testing.
   */
  static String abbreviateForLog(final String command) {
    if (command == null)
      return null;
    final boolean partial = command.length() > MAX_LOGGED_COMMAND_CHARS + LOGGED_COMMAND_MASKING_MARGIN;
    final String masked = RunningQuery.maskCredentials(
        partial ? command.substring(0, MAX_LOGGED_COMMAND_CHARS + LOGGED_COMMAND_MASKING_MARGIN) : command);
    final int len = Math.min(masked.length(), MAX_LOGGED_COMMAND_CHARS);
    StringBuilder cleaned = null;
    for (int i = 0; i < len; i++) {
      final char c = masked.charAt(i);
      if (c < 0x20 || c == 0x7F) {
        if (cleaned == null)
          cleaned = new StringBuilder(len).append(masked, 0, i);
        cleaned.append(' ');
      } else if (cleaned != null)
        cleaned.append(c);
    }
    final String result = cleaned != null ? cleaned.toString() : masked.substring(0, len);
    return partial || masked.length() > MAX_LOGGED_COMMAND_CHARS ? result + "..." : result;
  }

  /**
   * Serializes a result set under the cap the caller is entitled to, and refuses the response outright when the
   * hard ceiling {@code arcadedb.server.httpQueryMaxResultRows} is what stopped it (issue #5719).
   * <p>
   * Two caps, two different answers, and the difference is who asked for it. {@code statedLimit} is what the
   * request, the query's own LIMIT or the configured default asked for: reaching it is an ordinary truncation,
   * reported with {@code truncated} and left to the client. The ceiling is what the operator asked for, on
   * behalf of every other tenant of the server: reaching it means the response the caller wanted cannot be
   * produced at all, and answering a truncated one instead would re-introduce the silent short answer issue
   * #5711 removed - for the callers that state a limit of their own, who are exactly the ones the default cap
   * no longer protects against.
   * <p>
   * The ceiling therefore never shows up in a successful response: a 200 either carries everything within
   * {@code statedLimit} or was cut by {@code statedLimit} itself, which is why the caller reports
   * {@code statedLimit} back as the effective {@code limit} of the response. A caller that stated nothing can
   * never reach the refusal at all, because {@link #getDefaultRowLimit()} is already bounded by the ceiling and
   * so cannot produce a {@code statedLimit} above it.
   * <p>
   * One inexactness remains for the {@code graph} and {@code studio} serializers, where the cap counts graph
   * elements rather than rows: the element that reaches it is emitted whole, and an edge brings its two
   * endpoints, so a response can carry up to two elements more than the ceiling. It is bounded overshoot, not
   * unbounded: since #5719 the cap is tested inside a row's expansion as well as around it, so a single row
   * referring to arbitrarily many elements through one collection property - what {@code SELECT collect(...)}
   * produces - is cut at the cap like any other, and the cut is reported (see {@link #analyzeResultContent}).
   * <p>
   * The rows are charged to {@code heap} as they are added: the row cap bounds how many rows the response holds, not how large each
   * one is, so a response that does not fit the heap budget all the queries share is refused as it grows, with the error the other
   * operations that buffer answer.
   */
  protected SerializationOutcome serializeResultSetBounded(final Database database, final String serializer,
      final int statedLimit, final int maxResultRows, final JSONObject response, final ResultSet qResult,
      final boolean includeTypeHints, final ResponseHeap heap) {
    if (qResult == null)
      return SerializationOutcome.EMPTY;

    final int limit = applyMaxResultRows(statedLimit, maxResultRows);
    try {
      final SerializationOutcome outcome = serializeResultSet(database, serializer, limit, response, qResult,
          includeTypeHints, heap);
      if (limit != statedLimit && outcome.truncated())
        throw resultSetTooLarge(maxResultRows);
      // After the refusal, so a refused response computes no facets; before the close, which would discard them: the facets
      // count the matches the cap left unread as well
      reportFacets(database, response, qResult, includeTypeHints, heap);
      return outcome;
    } finally {
      qResult.close();
    }
  }

  /**
   * Resolves the row serializer for the streaming encoding, and refuses the two serializers that have no row
   * stream to give.
   * <p>
   * {@code graph} and {@code studio} do not serialize rows: they accumulate the whole result into one
   * {@code {vertices, edges[, records]}} document, deduplicating elements across rows and - for {@code studio} -
   * running an edge-completion pass over the finished vertex set afterwards. Neither is expressible one line at a
   * time, and emitting the aggregate as a single NDJSON line would stream nothing while claiming to. Refusing
   * with a 400 that names the alternative is the honest answer; the aggregate shapes stay available, unchanged,
   * on the buffered encoding.
   */
  protected static JsonSerializer ndJsonRowSerializer(final String serializer, final boolean includeTypeHints) {
    if ("graph".equals(serializer) || "studio".equals(serializer))
      throw new RequestRefusedBeforeExecutionException("Serializer '" + serializer + "' aggregates the whole result into a single "
          + "graph document and has no row stream: request it with 'Accept: application/json', or stream with "
          + "serializer 'record'");

    // Same two configurations serializeResultSet uses for its row-oriented branches, so a streamed row is
    // byte-identical to the row the buffered response would have put in its 'result' array.
    return JsonSerializer.createJsonSerializer()
        .setIncludeVertexEdges(!"record".equals(serializer))
        .setUseCollectionSize(false)
        .setUseCollectionSizeForEdges(false)
        .setIncludeTypeHints(includeTypeHints);
  }

  /**
   * Streams a result set to the client as newline-delimited JSON. The response is written in full here, so the
   * caller returns a {@code null} {@link ExecutionResponse}: {@link AbstractServerHttpHandler#handleRequest}
   * reads null as "the handler sent it itself", the same contract the SSE paths of
   * {@code PostServerCommandHandler} use.
   * <p>
   * Only one row is ever held in memory, which is the whole point: the buffered encoding builds the entire
   * {@link JSONArray} before the first byte leaves, so a large result is fully resident in the server heap
   * regardless of whether the client intends to read it all.
   * <p>
   * The hard ceiling {@code arcadedb.server.httpQueryMaxResultRows} applies here under exactly the rule
   * {@link #serializeResultSetBounded} uses: it refuses only when it actually cut the result short, never
   * merely because the caller stated a cap above it. That distinction matters because {@code statedLimit} is
   * raised to the query's own plan LIMIT, so {@code SELECT ... LIMIT 1000000} returning five rows states a cap
   * above the ceiling and is answered in full - and must be answered in full on both encodings. Since a 413
   * cannot be sent once a 200 is on the wire, the refusal is written in band as an {@code error} line with the
   * {@code stats} trailer withheld.
   * <p>
   * A failure raised after the stream has started cannot change the status code either, so it is reported in
   * band as an {@code error} line and the {@code stats} trailer is not written - which is how a consumer tells
   * an incomplete stream from a complete one.
   *
   * @param statedLimit the cap the request, the query's own LIMIT or the configured default asked for; {@code <= 0}
   *                    means unlimited
   *
   * @return how many rows reached the client and whether the cap cut the stream short, so the caller can log and
   *         record it exactly as it does for the buffered encoding
   */
  protected SerializationOutcome streamResultSetAsNdJson(final HttpServerExchange exchange, final Database database,
      final String serializer, final int statedLimit, final int maxResultRows, final ResultSet qResult,
      final boolean includeTypeHints) throws IOException {
    final JsonSerializer serializerImpl = ndJsonRowSerializer(serializer, includeTypeHints);

    // Same rule serializeResultSetBounded applies, and deliberately not a stricter one: the ceiling refuses a
    // request only when it actually cut the result short, never merely because the caller stated a cap above
    // it. statedLimit is raised to the query's own plan LIMIT, so a 'SELECT ... LIMIT 1000000' that returns
    // five rows states a cap above the ceiling and is answered in full on the buffered encoding - refusing it
    // here would have made the two encodings disagree about the same query.
    final int effectiveLimit = applyMaxResultRows(statedLimit, maxResultRows);
    final boolean ceilingLowered = effectiveLimit != statedLimit;

    exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, NdJsonResultStream.CONTENT_TYPE);
    // Proxies that buffer a response would defeat the encoding without saying so; the same header the SSE paths
    // set tells nginx and friends to pass the bytes straight through.
    exchange.getResponseHeaders().put(Headers.CACHE_CONTROL, "no-cache");
    exchange.getResponseHeaders().put(X_ACCEL_BUFFERING, "no");
    exchange.setStatusCode(200);
    int returned = 0;
    // Every write bounded (issue #7806): the stream grows with the result set, so a client that stops reading it
    // would otherwise hold this worker thread blocked in write() for as long as it keeps the connection open.
    try (final NdJsonResultStream stream = new NdJsonResultStream(streamedResponseOutput(exchange,
        () -> "the streamed result of a query on database '" + (database != null ? database.getName() : null) + "'"));
         // Declared after the stream so it is closed first: the timer must be gone before the stream is (issue #8565)
         final NdJsonKeepAlive keepAlive = NdJsonKeepAlive.start(exchange, stream, streamingKeepAliveInterval())) {
      final boolean truncated;
      // Only the row being written is held: it is charged to the heap budget and given back before the next one is read
      final ResponseHeap rowHeap = new ResponseHeap("streamed row");
      try {
        while (qResult != null && qResult.hasNext()) {
          final JSONObject row = serializerImpl.serializeResult(database, UndeclaredLinkedRIDs.checked(database, qResult.next()),
              rowHeap.encodingBudget(database));
          if (refusesLinkedRIDs(database, row))
            throw LinkedRecordsNotSupportedException.undeclared(LINKED_RIDS_HEADER);
          stream.writeRecord(row);
          rowHeap.close();
          ++returned;
          if (effectiveLimit > 0 && returned >= effectiveLimit)
            break;
        }
        // Exactly the probe the buffered path uses: the row that did not fit is deliberately left in the result
        // set, and its presence is what tells a truncated stream from one that ended on its own.
        truncated = qResult != null && effectiveLimit > 0 && returned >= effectiveLimit && qResult.hasNext();
      } catch (final RuntimeException e) {
        return streamFailed(exchange, database, stream, e, returned);
      } finally {
        rowHeap.close();
      }

      if (ceilingLowered && truncated) {
        // What the buffered path answers 413 for. A 200 is already on the wire, so the refusal goes in band and
        // the stats trailer is withheld - which is exactly how a consumer tells this from a complete stream.
        writeClassifiedError(exchange, stream, resultSetTooLarge(maxResultRows));
        return new SerializationOutcome(returned, true);
      }

      // After the probe, since computing the facets ends the rows, and after the refusal, so a refused stream computes none
      // and their JSON: a failure in either is answered with the in-band error line, never with a stream that just stops
      final JSONObject facetsJson;
      try {
        final FacetResults facets = qResult != null ? qResult.getFacets() : null;
        facetsJson = facets != null ? facetsJson(database, facets, includeTypeHints) : null;
        if (facetsJson != null && refusesLinkedRIDs(database, facetsJson))
          throw LinkedRecordsNotSupportedException.undeclared(LINKED_RIDS_HEADER);
      } catch (final RuntimeException e) {
        return streamFailed(exchange, database, stream, e, returned);
      }

      // statedLimit, not effectiveLimit: the buffered path reports the cap the caller stated and refuses outright
      // (413) when the ceiling actually cut the result, which the branch above answers in band. Reporting the
      // ceiling here made the two encodings disagree about the same untruncated query - 'SELECT ... LIMIT 1000000'
      // returning five rows said 1000000 buffered and the ceiling streamed (code review).
      // the facets ride in the trailer (final review B-M2): a client that predates them reads the three numbers and ignores the
      // member, where a line of its own would be an event it does not know and fail the stream after its last row
      stream.writeStats(statedLimit, returned, truncated, facetsJson);
      return new SerializationOutcome(returned, truncated);
    }
  }

  /** A failure after the 200 went out: logged, answered with the in-band error line, and no {@code stats} trailer. */
  private SerializationOutcome streamFailed(final HttpServerExchange exchange, final Database database,
      final NdJsonResultStream stream, final RuntimeException e, final int returned) throws IOException {
    LogManager.instance().log(this, Level.WARNING, "Error while streaming the result of a query on database '%s'",
        e, database != null ? database.getName() : null);
    writeClassifiedError(exchange, stream, e);
    return new SerializationOutcome(returned, false);
  }

  /**
   * Writes the in-band {@code error} line of a stream whose 200 is already on the wire: the body the buffered encoding
   * would have answered the same failure with - status, classified label in {@code error}, reported exception class,
   * {@code exceptionArgs} (issue #8235), and the {@code Retry-After} back-off as {@code retryAfter} (issue #8899) -
   * built by {@link #buildStreamedErrorLine} from {@link #classifyError}, the one classifier every handler answers
   * with, so the two encodings cannot disagree about what a failure is and the batch stream's line has the same members.
   * <p>
   * {@code message}, which the Java driver ({@code RemoteStreamingResultSet}) and older consumers read, follows the
   * buffered encoding's concealment rule (issue #8899, was #8875): outside production mode it is the failure's own
   * message (or its simple class name when it has none), exactly as it always was, and the cause chain travels in
   * {@code detail}; in production mode it is the classified label, since the raw text can carry file paths and
   * engine internals that the buffered body conceals for the same failure.
   */
  private void writeClassifiedError(final HttpServerExchange exchange, final NdJsonResultStream stream,
      final Throwable failure) throws IOException {
    final ErrorClassification classification = classifyError(failure);
    final JSONObject error = buildStreamedErrorLine(exchange, classification);
    // Set last, on purpose: 'message' is this stream's own member, not one of the buffered body's ('error' carries
    // the label there), so nothing built above uses the name and this cannot overwrite it.
    error.put("message", isVerbose(exchange, classification.reported()) ?
        failure.getMessage() != null ? failure.getMessage() : failure.getClass().getSimpleName() :
        classification.message());
    stream.writeError(error);
  }

  /**
   * @param includeTypeHints whether to emit the per-column {@code @props} type hint on non-element result rows
   *                         (issue #5812). Off by default on the HTTP surface: only a caller that must rebuild
   *                         the exact Java type of a projection/aggregate column - today the RemoteDatabase Java
   *                         driver - opts in by sending the {@code typeHints} request flag.
   * @param qResult          not null, and not closed here: {@link #serializeResultSetBounded} closes it after the facets
   */
  protected SerializationOutcome serializeResultSet(final Database database, final String serializer, final int limit,
      final JSONObject response, final ResultSet qResult, final boolean includeTypeHints, final ResponseHeap heap) {
    // Bound before the first row: the checks made while references are expanded need the command timeout of this database
    heap.encodingBudget(database);
    switch (serializer) {
    case "graph": {
      // SERIALIZES THE GRAPH ELEMENTS IN VERTICES AND EDGES
      final JsonGraphSerializer serializerImpl = JsonGraphSerializer
          .createJsonGraphSerializer()
          .setExpandVertexEdges(false);
      // Don't use collection size for edges - we want COLLECT(rel) to return edge objects, not counts
      serializerImpl.setUseCollectionSize(false)
          .setUseCollectionSizeForEdges(false);

      final Set<RID> includedVertices = new HashSet<>();
      final Set<Object> includedEdges = new HashSet<>();
      // The graph branch runs no edge-completion pass, so it does not distinguish query-result vertices from
      // edge endpoints: an unused set keeps the shared expansion helpers' signature uniform with the studio branch.
      final Set<RID> resultVertices = new HashSet<>();
      final JSONArray vertices = new JSONArray();
      final JSONArray edges = new JSONArray();

      // Set when the cap cut the expansion of one row's own references short. Kept separately from the
      // result-set probe below, which cannot see it: the expansion happens entirely while its row is the
      // current one, so nothing is left behind in the result set to give it away.
      boolean expansionCut = false;
      final ExpansionWalk walk = new ExpansionWalk(heap);

      while (qResult.hasNext()) {
        final Result row = UndeclaredLinkedRIDs.checked(database, qResult.next());
        walk.nextRow();

        if (row.isVertex()) {
          final Vertex v = row.getVertex().get();
          if (includedVertices.add(v.getIdentity()))
            putElement(vertices, serializeElement(database, serializerImpl, v, heap), heap);
        } else if (row.isEdge()) {
          addEdge(database, serializerImpl, includedEdges, edges, row.getEdge().get(), heap);
        } else if (analyzeResultContent(database, serializerImpl, includedVertices, resultVertices, includedEdges, vertices,
            edges, row, limit, heap, walk))
          expansionCut = true;

        if (limit > 0 && vertices.length() + edges.length() >= limit)
          break;
      }

      response.put("result", new JSONObject().put("vertices", vertices).put("edges", edges));
      final int serializedElements = vertices.length() + edges.length();
      return new SerializationOutcome(serializedElements,
          expansionCut || isTruncated(qResult, limit, serializedElements));
    }

    case "studio": {
      // USE BY STUDIO TO RENDER GRAPH AND TABLE AT THE SAME TIME
      final JsonGraphSerializer serializerImpl = JsonGraphSerializer.createJsonGraphSerializer()
          .setExpandVertexEdges(false);
      // Don't use collection size for edges - we want COLLECT(rel) to return edge objects, not counts (issue #3404)
      serializerImpl.setUseCollectionSize(false).setUseCollectionSizeForEdges(false);
      serializerImpl.setIncludeTypeHints(includeTypeHints);

      final Set<RID> includedVertices = new HashSet<>();
      final Set<Object> includedEdges = new HashSet<>();
      // Vertices the query returned in their own right (a vertex row, or a vertex reached through a non-element
      // row's property). The edge-completion pass below auto-connects only these - NOT the endpoints pulled in
      // just because a returned row was an edge - so an edge-only result set surfaces exactly the queried edges
      // and their endpoints, never the sibling edges that also run between those endpoints (ops #738).
      final Set<RID> resultVertices = new HashSet<>();
      final JSONArray vertices = new JSONArray();
      final JSONArray edges = new JSONArray();
      final JSONArray records = new JSONArray();
      // See the 'graph' branch above: an expansion the cap cut short is invisible to the result-set probe.
      boolean expansionCut = false;
      final ExpansionWalk walk = new ExpansionWalk(heap);

      while (qResult.hasNext()) {
        final Result row = UndeclaredLinkedRIDs.checked(database, qResult.next());
        walk.nextRow();

        try {
          // Always add to records without deduplication - UNWIND queries can legitimately
          // return the same RID multiple times with different values (issue #1582)
          records.put(serializerImpl.serializeResult(database, row, heap.encodingBudget(database)));

          if (row.isVertex()) {
            final Vertex v = row.getVertex().get();
            if (resultVertices.add(v.getIdentity()))
              heap.addIdentity();
            if (includedVertices.add(v.getIdentity()))
              putElement(vertices, serializeElement(database, serializerImpl, v, heap), heap);
          } else if (row.isEdge()) {
            final Edge e = row.getEdge().get();
            if (addEdge(database, serializerImpl, includedEdges, edges, e, heap)) {
              try {
                if (includedVertices.add(e.getIn())) {
                  putElement(vertices, serializeElement(database, serializerImpl, e.getInVertex(), heap), heap);
                }
                if (includedVertices.add(e.getOut())) {
                  putElement(vertices, serializeElement(database, serializerImpl, e.getOutVertex(), heap), heap);
                }
              } catch (RecordNotFoundException ex) {
                LogManager.instance().log(this, Level.SEVERE, "Record %s not found during serialization", ex.getRID());
              }
            }
          } else if (analyzeResultContent(database, serializerImpl, includedVertices, resultVertices, includedEdges, vertices,
              edges, row, limit, heap, walk))
            expansionCut = true;
        } catch (final QueryHeapBudgetExceededException | HeapLimitExceededException | TimeoutException | QueryTerminatedException
                       | LinkedRecordsNotSupportedException e) {
          // The response does not fit the heap budget, or its time is over: it fails as a whole, not as an element left out of it
          throw e;
        } catch (Exception e) {
          LogManager.instance().log(this, Level.SEVERE, "Error on serializing element (error=%s)", e.getMessage());
        }

        if (limit > 0 && records.length() >= limit)
          break;
      }

      // Probed before the edge-completion pass below, which does not consume the result set but must not be
      // allowed to hide whether rows were left behind.
      final boolean truncated = expansionCut || isTruncated(qResult, limit, records.length());

      // SURFACE EDGES THAT CONNECT TWO QUERY-RESULT VERTICES
      // Only vertices the query returned in their own right take part: an endpoint that entered the graph
      // solely because a returned row was an edge is not walked here, so a query that returns a single edge
      // does not drag in every sibling edge between its endpoints (ops #738).
      for (final Identifiable entry : resultVertices) {
        if (limit > 0 && vertices.length() + edges.length() >= limit)
          break;

        try {
          final Vertex vertex = entry.asVertex(true);

          final Iterable<Edge> vEdgesOut = vertex.getEdges(Vertex.DIRECTION.OUT);
          for (final Edge e : vEdgesOut)
            if (resultVertices.contains(e.getIn()))
              addEdge(database, serializerImpl, includedEdges, edges, e, heap);

          final Iterable<Edge> vEdgesIn = vertex.getEdges(Vertex.DIRECTION.IN);
          for (final Edge e : vEdgesIn)
            if (resultVertices.contains(e.getOut()))
              addEdge(database, serializerImpl, includedEdges, edges, e, heap);
        } catch (RecordNotFoundException e) {
          LogManager.instance().log(this, Level.SEVERE, "Vertex %s not found during serialization", e.getRID());
        }
      }

      response.put("result", new JSONObject().put("vertices", vertices).put("edges", edges).put("records", records));
      return new SerializationOutcome(records.length(), truncated);
    }

    case "record":
      return serializeRows(database, qResult, limit, response, JsonSerializer.createJsonSerializer()
          .setIncludeVertexEdges(false)
          .setUseCollectionSize(false)
          .setUseCollectionSizeForEdges(false)
          .setIncludeTypeHints(includeTypeHints), heap);

    default:
      return serializeRows(database, qResult, limit, response, JsonSerializer.createJsonSerializer()
          .setIncludeVertexEdges(true)
          .setUseCollectionSize(false)
          .setUseCollectionSizeForEdges(false)
          .setIncludeTypeHints(includeTypeHints), heap);
    }
  }

  /**
   * A graph element of the response. It can come from a row that only names it, so what it holds is checked here too, for a client that
   * does not read the RIDs of linked databases (issue #15819).
   */
  private static JSONObject serializeElement(final Database database, final JsonGraphSerializer serializerImpl, final Document element,
      final ResponseHeap heap) {
    UndeclaredLinkedRIDs.check(database, element);
    return serializerImpl.serializeGraphElement(element, heap.encodingBudget(database));
  }

  /**
   * Puts a graph element in its array, after charging the identity kept to tell it from the others to the heap budget the response is
   * built under. The element itself was charged while it was serialized.
   */
  private static void putElement(final JSONArray target, final JSONObject element, final ResponseHeap heap) {
    heap.addIdentity();
    target.put(element);
  }

  /**
   * Serializes a result set as a flat array of rows, stopping at {@code limit} rows (0 or less = unlimited).
   * Exactly {@code limit} rows are emitted when the cap bites: the row that does not fit is left in the
   * result set on purpose, and is what {@link #isTruncated} probes to tell a truncated response from a
   * complete one. Each row is charged to {@code heap} while it is serialized, so a response that does not fit the budget is
   * refused before the rest of it is built.
   */
  private static SerializationOutcome serializeRows(final Database database, final ResultSet qResult, final int limit,
      final JSONObject response, final JsonSerializer serializerImpl, final ResponseHeap heap) {
    final JSONArray result = new JSONArray();
    final JsonEncodingBudget budget = heap.encodingBudget(database);
    while (qResult.hasNext()) {
      final Result r = UndeclaredLinkedRIDs.checked(database, qResult.next());
      result.put(serializerImpl.serializeResult(database, r, budget));
      if (limit > 0 && result.length() >= limit)
        break;
    }
    response.put("result", result);
    return new SerializationOutcome(result.length(), isTruncated(qResult, limit, result.length()));
  }

  /**
   * True when the cap stopped the serialization with at least one row still pending in the result set.
   * <p>
   * That pending row comes from a different place on the two surfaces, and both are exact. The GET endpoint runs
   * the query as written, so a lazy result set still has rows of its own when the cap bites. The POST endpoints
   * hand the engine the cap as a bound on the rows the caller reads, which would otherwise make the engine stop at
   * exactly the cap and leave the truncation undetectable, so what they hand over is one row above it (see
   * {@link PostCommandHandler#truncationProbeLimit(int)}).
   */
  private static boolean isTruncated(final ResultSet qResult, final int limit, final int serialized) {
    return limit > 0 && serialized >= limit && qResult.hasNext();
  }

  /**
   * The containers the expansion of a row went through. Each nested one is expanded once per row, since expanding it again finds only
   * elements the response holds already. A row with no container inside another one allocates nothing.
   */
  protected static final class ExpansionWalk {
    private static final int CHECK_INTERVAL_MASK = 1023;

    private final ResponseHeap heap;
    private       Set<Object>  expanded;
    private       int          depth;
    private       int          entered;

    protected ExpansionWalk(final ResponseHeap heap) {
      this.heap = heap;
    }

    private void nextRow() {
      expanded = null;
      depth = 0;
    }

    /** Whether the container has to be expanded; {@link #leave} pairs a true answer only. */
    private boolean enter(final Object container) {
      if ((++entered & CHECK_INTERVAL_MASK) == 0)
        heap.checkStatement();
      if (depth > 0) {
        if (expanded == null)
          expanded = Collections.newSetFromMap(new IdentityHashMap<>());
        if (!expanded.add(container))
          return false;
      }
      ++depth;
      return true;
    }

    private void leave() {
      --depth;
    }
  }

  /**
   * Expands the graph elements a non-element row refers to into {@code vertices}/{@code edges}, stopping at the
   * element cap.
   *
   * @return {@code true} when the cap stopped the expansion with content still unexpanded, i.e. the response is
   * short of what the row referred to. The callers fold it into {@code truncated}, which is what keeps a cut
   * expansion reportable (issue #5711) and refusable against the hard ceiling (issue #5719): the row-level
   * probe cannot see it, because everything a row refers to is expanded while that row is the current one and
   * nothing is left behind in the result set for {@link #isTruncated} to find.
   */
  protected boolean analyzeResultContent(final Database database, final JsonGraphSerializer serializerImpl,
      final Set<RID> includedVertices, final Set<RID> resultVertices, final Set<Object> includedEdges,
      final JSONArray vertices, final JSONArray edges, final Result row, final int limit, final ResponseHeap heap,
      final ExpansionWalk walk) {
    for (final String prop : row.getPropertyNames()) {
      try {
        final Object value = row.getProperty(prop);
        if (value == null)
          continue;

        if (RID_PROPERTY.equals(prop) && RID.is(value)) {
          if (analyzePropertyValue(database, serializerImpl, includedVertices, resultVertices, includedEdges, vertices, edges,
              database.newRID(value.toString()), limit, heap, walk))
            return true;
        } else if (analyzePropertyValue(database, serializerImpl, includedVertices, resultVertices, includedEdges, vertices,
            edges, value, limit, heap, walk))
          return true;
      } catch (final QueryHeapBudgetExceededException | HeapLimitExceededException | TimeoutException | QueryTerminatedException
                       | LinkedRecordsNotSupportedException e) {
        // The response does not fit the heap budget, or its time is over: it fails as a whole, not as an element left out of it
        throw e;
      } catch (Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error on serializing collection element (error=%s)", e.getMessage());
      }
    }
    return false;
  }

  /**
   * @return {@code true} when the cap stopped the expansion of this value with content still unexpanded. See
   * {@link #analyzeResultContent}.
   */
  protected boolean analyzePropertyValue(final Database database, final JsonGraphSerializer serializerImpl,
      final Set<RID> includedVertices, final Set<RID> resultVertices, final Set<Object> includedEdges,
      final JSONArray vertices, final JSONArray edges, final Object value, final int limit, final ResponseHeap heap,
      final ExpansionWalk walk) {
    if (value instanceof Identifiable identifiable) {

      final DocumentType type;
      if (value instanceof Document document)
        type = document.getType();
      else {
        final RID rid = identifiable.getIdentity();
        type = database.getSchema().getTypeByBucketId(rid.getBucketId());
      }

      if (type instanceof LocalVertexType) {
        final RID rid = identifiable.getIdentity();
        if (!includedVertices.contains(rid)) {
          if (elementCapReached(vertices, edges, limit))
            return true;
          includedVertices.add(rid);
          putElement(vertices, serializeElement(database, serializerImpl, identifiable.asVertex(true), heap), heap);
        }
        // A vertex the query surfaced through a property is a result vertex, so the studio edge-completion
        // pass may connect it to the other result vertices (ops #738).
        if (resultVertices.add(rid))
          heap.addIdentity();
      } else if (type instanceof LocalEdgeType) {
        final Edge edge = identifiable.asEdge(true);
        // The key addEdge() files the edge under: a lightweight edge is not found by its RID (issue #14915)
        final Object key = edgeKey(edge);
        if (!includedEdges.contains(key)) {
          if (elementCapReached(vertices, edges, limit))
            return true;
          addEdge(database, serializerImpl, includedEdges, edges, edge, key, heap);
          try {
            if (includedVertices.add(edge.getIn())) {
              final Vertex inV = edge.getInVertex();
              putElement(vertices, serializeElement(database, serializerImpl, inV, heap), heap);
            }
            if (includedVertices.add(edge.getOut())) {
              final Vertex outV = edge.getOutVertex();
              putElement(vertices, serializeElement(database, serializerImpl, outV, heap), heap);
            }
          } catch (RecordNotFoundException e) {
            LogManager.instance().log(this, Level.SEVERE, "Error on loading connecting vertices for edge %s: vertex %s not found",
                edge.getIdentity(), e.getRID());
          }
        }
      }
    } else if (value instanceof Result result) {
      if (!walk.enter(result))
        return false;
      try {
        return analyzeResultContent(database, serializerImpl, includedVertices, resultVertices, includedEdges, vertices, edges,
            result, limit, heap, walk);
      } finally {
        walk.leave();
      }
    } else if (value instanceof TraversalPath path) {
      // A path's nodes and relationships, so the graph view draws a returned path, whether a MATCH pattern bound it or
      // a procedure yielded it (issue #9913)
      return analyzePropertyValue(database, serializerImpl, includedVertices, resultVertices, includedEdges, vertices, edges,
          path.toAlternatingList(), limit, heap, walk);
    } else if (value instanceof Collection<?> collection) {
      // The cap is tested for each element of the collection (in the branches above), not only between rows. One row
      // can refer to arbitrarily many graph elements through a single property - `SELECT collect(...)` returns exactly
      // one row whose value is the whole set - and a check that runs only between rows lets that one row expand whole,
      // past the cap, with nothing left in the result set to make the overshoot detectable (issue #5719).
      if (!walk.enter(collection))
        return false;
      try {
        for (final Iterator<?> it = collection.iterator(); it.hasNext(); ) {
          try {
            if (analyzePropertyValue(database, serializerImpl, includedVertices, resultVertices, includedEdges, vertices, edges,
                it.next(), limit, heap, walk))
              return true;
          } catch (final QueryHeapBudgetExceededException | HeapLimitExceededException | TimeoutException | QueryTerminatedException
                       | LinkedRecordsNotSupportedException e) {
            // The response does not fit the heap budget, or its time is over: it fails as a whole, not as an element left out of it
            throw e;
          } catch (Exception e) {
            LogManager.instance().log(this, Level.SEVERE, "Error on serializing collection element (error=%s)", e.getMessage());
          }
        }
      } finally {
        walk.leave();
      }
    }
    return false;
  }

  /**
   * Whether the response already holds {@code limit} graph elements, so a NEW element does not fit. Asked only before an element
   * that is not in the response yet: an element already in it adds nothing, so meeting it again cuts nothing (issue #14682).
   */
  private static boolean elementCapReached(final JSONArray vertices, final JSONArray edges, final int limit) {
    return limit > 0 && vertices.length() + edges.length() >= limit;
  }

  /**
   * The key an edge is filed under in {@code includedEdges}. A lightweight edge is keyed and sent under its element id
   * ({@link LightEdgeRID#toElementId()}), not its RID: that is the {@code #bucket:-1} marker every lightweight edge of the type
   * shares, so keyed by it parallel twins collapsed into one, and Studio, which keys its graph by {@code r}, drew one
   * lightweight edge per type (issue #14915).
   */
  private static Object edgeKey(final Edge edge) {
    final RID rid = edge.getIdentity();
    return rid instanceof LightEdgeRID light ? light.toElementId() : rid;
  }

  /**
   * Appends {@code edge} to {@code edges} unless it is already there, and answers whether it did.
   */
  private static boolean addEdge(final Database database, final JsonGraphSerializer serializerImpl, final Set<Object> includedEdges, final JSONArray edges,
      final Edge edge, final ResponseHeap heap) {
    return addEdge(database, serializerImpl, includedEdges, edges, edge, edgeKey(edge), heap);
  }

  /**
   * @param key the {@link #edgeKey} of {@code edge}, for a caller that already computed it
   */
  private static boolean addEdge(final Database database, final JsonGraphSerializer serializerImpl, final Set<Object> includedEdges, final JSONArray edges,
      final Edge edge, final Object key, final ResponseHeap heap) {
    if (!includedEdges.add(key))
      return false;
    final JSONObject json = serializeElement(database, serializerImpl, edge, heap);
    if (key instanceof String elementId)
      json.put("r", elementId);
    putElement(edges, json, heap);
    return true;
  }

  /**
   * Returns the parameters as the positional {@code Object[]} the Java remote client means by a map keyed exactly {@code "0"} to
   * {@code "n-1"}, otherwise as the map itself. A map that mixes {@code "0"} with other keys, or has a gap, used to become an array
   * of {@code size()} slots, so a named key was bound to {@code null} and a key past the size was lost without a word (issue
   * #14924); as a map, the engine binds {@code ?} from {@code "0"} and refuses a placeholder with no key (#11098). An openCypher
   * array is read as name/value pairs, so one that cannot be pairs ({@code {"0": 1}} for {@code $0}) is passed as the map too.
   */
  protected Object mapParams(final String language, final Map<String, Object> paramMap) {
    if (paramMap == null)
      return Collections.emptyMap();

    final int size = paramMap.size();
    if (size == 0)
      return paramMap;

    final Object[] array = new Object[size];
    for (int i = 0; i < size; ++i) {
      final String key = String.valueOf(i);
      if (!paramMap.containsKey(key))
        return paramMap;
      array[i] = paramMap.get(key);
    }

    if (("opencypher".equalsIgnoreCase(language) || "cypher".equalsIgnoreCase(language)) && !isNameValuePairs(array))
      return paramMap;
    return array;
  }

  private static boolean isNameValuePairs(final Object[] array) {
    if (array.length % 2 != 0)
      return false;
    for (int i = 0; i < array.length; i += 2)
      if (!(array[i] instanceof String))
        return false;
    return true;
  }

  /**
   * Hard ceiling on nested {@code Map}/{@code List} depth that {@link #decodeTypedJsonMarker}
   * traverses, mostly to avoid {@link StackOverflowError} on a hostile or accidentally-deep JSON
   * payload. The HTTP JSON parser already imposes its own limits, but the decoder runs after the
   * parser and only inherits whatever shape arrived; a defensive guard here keeps the contract
   * explicit. 32 levels is well past anything a real query parameter would carry.
   */
  private static final int MAX_TYPED_MARKER_DEPTH = 32;

  /**
   * Decodes typed JSON markers in {@code paramMap} into the Java value JSON cannot carry, so a parameter sent over HTTP
   * is bound with the type the embedded API binds it with. Returns the original map reference when nothing was rewritten.
   * <ul>
   * <li>{@code $bytes}: standard or URL-safe base64 (RFC 4648 sections 4 and 5) to {@code byte[]}</li>
   * <li>{@code $int8}: a {@link List} of {@link Number}, {@code float[]}, {@code double[]}, {@code int[]}, or
   * {@code long[]} of values in {@code [-128, 127]} to {@code byte[]}, to route int8 query vectors through the
   * encoding-aware vector path (#4135)</li>
   * <li>{@code $date}: an ISO-8601 date to {@link LocalDate} (issue #10908)</li>
   * <li>{@code $rid}: a record id ({@code #12:0}) to a {@link RID}, so it is bound as a link rather than as text</li>
   * <li>{@code $decimal}: the decimal text of a {@link BigDecimal}, scale included, rather than a JSON number a parser reads
   * as a double</li>
   * <li>{@code $datetime}: epoch milliseconds to a {@link Date}</li>
   * <li>{@code $double}, {@code $float}: {@code NaN}, {@code PosInfinity} or {@code NegInfinity} (the spelling of
   * {@link NonFiniteNumbers}) to the non-finite {@link Double} or {@link Float}, which JSON has no number for</li>
   * <li>{@code $localDateTime}, {@code $instant}, {@code $zonedDateTime}: ISO-8601 text to {@link LocalDateTime},
   * {@link Instant} and {@link ZonedDateTime}, nanoseconds and zone kept</li>
   * <li>{@code $localTime}, {@code $offsetTime}: ISO-8601 text to {@link LocalTime} and {@link OffsetTime} (issue #13937)</li>
   * </ul>
   * The last five date-time markers are what the Java remote client sends for those types (issue #12187): as plain JSON they
   * reached the engine as a STRING, a DOUBLE and LONG epoch milliseconds. The two time markers are the same for a time of day,
   * which reached it as a STRING.
   * <p>
   * A marker that does not decode is refused with a {@link RequestRefusedBeforeExecutionException}: it is read from the request
   * alone, so it fails before a statement reaches the engine and must leave the session's transaction as it was (issue #9852).
   */
  protected static Map<String, Object> decodeTypedJsonMarkers(final Map<String, Object> paramMap) {
    if (paramMap == null || paramMap.isEmpty())
      return paramMap;
    Map<String, Object> result = null;
    for (final Map.Entry<String, Object> entry : paramMap.entrySet()) {
      final Object original = entry.getValue();
      final Object decoded = decodeTypedJsonMarker(original, 0);
      if (decoded != original && result == null) {
        result = new LinkedHashMap<>(paramMap);
      }
      if (result != null)
        result.put(entry.getKey(), decoded);
    }
    return result != null ? result : paramMap;
  }

  /**
   * {@link #decodeTypedJsonMarkers(Map)} for one value that is not a request parameter: a marker, or a map or a list holding
   * markers, is decoded into the Java value it stands for, and anything else is returned as it is. It is how a property of a line
   * of the batch endpoint reads the markers the remote client writes there (issue #13936). A malformed marker is refused with a
   * {@link RequestRefusedBeforeExecutionException}.
   */
  public static Object decodeTypedJsonValue(final Object value) {
    return decodeTypedJsonMarker(value, 0);
  }

  private static Object decodeTypedJsonMarker(final Object value, final int depth) {
    if (depth > MAX_TYPED_MARKER_DEPTH)
      throw new RequestRefusedBeforeExecutionException(
          "Parameter nesting exceeds " + MAX_TYPED_MARKER_DEPTH + " levels - typed-marker decoder refuses to recurse further.");
    if (value instanceof Map<?, ?> m && m.size() == 1) {
      final Map.Entry<?, ?> only = m.entrySet().iterator().next();
      if ("$bytes".equals(only.getKey()))
        return decodeBytesMarker(only.getValue());
      if ("$int8".equals(only.getKey()))
        return decodeInt8Marker(only.getValue());
      if ("$date".equals(only.getKey()))
        return decodeDateMarker(only.getValue());
      if ("$rid".equals(only.getKey()))
        return decodeRidMarker(only.getValue());
      if ("$decimal".equals(only.getKey()))
        return decodeDecimalMarker(only.getValue());
      if ("$datetime".equals(only.getKey()))
        return decodeDateTimeMarker(only.getValue());
      if ("$double".equals(only.getKey()))
        return decodeNonFiniteMarker("$double", only.getValue());
      if ("$float".equals(only.getKey()))
        // Narrowing keeps the three values exactly: NaN stays NaN and an infinity keeps its sign
        return decodeNonFiniteMarker("$float", only.getValue()).floatValue();
      if ("$localDateTime".equals(only.getKey()))
        return decodeTemporalMarker("$localDateTime", only.getValue(), LocalDateTime::parse);
      if ("$instant".equals(only.getKey()))
        return decodeTemporalMarker("$instant", only.getValue(), Instant::parse);
      if ("$zonedDateTime".equals(only.getKey()))
        return decodeTemporalMarker("$zonedDateTime", only.getValue(), ZonedDateTime::parse);
      if ("$localTime".equals(only.getKey()))
        return decodeTemporalMarker("$localTime", only.getValue(), LocalTime::parse);
      if ("$offsetTime".equals(only.getKey()))
        return decodeTemporalMarker("$offsetTime", only.getValue(), OffsetTime::parse);
    }
    if (value instanceof Map<?, ?> m) {
      Map<String, Object> rewritten = null;
      int idx = 0;
      for (final Map.Entry<?, ?> entry : m.entrySet()) {
        final Object key = entry.getKey();
        if (!(key instanceof String sk))
          throw new RequestRefusedBeforeExecutionException(
              "Parameter map keys must be strings, found " + (key == null ? "null" : key.getClass().getSimpleName()));
        final Object original = entry.getValue();
        final Object decoded = decodeTypedJsonMarker(original, depth + 1);
        if (decoded != original && rewritten == null) {
          rewritten = new LinkedHashMap<>(m.size());
          int j = 0;
          for (final Map.Entry<?, ?> prior : m.entrySet()) {
            if (j == idx)
              break;
            rewritten.put((String) prior.getKey(), prior.getValue());
            j++;
          }
        }
        if (rewritten != null)
          rewritten.put(sk, decoded);
        idx++;
      }
      return rewritten != null ? rewritten : value;
    }
    if (value instanceof List<?> list) {
      List<Object> rewritten = null;
      for (int i = 0; i < list.size(); i++) {
        final Object original = list.get(i);
        final Object decoded = decodeTypedJsonMarker(original, depth + 1);
        if (decoded != original && rewritten == null) {
          rewritten = new ArrayList<>(list.size());
          for (int j = 0; j < i; j++)
            rewritten.add(list.get(j));
        }
        if (rewritten != null)
          rewritten.add(decoded);
      }
      return rewritten != null ? rewritten : value;
    }
    return value;
  }

  /**
   * {@code $date} carries a calendar day as ISO-8601 text ({@code 2024-01-15}) and decodes to a {@link LocalDate}. A date sent as a
   * bare number is ambiguous (epoch days or epoch milliseconds) and a comparison reads it as days, so a {@code LocalDate} parameter
   * of the remote client would never match a DATE (issue #10908).
   */
  private static LocalDate decodeDateMarker(final Object payload) {
    if (!(payload instanceof String text))
      throw new RequestRefusedBeforeExecutionException(
          "Parameter '$date' value must be an ISO-8601 date string, found " + (payload == null ? "null" : payload.getClass().getSimpleName()));
    try {
      return LocalDate.parse(text);
    } catch (final DateTimeParseException e) {
      throw new RequestRefusedBeforeExecutionException("Parameter '$date' is not a valid ISO-8601 date: " + e.getMessage(), e);
    }
  }

  private static RID decodeRidMarker(final Object payload) {
    if (!(payload instanceof String text) || !RID.is(text))
      throw new RequestRefusedBeforeExecutionException(
          "Parameter '$rid' value must be a record id such as '#12:0', found " + describeMarkerPayload(payload));
    try {
      return new RID(text);
    } catch (final NumberFormatException e) {
      // RID.is() only checks for digit runs: a bucket id beyond an int or a position beyond a long gets here
      throw new RequestRefusedBeforeExecutionException("Parameter '$rid' is not a valid record id: " + abbreviateMarkerText(text), e);
    }
  }

  /**
   * The decimal goes through the same limits as a JSON number token ({@link JSONObject#isSafeBigNumber(String)}): {@code 1E+999999999}
   * is a few bytes that {@code :p + 1} would expand into a billion digits, and a request has no other way to say it.
   */
  private static BigDecimal decodeDecimalMarker(final Object payload) {
    if (!(payload instanceof String text))
      throw new RequestRefusedBeforeExecutionException(
          "Parameter '$decimal' value must be the decimal number as a string, found " + describeMarkerPayload(payload));
    if (!JSONObject.isSafeBigNumber(text))
      throw new RequestRefusedBeforeExecutionException(
          "Parameter '$decimal' is too large: " + text.length() + " characters or an exponent beyond 1000");
    try {
      return new BigDecimal(text);
    } catch (final NumberFormatException e) {
      throw new RequestRefusedBeforeExecutionException("Parameter '$decimal' is not a valid decimal number: " + abbreviateMarkerText(text), e);
    }
  }

  /** {@code NaN}, {@code PosInfinity} or {@code NegInfinity}: the three doubles a JSON number cannot be, as {@link NonFiniteNumbers} spells them. */
  private static Double decodeNonFiniteMarker(final String marker, final Object payload) {
    final Double value = payload instanceof String text ? NonFiniteNumbers.decode(text) : null;
    if (value == null)
      throw new RequestRefusedBeforeExecutionException("Parameter '" + marker + "' value must be one of NaN, PosInfinity, NegInfinity, found "
          + (payload instanceof String text ? abbreviateMarkerText(text) : describeMarkerPayload(payload)));
    return value;
  }

  private static Date decodeDateTimeMarker(final Object payload) {
    // A JSON integer beyond the long range is a BigDecimal, whose longValue() would keep only the low 64 bits
    if (!(payload instanceof Integer || payload instanceof Long))
      throw new RequestRefusedBeforeExecutionException(
          "Parameter '$datetime' value must be epoch milliseconds as an integer, found " + describeMarkerPayload(payload));
    return new Date(((Number) payload).longValue());
  }

  private static Object decodeTemporalMarker(final String marker, final Object payload, final Function<String, Object> parser) {
    if (!(payload instanceof String text))
      throw new RequestRefusedBeforeExecutionException(
          "Parameter '" + marker + "' value must be an ISO-8601 string, found " + describeMarkerPayload(payload));
    try {
      return parser.apply(text);
    } catch (final DateTimeParseException e) {
      throw new RequestRefusedBeforeExecutionException("Parameter '" + marker + "' is not valid ISO-8601: " + e.getMessage(), e);
    }
  }

  private static String describeMarkerPayload(final Object payload) {
    return payload == null ? "null" : payload.getClass().getSimpleName();
  }

  /** A marker text as it goes into an error message: the request is bounded, but the answer need not repeat all of it. */
  private static String abbreviateMarkerText(final String text) {
    return text.length() <= 64 ? text : text.substring(0, 64) + "... (" + text.length() + " characters)";
  }

  private static byte[] decodeBytesMarker(final Object payload) {
    if (payload == null)
      throw new RequestRefusedBeforeExecutionException("Parameter '$bytes' value must be a base64 string, got null");
    if (!(payload instanceof String b64))
      throw new RequestRefusedBeforeExecutionException(
          "Parameter '$bytes' value must be a base64 string, found " + payload.getClass().getSimpleName());
    // Try standard base64 (RFC 4648 section 4) first; on failure retry with URL-safe (section 5)
    // so clients using - and _ in place of + and / are accepted transparently.
    try {
      return Base64.getDecoder().decode(b64);
    } catch (final IllegalArgumentException standardErr) {
      try {
        return Base64.getUrlDecoder().decode(b64);
      } catch (final IllegalArgumentException urlSafeErr) {
        throw new RequestRefusedBeforeExecutionException(
            "Parameter '$bytes' is not valid base64 (standard or URL-safe): " + standardErr.getMessage(), standardErr);
      }
    }
  }

  private static byte[] decodeInt8Marker(final Object payload) {
    // optimizeNumericArrays=true on the JSON parser may convert a JSON integer array into a
    // float[]/double[]; some callers may also pass int[] or long[]. Accept all four primitive
    // shapes and the boxed List<Number> form.
    if (payload instanceof List<?> list) {
      final byte[] out = new byte[list.size()];
      for (int i = 0; i < list.size(); i++) {
        final Object elem = list.get(i);
        if (!(elem instanceof Number n))
          throw new RequestRefusedBeforeExecutionException(
              "Parameter '$int8' element at index " + i + " must be a number, found "
                  + (elem == null ? "null" : elem.getClass().getSimpleName()));
        out[i] = toInt8(n.doubleValue(), i);
      }
      return out;
    }
    if (payload instanceof float[] floats) {
      final byte[] out = new byte[floats.length];
      for (int i = 0; i < floats.length; i++)
        out[i] = toInt8(floats[i], i);
      return out;
    }
    if (payload instanceof double[] doubles) {
      final byte[] out = new byte[doubles.length];
      for (int i = 0; i < doubles.length; i++)
        out[i] = toInt8(doubles[i], i);
      return out;
    }
    if (payload instanceof int[] ints) {
      final byte[] out = new byte[ints.length];
      for (int i = 0; i < ints.length; i++)
        out[i] = toInt8(ints[i], i);
      return out;
    }
    if (payload instanceof long[] longs) {
      final byte[] out = new byte[longs.length];
      for (int i = 0; i < longs.length; i++)
        out[i] = toInt8(longs[i], i);
      return out;
    }
    throw new RequestRefusedBeforeExecutionException(
        "Parameter '$int8' value must be an array of integers in [-128, 127], found "
            + (payload == null ? "null" : payload.getClass().getSimpleName()));
  }

  /** Rounds a numeric value to a signed byte, rejecting fractional or out-of-range inputs. */
  private static byte toInt8(final double v, final int index) {
    // v != Math.floor(v) catches NaN (NaN compared with anything is false, so != returns true)
    // and any value with a non-zero fractional part. Infinity slips through here but is caught by
    // the range check below since +/-Infinity exceeds [-128, 127].
    if (v != Math.floor(v))
      throw new RequestRefusedBeforeExecutionException(
          "Parameter '$int8' element at index " + index + " is not an integer value: " + v);
    if (v < -128.0 || v > 127.0)
      throw new RequestRefusedBeforeExecutionException(
          "Parameter '$int8' element at index " + index + " is out of byte range [-128, 127]: " + v);
    return (byte) v;
  }

  /**
   * Refuses to stream a statement that is not provably read-only (issue #7306, extended to
   * {@code GET /query} by issue #7571).
   * <p>
   * The reason that holds for every operation that can answer in the {@code application/x-ndjson} encoding is
   * the encoding itself: the status code is chosen and written before the first row, so a statement that fails
   * part-way through can no longer be reported as a failure. {@code streamResultSetAsNdJson} says so in band and
   * returns normally, which is the best a stream can do. For a statement that only reads, that is a complete
   * answer - it changed nothing, and the caller sees exactly the rows that were produced. For one that writes,
   * it is not: the caller is told 200 about work that half happened. Refusing up front, while a refusal can
   * still be a status code, is what keeps the streaming encoding from being a weaker contract than the buffered
   * one.
   * <p>
   * On {@code POST /command}, and on {@code POST /query} when the request asks for the auto-commit wrapper with
   * {@code autoCommit: true} - the wrapper is otherwise off for {@code POST /query} since #8775, like for
   * {@code GET /query} - it also closes two transactional hazards that {@code GET /query} does not have, since
   * {@code GetQueryHandler.requiresTransaction()} returns false:
   * <ul>
   * <li>A failure reported in band lets the auto-commit wrapper see a clean return, so it commits whatever the
   * half-executed statement already wrote. The buffered encoding propagates the exception and rolls back.</li>
   * <li>{@code database.transaction(..., retries)} re-runs the whole lambda when its own commit throws
   * {@link com.arcadedb.exception.NeedRetryException} or a duplicated-key conflict. The second attempt would
   * re-execute the statement and stream into an exchange whose 200, rows and trailer have already been written
   * and whose output stream is closed.</li>
   * </ul>
   * <p>
   * A statement whose language cannot analyze it is refused too: "not provably read-only" is the safe reading,
   * and the buffered encoding remains available for every case this turns away.
   * <p>
   * Cost, since this analyzes a statement the execution is about to parse again. For {@code sql} and
   * {@code opencypher} it is free: both resolve through a statement cache ({@code SQLQueryEngine.parse} is a
   * {@code StatementCache} lookup, {@code OpenCypherQueryEngine.analyze} a {@code CypherStatementCache} one)
   * that the execution repeats with the same key. {@code mongo}, {@code graphql} and {@code redis} classify
   * from the command text without parsing. {@code gremlin} and {@code sqlscript} do parse twice -
   * {@code ArcadeGremlin.parse()} builds the traversal, and {@code SQLScriptQueryEngine} says outright that it
   * has no script statement cache - which is the price of refusing before the first byte rather than after,
   * and is the price the two POST operations have already been paying since issue #7306.
   */
  protected static void requireStreamableStatement(final Database database, final String language,
      final String command) {
    boolean idempotent;
    try {
      final QueryEngine.AnalyzedQuery analyzed = database.getQueryEngine(language).analyze(command);
      // isIdempotent() is not quite "read-only". BACKUP DATABASE answers true - it mutates no record, and takes
      // the per-database maintenance slot rather than any record or page lock (issue #7443) - while writing a
      // whole archive to the server filesystem. Among the eight SQL statements that answer isIdempotent() true
      // it is the only one whose getOperationTypes() declares a write, which is what makes it the statement
      // that exposed both this gate's absence on GET /query (issue #7571) and the weakness of an idempotency
      // check on POST /command (issue #7306). So the declared operation types have to agree that nothing is
      // written, which is a property of the parsed statement rather than of the command text - 'backup
      // database' in any casing or spacing is caught.
      final Set<OperationType> operations = analyzed.getOperationTypes();
      idempotent = analyzed.isIdempotent() && !analyzed.isDDL() && !operations.contains(OperationType.CREATE)
          && !operations.contains(OperationType.UPDATE) && !operations.contains(OperationType.DELETE)
          && !operations.contains(OperationType.SCHEMA);
    } catch (final Exception e) {
      LogManager.instance().log(AbstractQueryHandler.class, Level.FINE,
          "Could not analyze a streamed statement in language '%s'; refusing to stream it", e, language);
      idempotent = false;
    }

    if (!idempotent)
      throw new RequestRefusedBeforeExecutionException("The streaming encoding is available only for a read-only statement, "
          + "because its rows reach the client before the statement has finished: run this one with "
          + "'Accept: application/json'");
  }

  /**
   * Refuses a streamed {@code EXPLAIN}, the result-set counterpart of {@link #requireStreamableStatement}.
   * <p>
   * Checked on the result set rather than on the command text because only the result set says so: the statement
   * can be nested in a script. The plan belongs in the buffered envelope's {@code explain} and
   * {@code explainPlan} properties, which a stream of rows and a stats trailer has nowhere to put - so a streamed
   * EXPLAIN would either carry the plan as a row that no {@code NdJsonQueryEvent} consumer knows how to read, or
   * drop the one thing the caller asked for.
   *
   * @throws IllegalArgumentException when the result set is an EXPLAIN plan rather than rows
   */
  protected static void requireStreamableResultSet(final ResultSet qResult) {
    if (qResult instanceof ExplainResultSet)
      throw new IllegalArgumentException(EXPLAIN_NOT_STREAMABLE);
  }

  /**
   * Drains the single row an {@link ExplainResultSet} carries and returns the plan it describes.
   * <p>
   * Draining is what makes the buffered {@code result} array empty: the plan travels in the envelope, and leaving
   * the row in would put the same information in two places in two shapes. {@code GET /query} used to skip this
   * branch entirely, so its answer was that row serialized as if it were a record (issue #7575).
   */
  protected static ExecutionPlan drainExplainResultSet(final ResultSet qResult) {
    final ExecutionPlan plan = qResult.getExecutionPlan().orElseThrow(
        () -> new IllegalStateException("EXPLAIN produced no execution plan"));
    while (qResult.hasNext())
      qResult.next();
    return plan;
  }

  /** Lifts a plan into the buffered response envelope, as text and as the structured form. */
  protected static void reportExplainPlan(final JSONObject response, final ExecutionPlan plan) {
    response.put("explain", plan.prettyPrint(0, 2));
    response.put("explainPlan", plan.toResult().toJSON());
  }
}
