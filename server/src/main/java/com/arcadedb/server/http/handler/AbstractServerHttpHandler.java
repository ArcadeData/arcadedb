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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.ProtocolContext;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.timeseries.TimeSeriesWalkCoarsenedException;
import com.arcadedb.exception.*;
import com.arcadedb.index.IndexBuildRefusedException;
import com.arcadedb.index.fulltext.FullTextQueryParseException;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.sql.executor.CommandTimeoutOverride;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.schema.trigger.TriggerExecutionException;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.BackupRefusedException;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.DatabaseAlreadyExistsException;
import com.arcadedb.server.ErrorConcealment;
import com.arcadedb.server.ForwardedRequestIdContext;
import com.arcadedb.server.HAReplicatedDatabase;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.LeaderForwardContext;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.server.http.ClusterAuthSessionResolver;
import com.arcadedb.server.http.Http2ReadTimeoutLift;
import com.arcadedb.server.http.Http2StreamReset;
import com.arcadedb.server.http.HttpAuthSession;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.HttpSessionException;
import com.arcadedb.server.http.HttpSessionManager;
import com.arcadedb.server.http.IdempotencyCache;
import com.arcadedb.server.http.JsonHeapReservation;
import com.arcadedb.server.http.RequestBodyTooSlowException;
import com.arcadedb.server.http.RequestRefusedBeforeExecutionException;
import com.arcadedb.server.http.RequestStillInFlightException;
import com.arcadedb.server.http.RequestBodyTooLargeException;
import com.arcadedb.server.http.RequestOriginPolicy;
import com.arcadedb.server.http.ResultSetTooLargeException;
import com.arcadedb.server.http.RetryLaterException;
import com.arcadedb.server.http.UnsupportedContentEncodingException;
import com.arcadedb.server.monitor.DatabaseTagBudget;
import com.arcadedb.server.monitor.DroppedDatabaseMetrics;
import com.arcadedb.server.security.ApiTokenConfiguration;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.ServerSettingRefusedException;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.security.ServerSecurityUser;
import com.arcadedb.server.security.UserAlreadyExistsException;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.observation.Observation;
import io.micrometer.observation.transport.RequestReplyReceiverContext;
import io.undertow.io.IoCallback;
import io.undertow.io.Sender;
import io.undertow.server.Connectors;
import io.undertow.server.HttpHandler;
import io.undertow.server.HttpServerExchange;
import io.undertow.server.RequestTooBigException;
import io.undertow.util.AttachmentKey;
import io.undertow.util.HeaderValues;
import io.undertow.util.Headers;
import io.undertow.util.HttpString;
import io.undertow.util.Methods;
import io.undertow.util.PathTemplateMatch;
import io.undertow.util.Protocols;
import io.undertow.util.StatusCodes;
import org.xnio.IoUtils;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Deque;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.logging.Level;

public abstract class AbstractServerHttpHandler implements HttpHandler {
  /** Shared answer of {@link #readRequestBody} for a request that carries no body at all. */
  private static final byte[] EMPTY_REQUEST_BODY = new byte[0];
  /**
   * Read granularity of {@link #readRequestBody} for a body that declares no length, or one the server does not
   * reserve up front. Also the most the cap can be overshot in heap before the refusal fires, since the check runs
   * once per read rather than once per byte.
   */
  private static final int    REQUEST_BODY_READ_BUFFER_SIZE = 8192;
  /**
   * How much more of a body refused over {@code arcadedb.server.httpBodyContentMaxSize} is read and discarded after the
   * 413, so a client that sends a moderately larger body finishes it and keeps its connection (issue #8081). Past it the
   * request is cut off. See {@link #DISCARD_REFUSED_BODY_THEN_END_EXCHANGE}.
   */
  static final long           REFUSED_BODY_DISCARD_BUDGET   = 4L * 1024L * 1024L;
  /**
   * How long the discard of {@link #REFUSED_BODY_DISCARD_BUDGET} may take: a client that drips its body stays under the
   * byte budget, and it holds the worker reading it. Checked between reads, so the bound is this plus one socket read
   * timeout ({@code arcadedb.network.socketTimeout}).
   */
  static final long           REFUSED_BODY_DISCARD_MAX_NANOS = TimeUnit.SECONDS.toNanos(10);
  /**
   * The most {@link #readRequestBody} pre-allocates for a body on the strength of its {@code Content-Length}
   * header alone. A larger body still arrives intact - the buffer grows - it is only the head start that stops
   * here.
   */
  private static final int    MAX_PRESIZED_REQUEST_BODY     = 1024 * 1024;
  // The longest parser verdict told to a client or logged for a body that did not parse (issue #10395)
  private static final int    MAX_PARSE_FAILURE_LENGTH      = 200;
  // The parser's own verdict, "End of input at line 1 column 13": a few words, then where it stopped. Anchored at the start and
  // without a colon or a quote in the words, so "Not a JSON Object: <the body>" never matches, whatever the body holds. The
  // " path $.name" the parser appends is left out: it names a member of the body
  private static final Pattern PARSE_POSITION               = Pattern.compile("^[A-Za-z .()']+ at line \\d+ column \\d+");

  // Raw request body, kept on the exchange for the handlers that need the text rather than the JSONObject
  // parsed from it: the request body is consumed once and cannot be read again from the exchange.
  public static final AttachmentKey<String> RAW_PAYLOAD = AttachmentKey.create(String.class);

  /**
   * The command text of the request exactly as the caller sent it, put by the handlers that run a command. The position of a
   * syntax error is where the parser saw it, in a text the server has trimmed and the engine may have stripped further, and
   * the client wants it in the text it typed: it is rebased onto this one before it is sent (issue #15691).
   */
  public static final AttachmentKey<String> COMMAND_TEXT = AttachmentKey.create(String.class);
  /**
   * The command text as the server handed it to the engine, put when the handler changed what the caller sent: a script gets
   * the closing semicolon it lacks. A failure of that statement names this text, not {@link #COMMAND_TEXT}, and is still the
   * refusal of the caller's own statement (issue #15765).
   */
  public static final AttachmentKey<String> ENGINE_COMMAND_TEXT = AttachmentKey.create(String.class);
  /**
   * The id the statement of this request has on the cluster peer that forwarded it here, from
   * {@link LeaderForwardContext#FORWARDED_QUERY_HEADER} under a valid cluster token (issue #9689).
   */
  private static final AttachmentKey<String> FORWARDED_QUERY_ID = AttachmentKey.create(String.class);
  /** Set for a peer's forward that carries {@link LeaderForwardContext#FORWARDED_NO_DEFAULT_LIMIT_HEADER}. */
  static final AttachmentKey<Boolean>      FORWARDED_NO_DEFAULT_LIMIT = AttachmentKey.create(Boolean.class);
  /** Set for a peer's forward that carries {@link LeaderForwardContext#FORWARDED_STORED_CODE_HEADER}. */
  static final AttachmentKey<Boolean>      FORWARDED_STORED_CODE      = AttachmentKey.create(Boolean.class);
  /**
   * Set when the principal of this request was resolved from the forwarded-user header under a valid cluster token, rather than
   * from an {@code Authorization} header (issue #15642). Such a caller has no credential another node could check, so a node that
   * forwards the request on has to name the principal again: {@link LeaderCommandForwarder} reads this. It is set here, after the
   * token has been validated, and never derived from the headers by the reader, which would trust a name nothing proved.
   */
  static final AttachmentKey<Boolean> PRINCIPAL_NAMED_UNDER_CLUSTER_TOKEN = AttachmentKey.create(Boolean.class);
  /**
   * Key under which the HTTP request's {@link Observation.Context} carries the raw request path (issue #7295), so an
   * attached tracer can decide - before any span exists - to leave a request untraced, e.g. the readiness and health
   * probes. It is a plain context entry, never a key value: key values become span attributes and meter tags, and the
   * raw path is client-controlled.
   */
  public static final String OBSERVATION_REQUEST_PATH = "arcadedb.http.request.path";
  // Request body parsed as a top-level JSON array (issue #5415). A JSON array is a legitimate request body,
  // but it is not a JSONObject, so it cannot travel in the `payload` argument of execute(). It is parsed
  // once by the shared request pipeline and attached here, where a handler reads it back with
  // getPayloadAsArray(exchange) - keeping the single execute() entry point, and with it every wrapper the
  // handler hierarchy layers on top of it (database resolution, authorization, session and transaction
  // handling in DatabaseAbstractHandler).
  public static final AttachmentKey<JSONArray> ARRAY_PAYLOAD = AttachmentKey.create(JSONArray.class);

  // The two authentication schemes of an Authorization header. Public with hasAuthorizationScheme, so every reader of the
  // header (the logout handler, the leader forwarder, the gRPC interceptor, the snapshot endpoint) matches them one way
  public static final String AUTHORIZATION_BASIC  = "Basic";
  public static final String AUTHORIZATION_BEARER = "Bearer";
  /** The error of the 401 a node answers a peer that names a user it does not know. The peer recognizes it by this text. */
  public static final String UNKNOWN_FORWARDED_USER = "Unknown forwarded user";
  // The importer's wrapper (the integration module is reached by name, as ServerControlPlane reaches the importer)
  private static final String IMPORTER_WRAPPER_CLASS = "com.arcadedb.integration.importer.ImportException";
  // How many levels of a cause chain classifyError follows: no failure the engine builds is wrapped that deep, and a chain
  // that loops on itself must not hang the answer
  private static final int    MAX_CAUSE_WALK_DEPTH   = 16;
  // Cached once: tryFromString scans/validates the header name, wasteful to repeat on every request.
  private static final HttpString REQUEST_ID_HEADER = HttpString.tryFromString(IdempotencyCache.HEADER_REQUEST_ID);
  private static final HttpString REPLAY_PROTECTION_HEADER = HttpString.tryFromString(IdempotencyCache.HEADER_REPLAY_PROTECTION);
  protected static final String   EVENT_STREAM_CONTENT_TYPE = "text/event-stream";
  private static final HttpString X_ACCEL_BUFFERING_HEADER  = HttpString.tryFromString("X-Accel-Buffering");
  private static final HttpString CSP_HEADER                = HttpString.tryFromString("Content-Security-Policy");
  private static final HttpString CSP_REPORT_ONLY_HEADER    = HttpString.tryFromString("Content-Security-Policy-Report-Only");
  /**
   * The directives that govern an inline {@code <script>} element, narrowest first: the first one a policy declares is the
   * one the browser consults (issue #9966). {@code script-src-attr} governs inline event handlers, not elements.
   */
  private static final String[]   INLINE_SCRIPT_DIRECTIVES  = { "script-src-elem", "script-src", "default-src" };
  /** The last policy reported as refusing every script, so the warning is logged once per configured policy. */
  private static volatile String  lastRefusingPolicyReported;
  // Response header set by session-establishing routes (e.g. /begin). Its presence means the response
  // is session-scoped and must not be replayed from the idempotency cache (the session id would be lost).
  private static final HttpString SESSION_ID_HEADER = HttpString.tryFromString(HttpSessionManager.ARCADEDB_SESSION_ID);
  // The read-your-writes bookmark echo, cached for the same reason and because it is now looked up as well as
  // written: the response-commit listener of issue #7351 has to ask whether the eager emission already set it.
  /** The read-your-writes bookmark a response carries: the last Raft index the answering node had applied (issue #5845). */
  public static final String COMMIT_INDEX_HEADER_NAME = "X-ArcadeDB-Commit-Index";
  private static final HttpString COMMIT_INDEX_HEADER = HttpString.tryFromString(COMMIT_INDEX_HEADER_NAME);
  // Bounded wait for a concurrent identical retry to observe the in-flight winner's result. Caps worker-thread
  // blocking so a slow request cannot pile up retries: when the winner is still running at the end of it, the
  // retry is answered 409 + Retry-After instead of executing the request a second time (issue #8324).
  private static final long       IN_FLIGHT_WAIT_MS = 5_000L;
  // Seconds a retry refused because its twin is still executing is told to wait before asking again: derived
  // from the wait above, so retuning one cannot leave the header advertising a different back-off.
  private static final long       IN_FLIGHT_RETRY_AFTER_SECONDS = Math.max(1L, IN_FLIGHT_WAIT_MS / 1_000L);
  // The label of that refusal, the same whether this node refused the retry or relays the leader's refusal of it.
  private static final String     IN_FLIGHT_ERROR_LABEL         =
      "A request with the same " + IdempotencyCache.HEADER_REQUEST_ID + " is still executing";
  // The label of a write whose outcome could not be learned (issue #11887), the same on the node that handed it to the
  // replication and on a follower that forwarded it to the leader.
  private static final String     OUTCOME_UNKNOWN_ERROR_LABEL   =
      "Transaction outcome unknown: the write may have been applied, check before retrying it";
  private static final HttpString RETRY_AFTER_HEADER            = HttpString.tryFromString("Retry-After");
  // The Retry-After of a retryable 503 (issues #12440, #12441). At once for a refusal that clears by itself - a conflict whose
  // competing commit has already landed, a lock wait that ran out, a read a downsample overtook, a database reopened under the
  // request - so a client that reads the header, and not only the status, retries the way the Java client always has. One second,
  // the floor of the in-flight refusal above, for a server too busy to start the request, which is not helped by an immediate retry.
  static final         String     RETRY_AT_ONCE                 = "0";
  static final         String     RETRY_WHEN_LESS_BUSY          = "1";
  // The same back-off in band, on the error line of a streamed response that can no longer send the header (#8899).
  public static final  String     STREAMED_RETRY_AFTER_MEMBER   = "retryAfter";
  // Tags the forward-ordinal section of an idempotency key (issue #8323).
  private static final byte[]     FORWARD_ORDINAL_KEY_TAG = "forward-ordinal".getBytes(StandardCharsets.US_ASCII);
  // Ends that section: non-zero, so its input can never equal an untagged key's, which always ends in a zero byte.
  private static final byte       FORWARD_ORDINAL_KEY_END = (byte) 0x01;
  // Ends the idempotency key of a command forwarded for stored code: the digest is hexadecimal, so no other key can be equal to it.
  private static final String     STORED_CODE_KEY_SUFFIX  = "-stored-code";
  // Per-thread SHA-256 for the idempotency key: reused (reset) each call so the request hot path avoids the
  // JCA provider lookup of MessageDigest.getInstance() per request. SHA-256 is JCA-mandated, so init cannot
  // fail in practice; if it ever did the digest would be unusable, so we fail fast.
  private static final ThreadLocal<MessageDigest> SHA_256_DIGEST = ThreadLocal.withInitial(() -> {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (final NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is a JCA-mandated algorithm but was not found", e);
    }
  });
  // Upper bound on a client-supplied X-Request-Id we echo and log, to keep a hostile value bounded.
  private static final int        MAX_REQUEST_ID_LENGTH = 128;
  // Process-wide monotonic counter used, together with a per-thread random, to mint cheap correlation ids
  // when the client sends no X-Request-Id. Avoids the shared-SecureRandom cost of UUID.randomUUID() per request.
  private static final AtomicLong CORRELATION_ID_COUNTER = new AtomicLong();
  // Constant path tag used for any request that does not resolve to a route template (Studio "/"
  // static fallback, prefix handlers, 404 probes). Never echo the raw client URI as a tag value: it
  // is attacker-controlled and would register an unbounded number of permanent meters (issue #5025).
  private static final String     UNMATCHED_PATH_TAG = "unmatched";
  // Constant db tag used for any request whose {database} path parameter does not name a database this
  // server actually has. The parameter is a free path segment, so an unauthenticated caller can invent
  // one per request; echoing it verbatim registered a permanent percentile-histogram Timer per invented
  // name, the same unbounded heap growth #5025 fixed for the path tag (issue #6805).
  private static final String     UNKNOWN_DB_TAG     = "unknown";
  // Constant db tag substituted once the timer cache is full, so a database name churn (create/drop in a
  // loop) cannot grow the cache without bound either. The overflow tuple space is itself finite: the method is
  // one of the STANDARD_METHOD_TAGS or OTHER_METHOD_TAG, the path is a route template or UNMATCHED_PATH_TAG, and
  // the status is one the handlers answer with.
  private static final String     OVERFLOW_DB_TAG    = "other";
  // Constant method tag used for any request method outside STANDARD_METHOD_TAGS, so the tag takes a bounded set of
  // values like the path and db tags do.
  private static final String     OTHER_METHOD_TAG   = "OTHER";
  // The HTTP methods the "method" tag keeps as they are. The method token is case sensitive.
  private static final Set<String> STANDARD_METHOD_TAGS = Set.of("GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS",
      "TRACE", "CONNECT");
  // Maximum number of distinct values the "method" tag of arcadedb.http.requests can take: the standard methods
  // plus OTHER_METHOD_TAG. ArcadeDBServer.startMetrics() installs the matching MeterFilter from this constant, so
  // the registry-side bound and the normalisation above are one number rather than two independently-chosen ones.
  public static final  int        MAX_METHOD_TAG_VALUES = STANDARD_METHOD_TAGS.size() + 1;
  // Maximum number of distinct DATABASE NAMES allowed in the "db" tag of arcadedb.http.requests.
  // ArcadeDBServer.startMetrics() installs the matching MeterFilter from this constant, so the registry-side
  // bound and the cache-side bound below are one number rather than two independently-chosen ones. Far above
  // any realistic per-server database count.
  public static final  int        MAX_DB_TAG_VALUES  = 1_000;
  // Ceiling on the number of cached tuples: a MeterFilter can deny the meter but cannot stop computeIfAbsent
  // from retaining the key, so the cache needs a bound of its own. Sized as a multiple of MAX_DB_TAG_VALUES
  // so that a deployment with the maximum admissible number of databases still gets per-database RED
  // visibility across ten method/path/status combinations each before anything collapses onto
  // OVERFLOW_DB_TAG - the collapse is a backstop against unbounded growth, not a routine operating mode. At
  // roughly a hundred bytes per entry the whole cache is about a megabyte at the ceiling. Note this is a soft
  // ceiling: the size test and the computeIfAbsent are not one atomic step, so concurrent misses right at the
  // boundary can overshoot it by a bounded handful of entries before the collapse engages.
  private static final int        MAX_HTTP_REQUEST_TIMERS = MAX_DB_TAG_VALUES * 10;
  // The database names the "db" tag takes. The MeterFilter ArcadeDBServer.startMetrics() installs DENIES a meter whose db is a
  // name past these, and a denied meter records nothing, so the collapse onto OVERFLOW_DB_TAG has to engage at this number of
  // names and not only at MAX_HTTP_REQUEST_TIMERS cached tuples: between the two every request on a new database was left out of
  // the series, the "other" one included (issue #15077). The filter asks this same budget (databaseTagFilter), and a dropped
  // database gives its slot back (removeDatabaseTimers), so the names counted are the ones that have series now, not every name
  // the JVM ever saw. The values that name no database ("none", UNKNOWN_DB_TAG, OVERFLOW_DB_TAG) cost no budget.
  // Package-private for the test that fills it without registering a meter per name.
  static final         DatabaseTagBudget DATABASE_BUDGET = new DatabaseTagBudget(MAX_DB_TAG_VALUES);
  // Cache of resolved arcadedb.http.requests timers keyed by the bounded tag tuple
  // (method|path|status|db). Avoids rebuilding the Timer.Builder/Tags/Meter.Id and doing a registry
  // hash lookup on every request. The key space is bounded because every tag is low-cardinality: the
  // path is collapsed to a route template or the constant "unmatched", the method to a standard one or the
  // constant "OTHER", the status is one the handlers answer with, and db is either an existing database
  // name or the constant "unknown".
  private static final ConcurrentHashMap<String, Timer> HTTP_REQUEST_TIMERS = new ConcurrentHashMap<>();
  // Tracks the database whose DatabaseContext this request bound the authenticated principal onto in
  // checkAuthorizationOnDatabase, so handleRequest's finally can clear the binding on THIS pooled worker
  // thread (GHSA-c23x-pqcj-7hfm). Handler instances are shared across threads, so this per-thread marker
  // - not an instance field - is what makes the cleanup thread-safe and precise (clears only what was bound).
  private static final ThreadLocal<DatabaseInternal>    BOUND_PRINCIPAL_DB = new ThreadLocal<>();
  protected final HttpServer httpServer;

  public AbstractServerHttpHandler(final HttpServer httpServer) {
    this.httpServer = httpServer;
  }

  protected abstract ExecutionResponse execute(HttpServerExchange exchange, ServerSecurityUser user, JSONObject payload)
          throws Exception;

  /**
   * Maximum number of rows an endpoint serializes into a single response when the caller states no limit of its
   * own. A non-positive value means unlimited. Shared by every row-returning endpoint so one setting governs
   * them all (issue #5711).
   * <p>
   * Bounded by the hard ceiling, so a default configured above it (or left unlimited while the ceiling is not)
   * is lowered rather than refused. Without that clamp a deployment whose two settings disagree would answer a
   * caller that stated <i>nothing</i> with a 413: the cap it never asked for would exceed the ceiling, and the
   * refusal is meant for a caller that asked to go past it, never for one served by the default. What a
   * no-limit caller gets instead is the ordinary truncation it has always got, at the lower of the two values,
   * reported as usual with {@code truncated} (issue #5719).
   */
  protected int getDefaultRowLimit() {
    return applyMaxResultRows(
        httpServer.getServer().getConfiguration().getValueAsInteger(GlobalConfiguration.SERVER_HTTP_QUERY_DEFAULT_LIMIT),
        getMaxResultRows());
  }

  /**
   * Hard ceiling on the number of rows a single response may carry, whatever the caller asked for. A
   * non-positive value means unlimited (issue #5719).
   */
  protected int getMaxResultRows() {
    return httpServer.getServer().getConfiguration().getValueAsInteger(GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS);
  }

  /**
   * Sets the configured Content-Security-Policy on an HTML document response (issue #9681), or nothing when the
   * setting is empty. {@code inlineScriptSource} is a CSP source expression (a {@code 'sha256-...'} hash) the page
   * needs for its own inline script, or {@code null}: see {@link #allowInlineScript(String, String)}.
   */
  protected void setContentSecurityPolicy(final HttpServerExchange exchange, final String inlineScriptSource) {
    final ContextConfiguration config = httpServer.getServer().getConfiguration();
    String policy = config.getValueAsString(GlobalConfiguration.SERVER_HTTP_CONTENT_SECURITY_POLICY);
    if (policy == null || policy.isBlank())
      return;

    policy = policy.trim();
    if (inlineScriptSource != null)
      policy = allowInlineScript(policy, inlineScriptSource);

    final HttpString header = config.getValueAsBoolean(GlobalConfiguration.SERVER_HTTP_CONTENT_SECURITY_POLICY_REPORT_ONLY) ?
        CSP_REPORT_ONLY_HEADER :
        CSP_HEADER;
    exchange.getResponseHeaders().put(header, policy);
  }

  /**
   * Adds {@code source} to the directive the browser consults for an inline {@code <script>} element of a page served
   * with {@code policy}: the first one the policy declares of {@link #INLINE_SCRIPT_DIRECTIVES}, each of which replaces
   * the next for that element rather than adding to it (issue #9966). When only {@code default-src} is declared, a new
   * {@code script-src} carrying its sources is added instead, so the other resource types {@code default-src} governs are
   * left as they are. The policy is returned unchanged when:
   * <ul>
   * <li>it declares none of them: it places no limit on scripts;</li>
   * <li>that directive refuses every script ({@code 'none'}, or no source at all): appending a source would turn the
   * operator's refusal into a permission, since browsers ignore {@code 'none'} next to another source. The page's script
   * then does not run, which is what the operator asked for, and the log says so once;</li>
   * <li>it already lets the script run through {@code 'unsafe-inline'}, with no hash or nonce beside it: a hash added there
   * would make browsers ignore {@code 'unsafe-inline'} and refuse every other inline script the operator allowed;</li>
   * <li>it already carries {@code source}.</li>
   * </ul>
   */
  static String allowInlineScript(final String policy, final String source) {
    final String[] directives = policy.split(";");
    int governing = -1;
    int precedence = INLINE_SCRIPT_DIRECTIVES.length;
    for (int i = 0; i < directives.length; i++) {
      final String name = directiveName(directives[i].trim());
      for (int p = 0; p < precedence; p++)
        if (INLINE_SCRIPT_DIRECTIVES[p].equals(name)) {
          governing = i;
          precedence = p;
          break;
        }
    }

    if (governing < 0)
      return policy;

    final String directive = directives[governing].trim();
    final String name = INLINE_SCRIPT_DIRECTIVES[precedence];
    final String sources = directive.substring(name.length()).trim();
    if (refusesEveryScript(sources)) {
      if (!policy.equals(lastRefusingPolicyReported)) {
        lastRefusingPolicyReported = policy;
        LogManager.instance().log(AbstractServerHttpHandler.class, Level.WARNING,
            "The Content-Security-Policy refuses every script through '%s', so a page that needs its own inline script (the API "
                + "documentation at /api/v1/docs) cannot run it. Policy left as configured: %s", name, policy);
      }
      return policy;
    }
    if (allowsEveryInlineScript(sources) || containsSource(sources, source))
      return policy;

    if (!"default-src".equals(name)) {
      directives[governing] = directive + " " + source;
      return String.join("; ", trimAll(directives));
    }

    final String scriptSrc = "script-src " + sources + " " + source;
    final String joined = String.join("; ", trimAll(directives));
    return joined + "; " + scriptSrc;
  }

  /** Whether a source list allows no script at all: empty, or {@code 'none'} alone. */
  private static boolean refusesEveryScript(final String sources) {
    return sources.isEmpty() || "'none'".equalsIgnoreCase(sources);
  }

  /**
   * Whether a source list lets every inline script run: {@code 'unsafe-inline'} with no hash, nonce or
   * {@code 'strict-dynamic'} beside it, any of which makes browsers ignore it.
   */
  private static boolean allowsEveryInlineScript(final String sources) {
    boolean unsafeInline = false;
    for (final String token : sources.split("\\s+")) {
      final String lower = token.toLowerCase(Locale.ROOT);
      if ("'unsafe-inline'".equals(lower))
        unsafeInline = true;
      else if (lower.startsWith("'sha256-") || lower.startsWith("'sha384-") || lower.startsWith("'sha512-")
          || lower.startsWith("'nonce-") || "'strict-dynamic'".equals(lower))
        return false;
    }
    return unsafeInline;
  }

  private static boolean containsSource(final String sources, final String source) {
    for (final String token : sources.split("\\s+"))
      if (token.equals(source))
        return true;
    return false;
  }

  private static String directiveName(final String directive) {
    final int space = directive.indexOf(' ');
    return (space < 0 ? directive : directive.substring(0, space)).toLowerCase(Locale.ROOT);
  }

  private static String[] trimAll(final String[] directives) {
    return Arrays.stream(directives).map(String::trim).filter(d -> !d.isEmpty()).toArray(String[]::new);
  }

  /**
   * Lowers a row cap to the hard ceiling, so no caller can widen a single response past it: the value stated by
   * the caller (or by the query, or by the configured default) wins while it stays at or below the ceiling, and
   * an explicitly unlimited cap - {@code <= 0} - is bounded by it like any other. Returns the cap unchanged when
   * the ceiling is disabled, which is exactly what makes {@code applied != stated} the test for "the ceiling is
   * the one deciding here" that the callers use to answer 413 instead of reporting an ordinary truncation.
   */
  protected static int applyMaxResultRows(final int limit, final int maxResultRows) {
    if (maxResultRows <= 0)
      return limit;
    return limit <= 0 || limit > maxResultRows ? maxResultRows : limit;
  }

  /**
   * Refusal of a response the hard ceiling would not let through, worded identically on every endpoint that
   * enforces it. Names the setting so an operator reading only the error body knows which knob decided.
   */
  protected static ResultSetTooLargeException resultSetTooLarge(final int maxResultRows) {
    return new ResultSetTooLargeException(
        "The result exceeds the maximum of " + maxResultRows + " rows a single HTTP response may carry ("
            + GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS.getKey()
            + "): narrow the query, page it with a smaller 'limit', or raise the setting", maxResultRows);
  }

  /**
   * Validates a row limit that arrived as a JSON value and narrows it to an {@code int}. Every endpoint reading
   * a {@code limit} shares this so the same input gets the same answer: {@link Number#intValue()} truncates the
   * high bits, so {@code 3000000000} would arrive as a negative value and be read as "unlimited", silently
   * turning off the very cap the field governs (issue #5711). Out of range, NaN and a non-numeric value are all
   * client errors, mapped to HTTP 400 by the {@link IllegalArgumentException} arm below, and refused before anything reached the
   * engine, so they leave the session's transaction as it was (issue #9852).
   */
  protected static int requireIntLimit(final Object value, final String field) {
    if (!(value instanceof Number n))
      throw new RequestRefusedBeforeExecutionException("Field '" + field + "' must be an integer");
    final double magnitude = n.doubleValue();
    if (Double.isNaN(magnitude) || magnitude > Integer.MAX_VALUE || magnitude < Integer.MIN_VALUE)
      throw unusableLimit(field, null);
    // A limit with a fraction is not an integer either: intValue() cut 5.5 to 5 and answered the page of a limit nobody wrote, while
    // the same value in the query string of GET /query ("?limit=5.5") is refused. 5.0 is the integer 5 and stays accepted.
    // A token with more digits than a double holds (5.00000000000000001) arrives as a BigDecimal, whose double value is the integral
    // 5.0: its fraction is read from the decimal itself. Stripping its zeros is bounded by the JSON decoder, which builds a decimal
    // only from a token of at most 1000 characters (JSONObject.isSafeBigNumber). A fraction in a token of up to 17 significant digits
    // (5.0000000000000001) is rounded away by the decoder, which hands over the double 5.0: nothing is left to refuse here.
    if (n instanceof BigDecimal decimal ? decimal.stripTrailingZeros().scale() > 0 : magnitude != Math.rint(magnitude))
      throw unusableLimit(field, null);
    return n.intValue();
  }

  /**
   * Rejection of a row limit that is not an integer this server can apply, worded identically wherever the limit
   * arrives from so the surfaces report the same thing.
   */
  protected static RequestRefusedBeforeExecutionException unusableLimit(final String field, final Throwable cause) {
    return new RequestRefusedBeforeExecutionException(
        "Field '" + field + "' must be an integer between " + Integer.MIN_VALUE + " and " + Integer.MAX_VALUE, cause);
  }

  /**
   * Reads the request body as text. An override that returns {@code null} because the route streams its body
   * instead of buffering it must also override {@link #bodyReachesIdempotencyKey()} to say so: the body is a
   * field of the idempotency key, and a key built without it cannot tell two payloads of the same route apart
   * (issue #7381). An override that returns the body as BYTES says so through {@link #idempotencyBodyBytes}
   * instead (issue #7704).
   */
  protected String parseRequestPayload(final HttpServerExchange e) {
    if (!e.isInIoThread() && !e.isBlocking())
      RequestBodyBlockingExchange.start(e);

    if (!mustExecuteOnWorkerThread())
      LogManager.instance()
              .log(this, Level.SEVERE, "Error: handler must return true at mustExecuteOnWorkerThread() to read payload from request");

    final byte[] body = readRequestBody(e);
    return body == null ? null : decodeRequestBody(body);
  }

  /**
   * Decodes a request body as text in the database's charset, refusing one that is not valid in it.
   * <p>
   * {@code new String(bytes, charset)} replaces every malformed byte sequence with U+FFFD, which turned a body a client wrote
   * in another encoding (the declared {@code charset} of the Content-Type is not read, JSON is UTF-8) into a successful
   * request that stored replacement characters in place of the text: {@code "caf\xE9"} was written as {@code "caf\uFFFD"}
   * and the caller was answered 200. The decode below is the fast one; only a result holding a U+FFFD is decoded again,
   * strictly, to tell a replaced sequence from a U+FFFD the client really sent (which is valid UTF-8).
   *
   * @throws RequestRefusedBeforeExecutionException when the body has a byte sequence the charset cannot decode, mapped to a 400
   *                                                before anything reached the engine
   */
  static String decodeRequestBody(final byte[] body) {
    return decodeRequestBody(body, DatabaseFactory.getDefaultCharset());
  }

  /**
   * The same strict decode for a route that does not go through {@link #parseRequestPayload}: the line-protocol body of the
   * time series write route, plain or decompressed, was decoded with its own {@code new String(bytes, charset)} and stored
   * the same replacement characters (issue #14602).
   */
  static String decodeRequestBody(final byte[] body, final Charset charset) {
    final String text = new String(body, charset);
    if (text.indexOf('\uFFFD') < 0)
      return text;

    try {
      return charset.newDecoder().onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(body)).toString();
    } catch (final CharacterCodingException error) {
      throw new RequestRefusedBeforeExecutionException(
          "The request body is not valid " + charset.name() + " text (" + error.getMessage() + "): send the body as "
              + charset.name(), error);
    }
  }

  /**
   * Reads the whole request body into memory, refusing one that exceeds
   * {@code arcadedb.server.httpBodyContentMaxSize}. The single buffered reader of the HTTP server: every handler
   * that needs the body as text or as bytes goes through it, so the cap means the same thing on all of them.
   * <p>
   * It replaced {@code Receiver.receiveFullBytes}, which cannot enforce that cap. Undertow's receiver compares
   * its {@code maxBufferSize} against the DECLARED {@code Content-Length} only
   * ({@code BlockingReceiverImpl.receiveFullBytes}), so a body sent with {@code Transfer-Encoding: chunked} - or
   * an HTTP/2 POST with no {@code content-length} - was accumulated into a {@code ByteArrayOutputStream} with no
   * limit at all, and the declared-length check in {@code HttpServer.createBodySizeLimitHandler} could not see it
   * either, because {@code getRequestContentLength()} answers {@code -1} for it (issue #7772).
   * <p>
   * The cap is checked BEFORE the chunk that crosses it is buffered, so the heap this method can be made to hold
   * is the cap plus one read buffer, whatever the client sends. Refusing here rather than letting Undertow's
   * {@code MAX_ENTITY_SIZE} do it is what makes the refusal answerable: that ceiling is enforced inside the
   * request conduit, which terminates the exchange and closes the connection at the instant it is crossed, so a
   * handler reached afterwards has nothing left to write a response on. It is also frozen at the value read when
   * the server was built, while this one is re-read per request - so it is left off entirely and this is the
   * enforcement, not a second line behind one. See the note in {@code HttpServer.buildUndertowServer}.
   *
   * <p>
   * The body has to arrive at the minimum rate of {@link RequestBodyTransferRate}.
   *
   * @return the body, or {@code null} when it could not be read and a 500 has already been sent
   *
   * @throws UncheckedIOException wrapping a {@link RequestTooBigException} when the body exceeds the cap;
   *                              {@link #sendMappedErrorResponse} answers it with the documented JSON 413
   */
  protected byte[] readRequestBody(final HttpServerExchange e) {
    if (e.isRequestComplete())
      return EMPTY_REQUEST_BODY;

    // Re-read per request, so a change through SET SERVER SETTING takes effect on the next request rather than
    // at the next restart - the behaviour the declared-length check has always had.
    final ContextConfiguration configuration = httpServer.getServer().getConfiguration();
    final long maxBodySize = configuration.getValueAsLong(GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE);

    try {
      final RequestBodyTransferRate rate = new RequestBodyTransferRate(e, RequestBodyTransferRate.graceNanos(configuration));
      return readBody(rate.check(e.getInputStream()), e.getRequestContentLength(), maxBodySize);
    } catch (final RequestBodyTooSlowException err) {
      throw new UncheckedIOException(err);
    } catch (final IOException err) {
      LogManager.instance().log(this, Level.SEVERE, "Error on reading the request body: %s", err, err.getMessage());
      e.setStatusCode(StatusCodes.INTERNAL_SERVER_ERROR);
      WriteBoundedOutputStream.send(e, "Invalid Request", streamingWriteTimeout());
      return null;
    }
  }

  /**
   * The read of {@link #readRequestBody}, apart from the exchange so it can be tested on a plain stream.
   * <p>
   * A body that declares a length the server is willing to reserve is read straight into an array of that length,
   * and that array is the answer: one allocation per request. Before issue #14079 every body went through a scratch
   * buffer of {@link #REQUEST_BODY_READ_BUFFER_SIZE} and a final copy, so a query of 39 bytes cost 8 KB of garbage.
   * {@code Content-Length} stays a claim all the same: the stream is read to its end, a body that turns out shorter
   * is handed back at its real length and one that turns out longer goes on through the buffered loop, under the cap.
   *
   * @param declaredLength the {@code Content-Length} of the request, or {@code -1} when it declares none
   * @param maxBodySize    {@code arcadedb.server.httpBodyContentMaxSize}, {@code 0} or less for no cap
   *
   * @throws UncheckedIOException wrapping a {@link RequestTooBigException} when the body exceeds the cap
   */
  static byte[] readBody(final InputStream in, final long declaredLength, final long maxBodySize) throws IOException {
    // Sized from the declared length where there is one, so the common case does not pay for a chain of
    // doublings and array copies on a hot path - what Receiver.receiveFullBytes did. Bounded by
    // MAX_PRESIZED_REQUEST_BODY rather than trusting the header outright: Content-Length is a claim, and
    // allocating whatever a client asserts is a way to be made to reserve the whole cap per request by a caller
    // that then sends one byte.
    // Clamped by the cap as well as by MAX_PRESIZED_REQUEST_BODY: a deployment whose cap is under 1 MB would
    // otherwise reserve up to 1 MB for a declared length it is about to refuse anyway (PR #8092 review). Never
    // below one read buffer, so a very small cap does not turn the first write into a grow-and-copy.
    final long presizeCeiling = maxBodySize > 0
        ? Math.max(Math.min(maxBodySize, MAX_PRESIZED_REQUEST_BODY), REQUEST_BODY_READ_BUFFER_SIZE)
        : MAX_PRESIZED_REQUEST_BODY;

    final ByteArrayOutputStream buffered;
    long total = 0;
    if (declaredLength > 0 && declaredLength <= presizeCeiling && (maxBodySize <= 0 || declaredLength <= maxBodySize)) {
      final int length = (int) declaredLength;
      final byte[] body = new byte[length];
      int filled = 0;
      while (filled < length) {
        final int read = in.read(body, filled, length - filled);
        if (read == -1)
          // Shorter than declared: the bytes that did arrive, as the buffered loop has always answered
          return Arrays.copyOf(body, filled);
        filled += read;
      }
      // Only -1 means end of body, so the stream is asked once more, as the buffered loop asks
      final int beyond = in.read();
      if (beyond == -1)
        return body;

      // Longer than declared: go on in the buffered loop, with what has been read so far. That is the declared
      // length plus the one byte of the probe above, so the cap goes on counting from the true size of the body
      total = length + 1L;
      refuseBodyOverTheCap(total, maxBodySize);
      buffered = new ByteArrayOutputStream(length + REQUEST_BODY_READ_BUFFER_SIZE);
      buffered.write(body, 0, length);
      buffered.write(beyond);
    } else
      buffered = new ByteArrayOutputStream(declaredLength > 0
          ? (int) Math.min(declaredLength, presizeCeiling)
          : REQUEST_BODY_READ_BUFFER_SIZE);

    final byte[] chunk = new byte[REQUEST_BODY_READ_BUFFER_SIZE];
    int read;
    // != -1, not > 0: only -1 means end of body. A zero-length read would otherwise be taken for the end and
    // a partial body handed back as though it were whole - on a request the cap is supposed to decide about.
    // InputStream.read(byte[]) cannot return 0 for a non-empty buffer, so this costs nothing and removes the
    // silent-truncation hazard for any stream implementation that ever sits here (PR #8092 review).
    while ((read = in.read(chunk)) != -1) {
      total += read;
      refuseBodyOverTheCap(total, maxBodySize);
      buffered.write(chunk, 0, read);
    }
    return buffered.toByteArray();
  }

  private static void refuseBodyOverTheCap(final long total, final long maxBodySize) {
    if (maxBodySize > 0 && total > maxBodySize)
      throw new UncheckedIOException(new RequestTooBigException(
          "Request body size exceeds the maximum allowed size of " + maxBodySize + " bytes. Configure '"
              + GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE.getKey() + "' to increase the limit"));
  }

  @Override
  public void handleRequest(final HttpServerExchange exchange) {
    if ((mustExecuteOnWorkerThread(exchange) || mayWaitForAdmission()) && exchange.isInIoThread()) {
      exchange.dispatch(this);
      return;
    }

    // An idempotent POST may block briefly on IdempotencyCache await() while a concurrent identical retry
    // is in flight; that must never happen on an Undertow IO thread (blocking IO threads starves the
    // server). Dispatch to a worker thread first for handlers that would otherwise run on the IO thread.
    // A blank X-Request-Id is not treated as idempotent (matches the gating below).
    final String dispatchRequestId = exchange.getRequestHeaders().getFirst(IdempotencyCache.HEADER_REQUEST_ID);
    if (exchange.isInIoThread()
        && "POST".equalsIgnoreCase(exchange.getRequestMethod().toString())
        && dispatchRequestId != null && !dispatchRequestId.isBlank()
        && exchange.getRequestHeaders().getFirst(SESSION_ID_HEADER) == null) {
      exchange.dispatch(this);
      return;
    }

    // Basic authentication runs PBKDF2 at 'arcadedb.server.saltIterations' (65536 by default) - tens of
    // milliseconds of deliberately expensive, CPU-bound work - and would otherwise run right here, on the Undertow
    // IO thread, for every route that does not dispatch of its own accord. An IO thread is a shared selector, so
    // while it is inside the KDF it serves no other connection multiplexed onto it: health probes, WebSocket
    // change-event frames and established clients all wait behind one password check (issue #7785). Dispatched
    // BEFORE authenticating, in the same shape as the X-Request-Id dispatch above.
    //
    // A session token can cost more than that: one this node does not hold, or holds a copy of whose lease is due, is
    // confirmed with the node that issued it, a synchronous HTTP call bounded only by the peer connect timeout (issue
    // #9864). Asked of the resolver that would make the call rather than read off the header, so only the request
    // that is about to dial pays the hand-off.
    if (exchange.isInIoThread() && (authenticationNeedsWorkerThread(exchange) || sessionTokenNeedsWorkerThread(exchange))) {
      exchange.dispatch(this);
      return;
    }

    // Return 503 during snapshot installation to prevent cryptic errors. The body names RetryLaterException and carries
    // the back-off in exceptionArgs: that is the proof a follower that forwarded a SQL write here needs to tell this
    // refusal - nothing ran - from an anonymous 503 something between the two nodes may have sent after the write ran,
    // and to answer its own client 503 + Retry-After only for this one (issue #8355). The detail repeats the reason so
    // a client that reads a typed body's detail (RemoteHttpComponent) keeps it.
    if (httpServer.getServer().isSnapshotInstallInProgress()) {
      final String retryAfter = String.valueOf(RetryLaterException.SNAPSHOT_INSTALL_RETRY_AFTER_SECONDS);
      exchange.setStatusCode(503);
      exchange.getResponseHeaders().put(RETRY_AFTER_HEADER, retryAfter);
      exchange.getResponseSender().send(new JSONObject()
          .put("error", RetryLaterException.SNAPSHOT_INSTALL_REFUSAL)
          .put("detail", RetryLaterException.SNAPSHOT_INSTALL_REFUSAL)
          .put("exception", RetryLaterException.class.getName())
          .put("exceptionArgs", retryAfter).toString());
      return;
    }

    // Always-on RED timer: capture the start of the worker-thread (or IO-thread for handlers that
    // do not dispatch) request handling. Recorded in the finally block below into the
    // arcadedb.http.requests Micrometer timer. When no tracer is registered this is metrics-only.
    final long httpStartNanos = System.nanoTime();
    ProtocolContext.set("http");

    // Span-only Observation wrapping request handling. With no tracer registered the server's
    // ObservationRegistry has no handlers, so this is a zero-overhead no-op and the default
    // (tracing-disabled) behavior is unchanged. When the optional tracing plugin attaches a tracer
    // the same code emits an OTLP span (continuing an inbound traceparent when present). HTTP
    // latency metrics remain on the dedicated arcadedb.http.requests timer recorded in finally.
    final Observation observation = Observation.createNotStarted("arcadedb.http.server.requests",
            () -> {
              // Built lazily: the supplier is only invoked when a tracer is attached, so the
              // default (tracing-disabled) path allocates nothing. The carrier lets the tracing
              // handler read an inbound W3C traceparent header to continue an upstream trace.
              final RequestReplyReceiverContext<HttpServerExchange, Object> ctx = new RequestReplyReceiverContext<>(
                  (carrier, key) -> carrier.getRequestHeaders().getFirst(key));
              ctx.setCarrier(exchange);
              ctx.put(OBSERVATION_REQUEST_PATH, exchange.getRequestPath());
              return ctx;
            }, httpServer.getServer().getObservationRegistry())
        .lowCardinalityKeyValue("method", methodTag(exchange.getRequestMethod().toString()))
        .lowCardinalityKeyValue("path", pathTemplate(exchange))
        .lowCardinalityKeyValue("db", databaseTag(exchange));
    observation.start();
    // Open the scope inside the try so that if a misbehaving handler throws on scope-open the
    // catch/finally still runs: the observation is stopped (not leaked) and the request is answered
    // with an error rather than propagating an uncaught exception.
    Observation.Scope observationScope = null;
    // What reached the request boundary, recorded on the span of a 5xx answer (issue #11638)
    Throwable failure = null;

    // Idempotency reservation bookkeeping, visible to the finally block: when this request owns a PENDING
    // marker and execution throws, the finally clears exactly that marker so a concurrent identical retry
    // is released instead of blocking until the marker's TTL expires.
    String                       idempotencyKey         = null;
    IdempotencyCache.Reservation idempotencyReservation = null;
    // The same bookkeeping for the key a forwarding peer computed for the client's own request (issue #8347), claimed
    // beside this request's own key and settled with it.
    String                       clientKey              = null;
    IdempotencyCache.Reservation clientKeyReservation   = null;
    // The read timeout of the HTTP/2 connection, lifted while this request is served and put back by the finally block
    Http2ReadTimeoutLift         http2ReadTimeoutLift   = null;
    // What the parsed form of a large JSON payload holds reserved, given back by the finally block
    QueryHeapTracker             payloadHeap            = null;

    try {
      observationScope = observation.openScope();
      LogManager.instance().setContext(httpServer.getServer().getServerName());

      // Per-request correlation context (issue #4466). requestId always works (generated when the
      // client sends no X-Request-Id); db comes from the path template; traceId/spanId are populated
      // only when the optional tracing plugin has registered a supplier - the observation scope is
      // already open above, so the active span is visible here. Cleared in the finally block to avoid
      // leaking across pooled Undertow worker threads.
      String correlationRequestId = sanitizeRequestId(exchange.getRequestHeaders().getFirst(IdempotencyCache.HEADER_REQUEST_ID));
      if (correlationRequestId == null)
        correlationRequestId = generateCorrelationId();
      exchange.getResponseHeaders().put(REQUEST_ID_HEADER, correlationRequestId);
      exchange.getResponseHeaders().put(REPLAY_PROTECTION_HEADER, IdempotencyCache.PROCESS_ID);
      // Ahead of the authentication: the answer does not depend on who the browser says the user is
      if (!isOriginAccepted(exchange)) {
        exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");
        new ExecutionResponse(403,
            error2json(RequestOriginPolicy.REFUSAL, RequestOriginPolicy.REFUSAL_DETAIL, null, null, null)).send(exchange, streamingWriteTimeout());
        return;
      }
      // A retry that was told about another server process: the entry of the write it repeats died with that process, and running it
      // again could apply it twice. Refused before anything runs (issue #8526).
      final String replayInstance = exchange.getRequestHeaders().getFirst(IdempotencyCache.HEADER_REPLAY_INSTANCE);
      if (replayInstance != null && !replayInstance.equals(IdempotencyCache.PROCESS_ID)) {
        new ExecutionResponse(412, error2json("The server restarted since the request was first sent",
            "The write may already have been applied and its answer is no longer available: it is not run again", null, null, null))
            .send(exchange, streamingWriteTimeout());
        return;
      }
      // The query-tag header is part of every request's envelope, so it is refused here, before any route runs and before
      // anything is allocated for the request: a route that checks it late gives back what it took first, or does not -
      // /begin used to publish its transaction session and then refuse the header, leaving a session whose id no client
      // was ever sent (issue #9775). The message names the header and is not the concealed free-form detail.
      try {
        queryTag(exchange);
      } catch (final IllegalArgumentException e) {
        sendErrorResponse(exchange, 400, e.getMessage(), null, null);
        return;
      }
      // The supplier is an SPI: tolerate an array shorter than 2 (or null) instead of indexing blindly.
      final String[] traceContext = LogManager.instance().currentTraceContext();
      final String traceId = traceContext != null && traceContext.length > 0 ? traceContext[0] : null;
      final String spanId = traceContext != null && traceContext.length > 1 ? traceContext[1] : null;
      LogManager.instance().setCorrelation(correlationRequestId, databaseTag(exchange), traceId, spanId);

      exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");

      ServerSecurityUser user = null;

      // Read once and shared by both readers below: the cluster-token branch asks only whether the caller
      // sent credentials of its own, the standard check below authenticates them.
      final HeaderValues authorization = exchange.getRequestHeaders().get("Authorization");

      // Cluster-internal headers: a peer relayed this request. X-ArcadeDB-Cluster-Token proves the HOP - it
      // is the shared secret only cluster members hold - and that is all it proves. Whether it also names
      // the principal depends on what the relaying node could do with the client's credentials:
      //
      //   - a per-node session token (Bearer AU-...) cannot be resolved on the node the request is relayed
      //     to, so the relaying node substitutes X-ArcadeDB-Forwarded-User and the principal is resolved
      //     from that name here;
      //   - Basic auth and API tokens are stateless, so they are relayed unchanged and re-validated by the
      //     standard Authorization check below. No forwarded user travels with them deliberately: an API
      //     token carries scopes that resolving the user by name here would silently discard.
      //
      // Splitting the two is what lets the second shape carry the one-hop marker as well (issue #7516);
      // before it, the token could only travel together with a substituted identity, so the branch that had
      // to relay the caller's own credentials carried no marker and could cycle.
      // The ordinal of a follower's SQL write forward after the first within one client request (issue #8323), folded
      // into the idempotency key below. Honored only under a valid cluster token: a client choosing it could make its
      // request share a key with another request's forward.
      int trustedForwardOrdinal = 0;
      // The key the forwarding peer computed for the client's own request (issue #8347), claimed here as well so a retry
      // the client sends straight to this node - with its own body, not the forward's - finds it. Same gate as the
      // ordinal: from a client it would let a request settle a key that names another request.
      String trustedClientKey = null;
      final HeaderValues clusterTokenHeader = exchange.getRequestHeaders().get(PeerRequest.CLUSTER_TOKEN_HEADER);
      if (clusterTokenHeader != null && !clusterTokenHeader.isEmpty()) {
        if (!isValidClusterToken(clusterTokenHeader.getFirst())) {
          // Says which side of the comparison failed, and leaves where this node's token came from to its own log
          // (issue #10601): the cluster name and the password file path are not for an unauthenticated caller.
          HAServerPlugin.reportClusterTokenRefusal(httpServer.getServer(), String.valueOf(exchange.getSourceAddress()));
          exchange.setStatusCode(401);
          sendErrorResponse(exchange, 401, INVALID_CLUSTER_TOKEN_MESSAGE, null, null);
          return;
        }

        // A peer already redirected this request to the leader, so this node must execute it or refuse it -
        // redirecting it again sends it round the cycle a wrong leader address creates, and nothing else in
        // the exchange says the request has been here before (issue #6191). Published onto a thread-local
        // because one of the redirect decisions is taken deep in the engine, where the exchange is out of
        // reach. Read only after the cluster token has been validated: the marker is a statement one node
        // makes to another, and honoring it from an ordinary client request would let any caller turn its own
        // transparent forward into a refusal by copying the header through.
        // With it, under the same gate, the peer id of the node the peer meant to reach: what tells a leadership
        // change in flight (retryable) from an address that names the wrong node (a configuration fault) when
        // this node has to refuse the hop (issue #7603).
        if (exchange.getRequestHeaders().contains(LeaderForwardContext.FORWARDED_TO_LEADER_HEADER))
          LeaderForwardContext.markAlreadyForwarded(
              exchange.getRequestHeaders().getFirst(LeaderForwardContext.FORWARDED_LEADER_ID_HEADER));
        // The command budget the forwarding node waits for, enforced here in place of this node's own database setting
        // (issue #8313). Under the same gate: from a client it would lift the budget the database imposes.
        CommandTimeoutOverride.set(CommandTimeoutOverride.parse(
            exchange.getRequestHeaders().getFirst(LeaderForwardContext.FORWARDED_COMMAND_TIMEOUT_HEADER)));
        trustedForwardOrdinal = ForwardedRequestIdContext.parseForwardOrdinal(
            exchange.getRequestHeaders().getFirst(ForwardedRequestIdContext.FORWARD_ORDINAL_HEADER));
        trustedClientKey = ForwardedRequestIdContext.parseClientKey(
            exchange.getRequestHeaders().getFirst(ForwardedRequestIdContext.CLIENT_KEY_HEADER));
        // The HTTP default limit is not for a peer's forward whose caller stated none (issue #15996)
        if (exchange.getRequestHeaders().contains(LeaderForwardContext.FORWARDED_NO_DEFAULT_LIMIT_HEADER))
          exchange.putAttachment(FORWARDED_NO_DEFAULT_LIMIT, Boolean.TRUE);
        // Stored code runs the command on the peer, so it does here
        if (exchange.getRequestHeaders().contains(LeaderForwardContext.FORWARDED_STORED_CODE_HEADER))
          exchange.putAttachment(FORWARDED_STORED_CODE, Boolean.TRUE);
        // Which statement of the peer's this request is, so a terminate there reaches the work here (issue #9689). Under
        // the same gate: from a client it would let a request pass itself off as another node's statement
        final String forwardedQuery = exchange.getRequestHeaders().getFirst(LeaderForwardContext.FORWARDED_QUERY_HEADER);
        if (isForwardedQueryId(forwardedQuery))
          exchange.putAttachment(FORWARDED_QUERY_ID, forwardedQuery.strip());

        // The principal travels in one of two headers: as it is written when it is printable ASCII, encoded otherwise
        // (issue #13941, see PeerRequest). Which one was used is the relaying node's choice and changes nothing here.
        final String forwardedUserPlain = exchange.getRequestHeaders().getFirst(PeerRequest.FORWARDED_USER_HEADER);
        final String forwardedUserEncoded = exchange.getRequestHeaders().getFirst(PeerRequest.FORWARDED_USER_ENCODED_HEADER);
        if (forwardedUserPlain != null || forwardedUserEncoded != null) {
          final String forwardedUserName;
          try {
            forwardedUserName = PeerRequest.forwardedUserOf(forwardedUserPlain, forwardedUserEncoded);
          } catch (final IllegalArgumentException e) {
            // Refused like a principal this node does not know: a name that cannot be read is never guessed at
            exchange.setStatusCode(401);
            sendErrorResponse(exchange, 401, "Malformed forwarded user", null, null);
            return;
          }
          user = resolveForwardedUser(exchange, forwardedUserName);
          if (user == null)
            return; // 401 already sent
          // The Authorization check below is skipped for this request, whatever that header holds: a forward of it must
          // name this principal too, and not relay a header nobody validated (issue #15642)
          exchange.putAttachment(PRINCIPAL_NAMED_UNDER_CLUSTER_TOKEN, Boolean.TRUE);
        } else if (authorization == null || authorization.isEmpty()) {
          // Neither a forwarded identity nor credentials of the caller's own: the cluster token proves a
          // hop, it has never been a principal. Refused here rather than falling through, so the answer to
          // this request shape is the one it has always been.
          exchange.setStatusCode(401);
          sendErrorResponse(exchange, 401, "Missing forwarded user", null, null);
          return;
        }
        // Otherwise the peer relayed the caller's own credentials: the standard Authorization check below
        // authenticates them here, exactly as the node the client dialled already did.
      }

      if (user == null) {
        if (isRequireAuthentication() && (authorization == null || authorization.isEmpty())) {
          // The 401 names its cause like every other 401 of this API, so a client has something to log (issue #12408). The
          // WWW-Authenticate challenge stays on this arm and on no other: a request with no credentials is the one a browser
          // sends when a person opens a page that needs authentication and has no login form of its own (the Swagger UI page at
          // /api/v1/docs), and the challenge is what makes it ask for them. RFC 9110 15.5.2 asks a 401 to carry one, and a
          // client that authenticates by answering a challenge (the JDK's Authenticator, curl --anyauth) reads the scheme from
          // it. The branches below answer credentials that WERE sent and send none: every request of Studio carries credentials,
          // so a challenge there would open the native login dialog over Studio's own login form.
          exchange.setStatusCode(401);
          exchange.getResponseHeaders().put(Headers.WWW_AUTHENTICATE, "Basic");
          sendErrorResponse(exchange, 401, "Authentication failed", null, null);
          return;
        }

        if (authorization != null) {
          try {
            final String auth = authorization.getFirst();

            if (hasAuthorizationScheme(auth, AUTHORIZATION_BEARER)) {
              // Bearer token authentication
              final String token = auth.substring(AUTHORIZATION_BEARER.length()).trim();

              if (ApiTokenConfiguration.isApiToken(token)) {
                // API token authentication (at- prefix)
                try {
                  user = httpServer.getServer().getSecurity().authenticateByApiToken(token);
                } catch (final ServerSecurityException ex) {
                  exchange.setStatusCode(401);
                  sendErrorResponse(exchange, 401, "Invalid or expired API token", null, null);
                  return;
                }
              } else {
                // Session token authentication (AU- prefix). A token this node has never seen may have been
                // issued by another node of the cluster - the token names it - and a copy this node holds is
                // a lease the issuer renews (issue #7424).
                final ClusterAuthSessionResolver clusterResolver = httpServer.getClusterAuthSessionResolver();
                // Looking the token up may ask the issuing node over the network, to resolve a token this node has
                // never seen or to renew a copy whose lease is due. handleRequest moved the request to a worker
                // thread before it got here whenever one of them was about to (issue #9864), so on the IO thread
                // neither has to. What is left is the request whose answer changed in between, and mayDial keeps
                // that one off the network too: a lease that fell due is served as it stands and renewed by the next
                // request, a token that would now need its issuer is answered 503 as it is when the lookups are
                // saturated. The same lookup serves the gRPC endpoint, so both apply one set of lease rules.
                final boolean mayDial = !exchange.isInIoThread();
                final HttpAuthSession authSession;
                try {
                  final InetSocketAddress source = exchange.getSourceAddress();
                  authSession = clusterResolver.sessionFor(token, true, mayDial,
                      source != null ? source.getAddress() : null);
                } catch (final RetryLaterException ex) {
                  // Not judged rather than invalid: a 401 would make the client discard a token that may be good
                  exchange.getResponseHeaders().put(RETRY_AFTER_HEADER, String.valueOf(ex.getRetryAfterSeconds()));
                  sendErrorResponse(exchange, 503, ex.getMessage(), ex, String.valueOf(ex.getRetryAfterSeconds()));
                  return;
                }
                if (authSession == null) {
                  exchange.setStatusCode(401);
                  sendErrorResponse(exchange, 401, "Invalid or expired authentication token", null, null);
                  return;
                }
                // Re-resolved from the live users map rather than taken from the session, which captured a
                // ServerSecurityUser at login time. Without this a token kept BOTH the principal and the
                // grants it had when it was minted: a dropped user went on authenticating, and a narrowed
                // grant went on being honoured, until the token idle-expired. Eager invalidation covers the
                // node that served the mutation, but a peer learns of it through a replicated user list, so
                // this lookup - one ConcurrentHashMap read - is what makes revocation immediate everywhere.
                final ServerSecurityUser sessionUser = httpServer.getServer().getSecurity()
                    .getUser(authSession.getUser().getName());
                if (sessionUser == null) {
                  httpServer.getAuthSessionManager().removeSession(token);
                  exchange.setStatusCode(401);
                  sendErrorResponse(exchange, 401, "Invalid or expired authentication token", null, null);
                  return;
                }
                user = sessionUser;
              }

            } else if (hasAuthorizationScheme(auth, AUTHORIZATION_BASIC)) {
              // Basic authentication
              final String authPairClear;
              try {
                final String authPairCypher = auth.substring(AUTHORIZATION_BASIC.length()).trim();
                authPairClear = new String(Base64.getDecoder().decode(authPairCypher), DatabaseFactory.getDefaultCharset());
              } catch (final IllegalArgumentException | IndexOutOfBoundsException e) {
                // A header the client mistyped is a CLIENT error, answered exactly as a header that decodes to
                // something other than user:password already is. Keeping it out of the catch below is what lets
                // that one log its cause: everything still reaching it is then an internal fault rather than a
                // string an anonymous caller chose, so its stack trace cannot be used to flood the log (#7247).
                // 401 and not 403 (issue #10109): the request carries no valid credentials, it is not refused one.
                sendErrorResponse(exchange, 401, "Basic authentication error", null, null);
                return;
              }

              // RFC 7617: the credential is user-id ":" password, and only the user-id is forbidden a colon, so the
              // pair splits on the FIRST colon. Splitting on every colon refused any password containing one, and
              // String.split's dropped trailing empty string refused an empty password, both before the credential
              // check (issue #7783).
              final int colonPos = authPairClear.indexOf(':');
              if (colonPos < 0) {
                sendErrorResponse(exchange, 401, "Basic authentication error", null, null);
                return;
              }

              try {
                user = authenticate(authPairClear.substring(0, colonPos), authPairClear.substring(colonPos + 1));
              } catch (final ServerSecurityException e) {
                // A wrong password, an unknown user or a principal locked out after too many failures: the request
                // lacks valid credentials, which RFC 9110 15.5.2 answers 401, as the bearer and API-token branches
                // above already do (issue #10109). Left to propagate, the exception reached classifyError's security
                // arm and came out as the 403 an AUTHENTICATED caller gets for an operation it is not allowed, so a
                // client could not tell the two apart. The exception class stays in the body because the Java client
                // rebuilds its SecurityException from it, not from the status. No WWW-Authenticate challenge: a
                // browser answers one on an XHR with its native login dialog, over Studio's own login form.
                LogManager.instance().log(this, getUserSevereErrorLogLevel(), "Authentication failed: %s", e.getMessage());
                sendErrorResponse(exchange, 401, "Authentication failed", e, null);
                return;
              }

            } else {
              sendErrorResponse(exchange, 401, "Authentication not supported", null, null);
              return;
            }

          } catch (ServerSecurityException e) {
            // PASS THROUGH
            throw e;
          } catch (Exception e) {
            // The arm above re-throws every ServerSecurityException unchanged, and the malformed-header cases are
            // answered where they happen, so this one is reached only by an INTERNAL failure: a crypto provider
            // problem, an I/O error reading the user store. The client-facing message stays deliberately opaque,
            // but the cause has to survive into the server log, or the only frame that knew why is the one that
            // discarded it (issue #7247). Logged HERE rather than left to sendMappedErrorResponse, whose security
            // arm deliberately prints a message and no stack trace at FINE - the right treatment for a wrong
            // password, and the wrong one for the failures that reach this line.
            LogManager.instance().log(this, getInternalErrorLogLevel(), "Error on authenticating the request", e);
            throw new ServerSecurityException("Authentication error", e);
          }
        }
      }

      JSONObject payload = null;
      JSONArray payloadAsArray = null;
      String payloadAsString = null;
      String malformedPayload = null;
      if (mustExecuteOnWorkerThread()) {
        payloadAsString = parseRequestPayload(exchange);
        // The body can only be read once from the exchange, so keep the raw text available to handlers whose
        // payload is neither a JSON object nor a JSON array (e.g. a line-protocol or CSV body).
        if (payloadAsString != null)
          exchange.putAttachment(RAW_PAYLOAD, payloadAsString);
        if (requiresJsonPayload() && payloadAsString != null && !payloadAsString.isBlank()) {
          final String trimmedPayload = payloadAsString.trim();
          // Outside the try: a refusal of the reservation is not a malformed payload
          payloadHeap = JsonHeapReservation.reserve(trimmedPayload);
          try {
            // The body of a JSON request is legitimately either an object or a top-level array (issue #5415).
            // The kind is decided from the first character so the body is parsed exactly once: the previous
            // code always attempted a JSONObject parse, paying for a thrown exception on every array body and
            // leaving the array unreachable to the handler.
            if (trimmedPayload.charAt(0) == '[') {
              payloadAsArray = new JSONArray(trimmedPayload);
              exchange.putAttachment(ARRAY_PAYLOAD, payloadAsArray);
            } else
              payload = new JSONObject(trimmedPayload);
          } catch (Exception e) {
            malformedPayload = describeParseFailure(e);
            LogManager.instance().log(this, Level.WARNING, "Error parsing request payload: %s", malformedPayload);
          }
        }
      }

      // An HTTP/2 connection is read while its streams are served, so its read timeout would end any request that takes
      // longer than arcadedb.network.socketTimeout to answer: the client has no frame to send until then (issue #12606).
      // Lifted from here, where the caller is authenticated and the body read, so before anything that can wait: the
      // idempotency claim, the admission gate, the statement. An anonymous request never lifts it
      if (user != null)
        http2ReadTimeoutLift = Http2ReadTimeoutLift.acquire(exchange);

      // Idempotency applies only to POST requests that carry a non-blank X-Request-Id and are NOT part of
      // an open, client-managed session transaction (a session-scoped request's outcome is not settled
      // until the client commits, so it must never be cached/replayed). A blank id is ignored: distinct
      // clients sending an empty header would otherwise collide on the same composite key.
      final String rawRequestId = exchange.getRequestHeaders().getFirst(IdempotencyCache.HEADER_REQUEST_ID);
      final boolean idempotentPost = "POST".equalsIgnoreCase(exchange.getRequestMethod().toString())
          && rawRequestId != null && !rawRequestId.isBlank()
          && exchange.getRequestHeaders().getFirst(SESSION_ID_HEADER) == null
          // A request that negotiated the streaming encoding stays out of the replay cache entirely. The cache
          // key is built from method, path, database and body - never from the Accept header - so a hit
          // recorded by an earlier buffered request would be replayed to this caller as one application/json
          // object, which is not the encoding it asked for and not a shape its NDJSON reader can parse. It
          // could not populate the cache either: a streamed handler writes its own response and returns null,
          // which aborts the reservation. Not reserving says that outright instead of leaving it implicit
          // (issue #7311).
          //
          // Gated on the handler, not on the header alone: a route that cannot stream answers the same body
          // whatever Accept says, so dropping ITS replay protection because a client sent a header it ignores
          // would take away a guarantee and give nothing back.
          && !(supportsNdJsonEncoding() && isNdJsonRequested(exchange))
          // ...and a route whose body never reaches the key is out of the cache in EVERY encoding, because for
          // it the key no longer identifies the request (issue #7381).
          && bodyReachesIdempotencyKey();

      if (idempotentPost) {
        // Bind the key to method/path/database/body so a reused correlation id cannot replay a different
        // request's response (the core defect: same X-Request-Id across distinct writes).
        // The RAW path parameter, not the bounded metric tag: this key is an identity, so it must keep
        // distinguishing two databases that the tag would deliberately fold together (both "unknown" when
        // neither exists yet). The relative path already carries the name, so nothing changes in practice -
        // but the identity of a request must never depend on a value chosen for meter cardinality.
        idempotencyKey = buildIdempotencyKey(rawRequestId, exchange.getRequestMethod().toString(),
            exchange.getRelativePath(), rawDatabaseParameter(exchange), payloadAsString,
            idempotencyBodyBytes(exchange), trustedForwardOrdinal);
        // The answer to a client and the answer to stored code are not each other's replay: the user is not the same there
        if (exchange.getAttachment(FORWARDED_STORED_CODE) != null)
          idempotencyKey += STORED_CODE_KEY_SUFFIX;

        // The same id, for a SQL write this request forwards to the leader from deep in the engine, where this
        // exchange is out of reach (issue #8323): the leader then runs that write inside its own cache, which is
        // what makes a retry that lands on another node a replay rather than a second execution. Published for
        // exactly the requests this node itself treats as idempotent, before the reservation, so a request that
        // falls through to executing uncached below still relays it. Cleared in the finally block.
        //
        // With it the key just computed, which a forward that is the client's whole request relays to the leader so a
        // retry sent straight there - with the client's body, not the forward's - maps to the same entry (issue #8347).
        ForwardedRequestIdContext.set(rawRequestId, idempotencyKey, commandForwardIsWholeRequest());

        final String currentPrincipal = user != null ? user.getName() : null;

        final IdempotencyCache.Reservation reservation = claimIdempotencyKey(exchange, idempotencyKey, currentPrincipal,
            exchange.getRequestHeaders().getFirst(IdempotencyCache.HEADER_REPLAY_INSTANCE) != null);
        if (reservation == null)
          return;
        if (reservation.isReserved()) {
          idempotencyReservation = reservation;
          // A replay (the client names this process and says an earlier attempt may have reached it) that finds no cached answer - it
          // was too big to keep, expired or was evicted - must not run: the earlier attempt may have applied it (issue #8526)
          if (exchange.getRequestHeaders().getFirst(IdempotencyCache.HEADER_REPLAY_INSTANCE) != null) {
            httpServer.getIdempotencyCache().abort(idempotencyKey, reservation);
            idempotencyReservation = null;
            sendReplayUnavailable(exchange);
            return;
          }
        }

        // A peer forwarded this request and named the key the client's own request has on the peer (issue #8347). The
        // client may send its retry straight here, where it computes that key from its own body: claim it too, so the
        // first of the two to arrive executes and the other is replayed (or waits for it), whichever node it went to.
        // Claimed second, so this request's own key keeps deciding first exactly as before; a replay answered from the
        // client's key leaves the reservation on the own key to the finally block, which releases it.
        if (trustedClientKey != null && !trustedClientKey.equals(idempotencyKey)) {
          final IdempotencyCache.Reservation clientReservation = claimIdempotencyKey(exchange, trustedClientKey,
              currentPrincipal, false);
          if (clientReservation == null)
            return;
          if (clientReservation.isReserved()) {
            clientKey = trustedClientKey;
            clientKeyReservation = clientReservation;
          }
        }
      } else if (commandForwardIsWholeRequest() && exchange.getRequestHeaders().getFirst(SESSION_ID_HEADER) == null
          && !(supportsNdJsonEncoding() && isNdJsonRequested(exchange)))
        // No id to relay, but a forward still posts the client's own body, so the leader applies its 'limit' and reports the cut
        // (issue #16079). Not for a stream: the leader's answer is a buffered one, so this node renders the rows itself
        ForwardedRequestIdContext.setWholeRequestWithoutId();

      final ExecutionResponse response;
      if (malformedPayload != null && refusesMalformedPayload())
        // A body that was sent and could not be parsed is not "no body": a handler given a null payload for it would run as if
        // the client had sent nothing (a begin with the database default, a security seed with defaults) or dereference it
        // (issue #10395). Refused once here, naming the parse error, so no handler has to remember to tell the two apart
        response = new ExecutionResponse(400, error2json("Invalid JSON payload",
            "The request body must be a valid JSON object: " + malformedPayload, null, null, null));
      else if (payloadAsArray != null && !acceptsArrayPayload())
        // A top-level JSON array reached a route that only understands a JSON object: answer with an explicit
        // client error instead of running the handler with a null payload, which surfaced as a misleading
        // "field is null" message (or worse as a silent no-op) with no hint that the body shape was wrong.
        response = new ExecutionResponse(400, error2json("The request payload must be a JSON object",
                "This endpoint does not accept a top-level JSON array", null, null, null));
      else
        response = execute(exchange, user, payload);

      if (response != null)
        response.send(exchange, streamingWriteTimeout());
      settleReservation(exchange, idempotencyKey, idempotencyReservation, response, user);
      idempotencyReservation = null;
      settleReservation(exchange, clientKey, clientKeyReservation, response, user);
      clientKeyReservation = null;

    } catch (final Throwable e) {
      failure = e;
      sendMappedErrorResponse(exchange, e);
    } finally {
      // The answer is written or on its way: from here the connection is guarded by its read timeout again, unless another
      // of its streams is still being served
      if (http2ReadTimeoutLift != null)
        http2ReadTimeoutLift.release();

      if (payloadHeap != null)
        payloadHeap.close();

      // Drop any principal this request bound onto the thread's DatabaseContext in
      // checkAuthorizationOnDatabase (GHSA-c23x-pqcj-7hfm). This runs on a pooled worker thread, so a
      // leaked binding would be inherited by the next request served by the same thread. Only the current
      // user is cleared (not the whole context) so a still-open session transaction is never disturbed;
      // a no-op when nothing was bound. DatabaseAbstractHandler manages its own binding/cleanup and never
      // sets this marker.
      final DatabaseInternal boundDb = BOUND_PRINCIPAL_DB.get();
      if (boundDb != null) {
        BOUND_PRINCIPAL_DB.remove();
        try {
          final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(boundDb.getDatabasePath());
          if (context != null)
            context.setCurrentUser(null);
        } catch (final Throwable t) {
          LogManager.instance().log(this, Level.WARNING, "Error clearing bound principal from database context", t);
        }
      }

      // If execution threw after this request reserved the idempotency key, clear the PENDING marker so a
      // concurrent identical retry is released immediately instead of blocking until the marker's TTL.
      if (idempotencyReservation != null) {
        try {
          httpServer.getIdempotencyCache().abort(idempotencyKey, idempotencyReservation);
        } catch (final Throwable t) {
          LogManager.instance().log(this, Level.WARNING, "Error aborting idempotency reservation", t);
        }
      }
      if (clientKeyReservation != null) {
        try {
          httpServer.getIdempotencyCache().abort(clientKey, clientKeyReservation);
        } catch (final Throwable t) {
          LogManager.instance().log(this, Level.WARNING, "Error aborting idempotency reservation", t);
        }
      }

      // Finalize the optional tracing span. Each step is isolated so a failure in the optional
      // tracing layer can never skip the core cleanup or the RED timer below; closing the scope is
      // attempted independently to avoid thread-local context leaking across pooled worker threads.
      try {
        final int status = exchange.getStatusCode();
        observation.lowCardinalityKeyValue("status", Integer.toString(status));
        // Issue #11638: a server error is the ERROR status of the span, and the exception its event, or every tracing backend
        // shows it as a success. A 4xx is the client's mistake and leaves the status unset (OpenTelemetry HTTP server spans).
        if (status >= 500)
          observation.error(failure != null ? failure : new ServerErrorResponse(status));
      } catch (final Throwable t) {
        LogManager.instance().log(this, Level.WARNING, "Error tagging tracing observation", t);
      }
      try {
        if (observationScope != null)
          observationScope.close();
      } catch (final Throwable t) {
        LogManager.instance().log(this, Level.WARNING, "Error closing tracing observation scope", t);
      }
      try {
        observation.stop();
      } catch (final Throwable t) {
        LogManager.instance().log(this, Level.WARNING, "Error stopping tracing observation", t);
      }

      ProtocolContext.clear();
      LeaderForwardContext.clear();
      ForwardedRequestIdContext.clear();
      CommandTimeoutOverride.clear();
      LogManager.instance().setContext(null);
      // Invariant: the correlation context stays populated until here, AFTER observation.stop() above
      // has fired the tracing/observation handlers. LogCorrelationIT relies on reading the requestId
      // inside an ObservationHandler.onStop callback, so this clear must remain the last step.
      LogManager.instance().clearCorrelation();

      httpRequestTimer(exchange.getRequestMethod().toString(), pathTemplate(exchange),
          Integer.toString(exchange.getStatusCode()), databaseTag(exchange))
          .record(System.nanoTime() - httpStartNanos, TimeUnit.NANOSECONDS);
    }
  }

  /** What a client is told of a transaction that is committed although its commit ended with an error. */
  public static String committedLabel(final TransactionCommittedRemotelyException committed) {
    if (committed instanceof LinkedCommitIncompleteException)
      return "Transaction committed, its changes to the edges of a linked database are being completed - do not retry";
    // A subtype is a committed outcome whose local apply did NOT fail - the HA leader's "ALL quorum missed after the
    // MAJORITY committed", which it completes locally before reporting (issue #8481) - so it gets a label that does
    // not claim otherwise. The exception field names the exact type either way.
    return committed.getClass() == TransactionCommittedRemotelyException.class ?
        "Transaction committed cluster-wide but the local apply failed - do not retry" :
        "Transaction committed cluster-wide - do not retry";
  }

  /**
   * Turns any exception raised while serving a request into an HTTP status, a client-facing message and the
   * structured {@code exceptionArgs} of the wire contract. The <b>single</b> place that decision is taken.
   * <p>
   * It used to be three: a chain of typed {@code catch} arms for an exception that reached the boundary as
   * itself, plus one hand-written {@code instanceof} mirror of it inside the {@code CommandExecutionException}
   * arm and another inside the {@code TransactionException} arm, for the same exception wrapped. The mirrors
   * were maintained by hand and were never complete, and every gap needed its own issue to be noticed - #4350
   * (duplicated key), #5064/#5075 (committed remotely), #5935 (malformed JSON), #5191 (parsing), #5602
   * (arithmetic), #6191 (not the leader) each added one arm to one or two of the three. #6201 closed the
   * remaining pair the same way it closed the wrapping that produced them: {@code NeedRetryException} (503) and
   * {@code RecordNotFoundException} (404) existed only un-wrapped, so a retryable conflict raised inside the
   * auto-commit wrapper was answered 500 "Error on transaction commit" - opaque to a client whose retry policy
   * keys on 503, and the exact opposite of the contract {@code PostBatchHandler} documents.
   * <p>
   * The classification below is therefore written once and applied to both shapes. Order is significant only
   * where one type extends another, which is called out at each such arm.
   * <p>
   * It decides and does not send (issue #7396): {@link #sendMappedErrorResponse} is the thin sender over it for
   * every handler, and {@code PostBatchHandler} reads the same decision for the in-band {@code error} line of a
   * streamed load that failed after its 200 was already on the wire - so a streamed failure carries the status the
   * buffered encoding would have sent, without a second copy of this chain to fall out of step with it.
   *
   * @param e the exception that reached the request boundary
   *
   * @return the status, label, reported throwable, {@code exceptionArgs} and log treatment for {@code e}; never null
   */
  protected ErrorClassification classifyError(final Throwable e) {
    // Exactly one level of unwrapping, and only for the generic wrappers - which is what the three former
    // chains did, since only their wrapper arms ever consulted getCause(). Unwrapping unconditionally would
    // change what a mapping keyed on the OUTER type answers: an IllegalArgumentException that happens to carry
    // a DuplicatedKeyException cause is a 400, not a 409.
    //
    // One level is sufficient because at most one is produced: DatabaseAbstractHandler.executeInTransaction
    // rethrows a RuntimeException unchanged rather than re-wrapping it (#6201), so a failure arrives here either
    // as itself or under a single planner/commit wrapper. That is a coupling, not a coincidence - a change that
    // reintroduces double-wrapping has to deepen the walk here too, or the mapping it buries silently degrades to
    // the generic 500 this method exists to stop producing. The control plane's import is such a route (issue #13942):
    // classifyBuriedFailure answers what sits deeper, before the generic arms.
    //
    // A trigger failure is looked through as well, every level of it (a trigger whose body fires another trigger): it says only
    // that a trigger failed, and the failure that matters is what its body hit. Answered as itself it was a 500 for a body that
    // named a type that does not exist, while the same statement run directly is a 400 (issue #14980). A generic wrapper
    // between two trigger failures (the statement of the outer body) stops this walk and is classifyBuriedFailure's to look
    // through. A failure no arm names - a NullPointerException of a broken Java trigger - keeps the 500.
    Throwable cause = e.getCause() != null && isGenericWrapper(e) ? e.getCause() : e;
    for (int depth = 0; cause instanceof TriggerExecutionException && cause.getCause() != null && depth < MAX_CAUSE_WALK_DEPTH; depth++)
      cause = cause.getCause();

    final Throwable security = isSecurityFailure(e) ? e : isSecurityFailure(cause) ? cause : null;
    if (security != null) {
      // PASS SecurityException TO THE CLIENT
      return new ErrorClassification(403, "Security error", security, null, ErrorLogKind.SECURITY);
    }

    // 409: the statement was terminated on request (issue #9680). Looked for along the whole cause chain rather than one
    // level down like the arms below: a termination is unambiguous wherever it surfaces, and the engine may wrap it in a
    // planner or commit failure more than once. Not a 5xx - the server did what it was asked - and not the 503 a client's
    // retry policy keys on: re-running work somebody deliberately stopped is the one thing the client must not do.
    int depth = 0;
    for (Throwable t = e; t != null && depth++ < MAX_CAUSE_WALK_DEPTH; t = t.getCause())
      if (t instanceof QueryTerminatedException terminated)
        return new ErrorClassification(409, "Query terminated", terminated, null, ErrorLogKind.USER);

    // 413 Content Too Large: the REQUEST body exceeded arcadedb.server.httpBodyContentMaxSize, so this server
    // stopped reading it - in readRequestBody above, or in PostBatchHandler's CountingInputStream for the route
    // that streams instead of buffering. Reached only by a body that declared no length; a declared one is
    // refused earlier and more cheaply by HttpServer.createBodySizeLimitHandler, which never runs the handler at
    // all. This arm is what makes the cap mean the same thing for a chunked or HTTP/2 body as for a
    // Content-Length one (issue #7772). A 4xx and not a 5xx: the server is working exactly as configured, and
    // repeating the request unchanged can only be refused again.
    //
    // Named for the bytes ON THE WIRE, to keep it apart from the decoded-size arm below: the two caps are
    // different settings refusing at different points, and both are reachable on the same request.
    final RequestTooBigException wireBodyTooLarge = firstOf(e, cause, RequestTooBigException.class);
    if (wireBodyTooLarge != null) {
      // The setting name goes in the label, not only in 'detail': detail is concealed in production mode, and a
      // caller that cannot see WHICH knob refused it has been told nothing it can act on. Same treatment as the
      // ResultSetTooLargeException arm below, for the same reason.
      final long maxBodySize = httpServer.getServer().getConfiguration()
          .getValueAsLong(GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE);
      return new ErrorClassification(413,
          "Request body too large (" + GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE.getKey() + ")",
          wireBodyTooLarge, String.valueOf(maxBodySize), ErrorLogKind.USER);
    }

    // 408: the body arrived below the minimum transfer rate, on either of the two readers of a body
    final RequestBodyTooSlowException tooSlow = firstOf(e, cause, RequestBodyTooSlowException.class);
    if (tooSlow != null)
      return new ErrorClassification(408, "Request body received too slowly", tooSlow, null, ErrorLogKind.USER);

    // 413 Content Too Large: the response the caller asked for exceeds the hard row ceiling
    // (arcadedb.server.httpQueryMaxResultRows). Independent of every other arm - nothing extends it and it
    // extends nothing but ServerException - so its position here is only for readability. A 4xx and not a 5xx:
    // the request is answerable, just not as written, and the caller fixes it by narrowing or paging the query
    // (issue #5719).
    final ResultSetTooLargeException tooLarge = firstOf(e, cause, ResultSetTooLargeException.class);
    if (tooLarge != null) {
      // The setting goes in the label and the ceiling in exceptionArgs, both of which survive production mode:
      // 'detail' - where the full sentence lives - is concealed there, and a caller that cannot see WHICH knob
      // refused it, or WHAT number to stay under, has been told nothing it can act on.
      return new ErrorClassification(413,
          "Result set too large for a single response (" + GlobalConfiguration.SERVER_HTTP_QUERY_MAX_RESULT_ROWS.getKey()
              + ")", tooLarge, String.valueOf(tooLarge.getMaxResultRows()), ErrorLogKind.USER);
    }

    // 413 Content Too Large, the REQUEST side of the pair above: a body that declared a Content-Encoding decoded
    // past arcadedb.server.httpBodyContentDecompressedMaxSize (issue #8084). Independent of every other arm for
    // the reason the response-side one is, and 4xx for the same reason: the request is answerable, just not as
    // written, and the caller fixes it by sending less or by compressing less.
    final RequestBodyTooLargeException bodyTooLarge = firstOf(e, cause, RequestBodyTooLargeException.class);
    if (bodyTooLarge != null) {
      final GlobalConfiguration setting = bodyTooLarge.getSetting();
      return new ErrorClassification(413,
          "Request body too large once " + (setting == GlobalConfiguration.QUERY_MAX_HEAP_RAM ? "parsed" : "decoded") + " ("
              + setting.getKey() + ")", bodyTooLarge, String.valueOf(bodyTooLarge.getMaxSize()), ErrorLogKind.USER);
    }

    // 415 Unsupported Media Type: the body declared a Content-Encoding the route does not decode (issue #11509),
    // which is the status RFC 9110 gives it. Independent of every other arm, like the two above. The codings the
    // route does decode go in the label, and the one that was declared in exceptionArgs: 'detail' - where the full
    // sentence lives - is concealed in production mode, and a caller told only "unsupported" cannot correct its
    // client.
    final UnsupportedContentEncodingException unsupportedEncoding = firstOf(e, cause,
        UnsupportedContentEncodingException.class);
    if (unsupportedEncoding != null)
      return new ErrorClassification(415,
          "Unsupported Content-Encoding (this endpoint accepts only " + unsupportedEncoding.getSupported() + ")",
          unsupportedEncoding, unsupportedEncoding.getDeclared(), ErrorLogKind.USER);

    // Before the NeedRetryException arm below, which it extends: the refusal names the leader the caller has to
    // dial instead of merely saying "try again", and the forwarding peer rebuilds the typed exception from it
    // (issue #6191).
    //
    // Only when it CAN name one. A refusal issued mid-election carries a null leader address - that is what
    // this exception already means by "retry, destination unknown" everywhere else it is read (see
    // GrpcClientErrorMapper#leaderAddress and the load-test retry loops). A 400 there names nothing the caller
    // can act on and tells every client, driver and load balancer "your request was malformed, do not retry"
    // about a condition that clears itself in milliseconds. So the unnamed case falls through to the
    // NeedRetryException arm below and answers 503, which is what it always meant.
    final ServerIsNotTheLeaderException notTheLeader = firstOf(e, cause, ServerIsNotTheLeaderException.class);
    if (notTheLeader != null && notTheLeader.getLeaderAddress() != null && !notTheLeader.getLeaderAddress().isBlank()) {
      return new ErrorClassification(400, "Cannot execute command", notTheLeader, notTheLeader.getLeaderAddress(), ErrorLogKind.USER);
    }

    // Before the TransactionException arm below, which it extends. A referenced HTTP transaction session id is
    // no longer resolvable (committed/rolled back, expired, owned by another principal, or invalidated):
    // an explicit 404 client error - never a 500, and never a silent implicit-transaction commit.
    final HttpSessionException sessionGone = firstOf(e, cause, HttpSessionException.class);
    if (sessionGone != null) {
      return new ErrorClassification(404, "Remote transaction session not found or expired", sessionGone, null, ErrorLogKind.SESSION);
    }

    // 409 Conflict + Retry-After: an identical request (same X-Request-Id, method, path, database and body) is still
    // executing, so this one was refused without running (issue #8324). Raised here by the idempotency gate itself,
    // and rebuilt by a follower from the leader's answer to a SQL write it forwarded (issue #8343) - which used to
    // reach this chain as a plain TransactionException and leave as a 500 with no back-off. The retry-after goes in
    // exceptionArgs too, so the next hop can rebuild the exception from the body alone.
    final RequestStillInFlightException stillInFlight = firstOf(e, cause, RequestStillInFlightException.class);
    if (stillInFlight != null) {
      final String retryAfter = String.valueOf(stillInFlight.getRetryAfterSeconds());
      return new ErrorClassification(409, IN_FLIGHT_ERROR_LABEL, stillInFlight, retryAfter, ErrorLogKind.RETRYABLE,
          retryAfter);
    }

    // Before the TransactionException arm below, which it extends. 409 Conflict, NOT 5xx (#5064/#5075): the
    // transaction IS durably committed cluster-wide - only the local apply failed. A 5xx would invite HTTP
    // clients and load balancers to RETRY, applying the changes a second time (duplicate inserts) - the exact
    // hazard the distinct exception type exists to prevent. Same rationale as the DuplicatedKeyException 409.
    final TransactionCommittedRemotelyException committedRemotely = firstOf(e, cause,
            TransactionCommittedRemotelyException.class);
    if (committedRemotely != null) {
      return new ErrorClassification(409, committedLabel(committedRemotely), committedRemotely, null, ErrorLogKind.USER);
    }

    // 504 Gateway Timeout, before the TransactionException arm below, which it extends: the write was handed on - to the
    // replication by the leader, or to the leader by a follower that forwarded it - and its outcome could not be learned. It
    // may have been applied, or not (issue #11887): a 500 tells a client the server failed, and a 503 that it may retry,
    // which runs the write twice whenever it did land. The label says so, since 'detail' is concealed in production mode.
    // 504 is also what a follower answers a forwarded server command whose leader did not answer (LeaderCommandForwarder).
    final TransactionOutcomeUnknownException outcomeUnknown = firstOf(e, cause, TransactionOutcomeUnknownException.class);
    if (outcomeUnknown != null)
      return new ErrorClassification(504, OUTCOME_UNKNOWN_ERROR_LABEL, outcomeUnknown, null, ErrorLogKind.INTERNAL_TRANSACTION);

    // 409 Conflict: a member of the cluster has not proved it can decode the replicated entry this operation
    // would be written as, so nothing was submitted (issue #7511). A conflict rather than a 5xx for the same
    // reason the two arms below are: the request is well formed and authorized, the server is healthy, and what
    // has to change before it succeeds is the state of the CLUSTER - finish the rolling upgrade, or restore
    // contact with the peer the message names - not anything about the request. A 5xx would tell a client or load
    // balancer to retry it blindly against another node, where it is refused identically.
    //
    // Before anything reaches the OperationNotAvailableException it extends: that parent means "this server cannot
    // do this at all" (HA not enabled), a permanent property of the deployment, while this clears itself the
    // moment the last node is up.
    final ClusterCapabilityNotReadyException capabilityNotReady = firstOf(e, cause,
            ClusterCapabilityNotReadyException.class);
    if (capabilityNotReady != null) {
      // The peers go in exceptionArgs, not only in the message: 'detail' - where the message lands - is concealed
      // in production, and a 409 that names no node tells an operator nothing they can act on. Same split
      // ResultSetTooLargeException makes, and the same reason. The per-peer REASONS stay in the message: they are
      // free-form probe-failure text that can carry a host, a port or a JDK exception message, which is exactly
      // what production mode conceals 'detail' for (PR #7555 review).
      return new ErrorClassification(409, "Cluster is not ready for this operation", capabilityNotReady,
              capabilityNotReady.toExceptionArgs(), ErrorLogKind.USER);
    }

    // 400: the operation cannot run on this server at all - 'connect cluster', 'disconnect cluster' or 'shutdown server <name>'
    // with HA not enabled (issue #12904). A permanent property of the deployment, so neither the 503 of a retry nor the 500 of a
    // server fault, which is what the generic CommandExecutionException arm below, which it extends, answered. gRPC answers it
    // FAILED_PRECONDITION. After the arm above, whose type extends this one. The label carries the fact for production mode,
    // where 'detail' is concealed
    final ServerControlPlane.OperationNotAvailableException notAvailableHere = firstOf(e, cause,
        ServerControlPlane.OperationNotAvailableException.class);
    if (notAvailableHere != null)
      return new ErrorClassification(400, "Operation not available on this server", notAvailableHere, null, ErrorLogKind.USER);

    // 409 Conflict: a backup, restore or import of this database is already running, and the per-database slot
    // BackupCoordinator hands out refused this one. The request is well formed and authorized, and retrying once
    // the other operation finishes is the fix - so it is a conflict, not a 500. 'trigger backup' answered this in
    // its own handler long before; the arm is here so 'restore database', 'restore backup' and 'import database'
    // answer it too rather than falling through to the generic internal-error arm (issue #7384).
    //
    // It matches the ENGINE's type, which ServerControlPlane.OperationInProgressException extends, so a SQL
    // 'BACKUP DATABASE' or 'IMPORT DATABASE' refused by the same slot gets the same 409 through
    // /api/v1/command rather than a 500 - one arm rather than two (issue #7443).
    final DatabaseOperationInProgressException inProgress = firstOf(e, cause,
            DatabaseOperationInProgressException.class);
    if (inProgress != null) {
      return new ErrorClassification(409, "Cannot execute command", inProgress, null, ErrorLogKind.USER);
    }

    // 409 Conflict: a GraphBatch load refused because another one is open on the same database (issue #11907). The same
    // "retryable once the other one finishes" as the arm above, and nothing of the refused load ran, yet it answered the
    // generic 500 "Internal error" and was logged with a stack trace per refused request. It needs an arm of its own because
    // its parent DatabaseOperationException has none and also stands for real faults, which must stay a 500. The label names
    // the condition, since 'detail' is concealed in production mode.
    final GraphBatchInProgressException batchInProgress = firstOf(e, cause, GraphBatchInProgressException.class);
    if (batchInProgress != null)
      return new ErrorClassification(409, "A GraphBatch load is already in progress on this database", batchInProgress, null,
          ErrorLogKind.USER);

    // 409 Conflict: the user name is taken (issue #10073). Not a security failure - it was answered 403 "Security error"
    // before, the status a non-root caller gets, so a client could not tell the two apart without matching on the
    // detail text. The label carries the fact for production mode, where 'detail' is concealed.
    final UserAlreadyExistsException userExists = firstOf(e, cause, UserAlreadyExistsException.class);
    if (userExists != null)
      return new ErrorClassification(409, "User already exists", userExists, null, ErrorLogKind.USER);

    // 409 Conflict: the database name is taken (issue #10074). It was a plain IllegalArgumentException, hence the 400 of
    // a malformed request below, while a name reserved for a running restore already answered 409. Before the
    // IllegalArgumentException arm because the type extends it, so embedded callers of the old type keep working. The
    // label carries the fact for production mode, where 'detail' is concealed.
    final DatabaseAlreadyExistsException databaseExists = firstOf(e, cause, DatabaseAlreadyExistsException.class);
    if (databaseExists != null)
      return new ErrorClassification(409, "Database already exists", databaseExists, null, ErrorLogKind.USER);

    // 409 Conflict: a schema object name is taken - a type, a property, an index, a bucket, a view, a function (issue #10153).
    // The same conflict as the two arms above, and it was a 500 ("Cannot execute command", or "Internal error" for the
    // SchemaException ones) logged SEVERE with a stack trace: a retry policy keyed on 5xx re-sent a CREATE TYPE that can only be
    // refused again. Before the CommandExecutionException arm and the generic 500, which it would otherwise reach. The label
    // names the kind for production mode, where 'detail' is concealed; exceptionArgs carries it for the client to rebuild.
    final AlreadyExistsException schemaObjectExists = firstOf(e, cause, AlreadyExistsException.class);
    if (schemaObjectExists != null)
      return new ErrorClassification(409, schemaObjectExists.getLabel(), schemaObjectExists,
          schemaObjectExists.getKind() != null ? schemaObjectExists.getKind().name() : null, ErrorLogKind.USER);

    // 409 Conflict: the statement names objects that exist and is refused for what the database holds now - a TRUNCATE or DROP
    // of a type that still has records, a DROP of a property an index uses (issue #11803). The message says how to resolve it,
    // and the same request is refused again until the state changes, so it is neither a server fault nor retryable. Before the
    // generic CommandExecutionException arm, which it extends and which answers 500
    final ObjectInUseException inUse = firstOf(e, cause, ObjectInUseException.class);
    if (inUse != null)
      return new ErrorClassification(409, "Object in use", inUse, null, ErrorLogKind.USER);

    // 409 Conflict: a statement that runs only in the implicit transaction of one request (CALL { ... } IN TRANSACTIONS), sent in
    // the transaction the caller opened with /begin. The session's state is the cause, the same request outside the transaction
    // runs, and it is refused again while the transaction is open (issue #12161). Before the generic CommandExecutionException
    // arm, which it extends and which answers 500
    final ImplicitTransactionRequiredException implicitOnly = firstOf(e, cause, ImplicitTransactionRequiredException.class);
    if (implicitOnly != null)
      return new ErrorClassification(409, "Cannot execute command in an explicit transaction", implicitOnly, null, ErrorLogKind.USER);

    // 400: the transaction took an explicit lock (LOCK TYPE / LOCK BUCKET) and then modified a resource the lock did not name, as
    // the other refusals of an explicit lock answer since issue #11893 (issue #14955). Before the TransactionException arm, which
    // it extends and which answers 500
    final ExplicitLockViolationException lockViolation = firstOf(e, cause, ExplicitLockViolationException.class);
    if (lockViolation != null)
      return new ErrorClassification(400, "Cannot commit transaction", lockViolation, null, ErrorLogKind.USER);

    // 409 Conflict (RFC 9110 15.5.10): a unique-constraint violation is a client data conflict, not a transient
    // server-availability problem. 503 told clients/load balancers the request was retry-worthy, amplifying the
    // bad write. See issue #4350. Searched down the whole chain when the classifier finds one there (issue #11973): a unique
    // index built over values that are not unique fails with the duplicated key under two IndexException wrappers, and the
    // statement wrapper on top, so a look at the first two links answered 500 for a CREATE CONSTRAINT ... IS UNIQUE
    DuplicatedKeyException dup = firstOf(e, cause, DuplicatedKeyException.class);
    if (dup == null && ErrorCategory.of(e) == ErrorCategory.DUPLICATED_KEY)
      dup = CauseChain.find(e, DuplicatedKeyException.class);
    if (dup != null) {
      return new ErrorClassification(409, "Found duplicate key in index", dup,
              dup.getIndexName() + "|" + (isProductionMode() ? ArcadeDBServer.CONCEALED_DUPLICATED_KEYS : dup.getKeys()) + "|"
                      + dup.getCurrentIndexedRID(), ErrorLogKind.USER);
    }

    // 503 + Retry-After, before the NeedRetryException arm below, which it extends: a node refused the request before
    // running it and said how long to wait - rebuilt by a follower from the answer to a SQL write it forwarded, such as
    // a leader's snapshot-install 503, which used to reach this chain as a plain TransactionException and leave as a
    // 500 with no back-off (issue #8355). The retry-after goes in exceptionArgs too, so the next hop can rebuild the
    // exception from the body alone.
    final RetryLaterException retryLater = firstOf(e, cause, RetryLaterException.class);
    if (retryLater != null) {
      final String retryAfter = String.valueOf(retryLater.getRetryAfterSeconds());
      return new ErrorClassification(503, "Cannot execute command", retryLater, retryAfter, ErrorLogKind.RETRYABLE,
          retryAfter);
    }

    // 503: a write a follower had to forward found no elected leader within its wait. Nothing was executed and an election clears
    // it. A TransactionException on purpose (not a NeedRetryException), so the retry loop of the request does not repeat the wait
    final LeaderNotAvailableException noLeader = firstOf(e, cause, LeaderNotAvailableException.class);
    if (noLeader != null)
      return retryable(noLeader, RETRY_WHEN_LESS_BUSY);
    // 503: a read that asked for a consistency level could not be confirmed against the quorum within its wait. Nothing was served.
    // Not a NeedRetryException for the same reason: the retry loop of the request would wait for the quorum again on every attempt
    final ReadConsistencyNotConfirmedException readNotConfirmed = firstOf(e, cause, ReadConsistencyNotConfirmedException.class);
    if (readNotConfirmed != null)
      return retryable(readNotConfirmed, RETRY_WHEN_LESS_BUSY);
    // 503: the conflict is transient and the same request can succeed as issued. Reached from inside the
    // auto-commit wrapper as well since #6201, which is where the engine raises most of them.
    final NeedRetryException retryable = firstOf(e, cause, NeedRetryException.class);
    if (retryable != null) {
      return retryable(retryable, RETRY_AT_ONCE);
    }

    // 503: a TimeSeries read was overtaken by a DOWNSAMPLE, which replaced the rows it had not reached yet with
    // coarser ones (issue #8166). Transient by construction in the same sense the two arms around it are:
    // downsampling a series is a maintenance event, not a per-request one, so the identical request re-issued
    // returns a whole answer at one resolution. It has to be mapped HERE rather than left to the generic 500,
    // because that 500 is precisely the outcome the refusal exists to replace - a client whose retry policy keys
    // on the status code cannot tell it apart from a real server fault, and the whole point of raising instead of
    // answering short was that the caller be able to act on it.
    final TimeSeriesWalkCoarsenedException coarsened = firstOf(e, cause, TimeSeriesWalkCoarsenedException.class);
    if (coarsened != null) {
      return retryable(coarsened, RETRY_AT_ONCE);
    }

    // 503: the queries running at the same time hold the heap budget all the queries share, and this one was refused
    // its share (issue #8591). Transient in the same sense as the arms above: the query fits the budget on its own, so
    // the identical request re-issued once the others complete can succeed. Decided here, ahead of the generic
    // CommandExecutionException arm below, which it extends and which would answer 500 - a server fault a client's
    // retry policy cannot tell from a real one. A query that alone needs more than the whole budget is refused with a
    // plain CommandExecutionException instead, since no retry can help it.
    final QueryHeapBudgetExceededException heapBudget = firstOf(e, cause, QueryHeapBudgetExceededException.class);
    if (heapBudget != null) {
      return retryable(heapBudget, RETRY_WHEN_LESS_BUSY);
    }

    // 503: the query admission gate did not start the query, because it waited in the queue too long or found the queue
    // full (issue #9518). Nothing of it ran, so the identical request re-issued later can succeed. Ahead of the generic
    // CommandExecutionException arm below for the same reason as the arm above.
    final QueryAdmissionException admission = firstOf(e, cause, QueryAdmissionException.class);
    if (admission != null) {
      return retryable(admission, RETRY_WHEN_LESS_BUSY);
    }

    // 503: an HA snapshot-reinstall resync (issue #5977 pattern) closed and reinstalled the database out from
    // under a handle a request had already resolved (or resolved while one was in flight). The condition is
    // transient by construction - a handle resolved a moment later sees the reinstalled database - so it must be
    // reported the same retryable way a Raft conflict already is, instead of the opaque 500 it fell through to
    // before, which RemoteHttpComponent's NeedRetryException-driven auto-retry never saw (issue #6770).
    //
    // Scope: only the reinstall's own close, which closes the handle FOR REOPEN and so raises the
    // DatabaseIsReopeningException subtype. A concurrent DROP/CLOSE DATABASE admin action, or a shutdown, raises the
    // plain DatabaseIsClosedException on a still in-flight request, and that close is permanent: answered as the 404
    // below, the same verdict the retry it used to be given ended in once it re-resolved the name (issues #6778,
    // #8199). ErrorCategory draws the same line between the two for every other wire protocol: RETRY for the reopen, and
    // UNAVAILABLE, not a server fault, for the plain close (issue #10692).
    final DatabaseIsReopeningException databaseReopening = firstOf(e, cause, DatabaseIsReopeningException.class);
    if (databaseReopening != null) {
      return retryable(databaseReopening, RETRY_AT_ONCE);
    }

    // 404: the caller named a database this server does not have - permanent, and the caller's to correct. The resolver raises
    // this narrower type for every such name, allowLoad=false included (issue #10872), so it is decided first.
    final DatabaseNotFoundException noDatabase = firstOf(e, cause, DatabaseNotFoundException.class);
    if (noDatabase != null) {
      return new ErrorClassification(404, "Database not found", noDatabase, null, ErrorLogKind.USER);
    }

    // 503: the database exists and cannot serve the request now - closed by a 'close database', held by a restore (which also
    // refuses its writes while it stays readable, issue #10689), being dropped, or a copy an HA install or resync has to reconcile
    // first. The operator or the cluster caused it, and it clears without the caller changing anything: ErrorCategory.UNAVAILABLE,
    // which every other wire protocol answers apart from a missing database too. It used to be the 404 of a name that is no
    // database, with the same label and exception class, so in production mode, which conceals the detail, the two bodies were
    // identical (issue #10872). The label names the state, since the detail is concealed, and the reason travels in
    // exceptionArgs for the remote client to rebuild. No Retry-After: how long an operator keeps a database closed is not
    // something the server knows.
    final DatabaseNotAvailableException notAvailable = firstOf(e, cause, DatabaseNotAvailableException.class);
    if (notAvailable != null) {
      return new ErrorClassification(503, notAvailable.getReason().label(), notAvailable, notAvailable.getReason().name(),
          ErrorLogKind.RETRYABLE);
    }

    // The close the arm above leaves out (issue #8199). A server shutting down closes every database under the requests
    // still in flight: transient for a client, which retries on another node or once this one is back, so it keeps the
    // 503 it has always had. Otherwise a DROP/CLOSE DATABASE, or a restore, closed the handle a request had resolved. The
    // answer is the one the next request gets from the resolver (issue #10872): 503 while the database is still there - closed
    // by command, held by a restore, its files still being deleted - and 404 once nothing of it is left.
    final DatabaseIsClosedException databaseClosed = firstOf(e, cause, DatabaseIsClosedException.class);
    if (databaseClosed != null) {
      if (isServerShuttingDown())
        // no Retry-After: how long the server takes to come back is not known here
        return retryable(databaseClosed, null);
      final ArcadeDBServer server = httpServer != null ? httpServer.getServer() : null;
      final String closedName = databaseClosed.getDatabaseName();
      // Reported as the typed refusal the resolver gives the next request, with its reason: an untyped 503 would reach the remote
      // client as a NeedRetryException and have the command sent again to whatever replaces the database
      if (server != null && closedName != null && server.isDatabaseOfServer(closedName))
        return new ErrorClassification(503, DatabaseNotAvailableException.Reason.CLOSED.label(),
            new DatabaseNotAvailableException(databaseClosed.getMessage(), DatabaseNotAvailableException.Reason.CLOSED),
            DatabaseNotAvailableException.Reason.CLOSED.name(), ErrorLogKind.RETRYABLE);
      return new ErrorClassification(404, "Database is closed", databaseClosed, null, ErrorLogKind.USER);
    }

    final RecordNotFoundException notFound = firstOf(e, cause, RecordNotFoundException.class);
    if (notFound != null) {
      return new ErrorClassification(404, "Record not found", notFound, null, ErrorLogKind.USER);
    }

    // 404 Not Found: an entity the statement deleted itself, read or linked later in it (openCypher's DeletedEntityAccess, issue
    // #11974). The caller's statement, which no retry fixes, as Neo4j answers it (EntityNotFound). Before the generic
    // CommandExecutionException arm, which it extends and which answers 500
    final DeletedEntityException deletedEntity = CauseChain.find(e, DeletedEntityException.class);
    if (deletedEntity != null)
      return new ErrorClassification(404, "Entity deleted", deletedEntity, null, ErrorLogKind.USER);

    final QueryNotIdempotentException notIdempotent = firstOf(e, cause, QueryNotIdempotentException.class);
    if (notIdempotent != null) {
      return new ErrorClassification(400, "Query is not idempotent", notIdempotent, null, ErrorLogKind.USER);
    }

    // The whole chain is searched here rather than only the two throwables above, because the arithmetic error
    // is wrapped differently depending on how the request arrived: directly, inside the auto-commit wrapper, or
    // with the JDK ArithmeticException it came from as its own cause. An integer overflow or a division by zero
    // is decided by the values the caller supplied, not by anything wrong with the server, and Neo4j classifies
    // the whole category as a client error (Neo.ClientError.Statement.ArithmeticError). See issue #5602.
    final ArithmeticErrorException arithmetic = arithmeticError(e);
    if (arithmetic != null) {
      return new ErrorClassification(400, "Cannot execute command", arithmetic, null, ErrorLogKind.USER);
    }

    // A value of the wrong type for what the query did with it - a property read off a list (issue #11211), a map a
    // property cannot hold (InvalidPropertyTypeException, issue #7729). Like the arithmetic arm above it has to be
    // decided before the generic CommandExecutionException arm further down, which it extends and which answers
    // 500: the statement is fine and so is the server, the value the caller made the operation meet is not one it
    // is defined for. The whole chain is searched, for the same reason the arithmetic arm searches it: the wrapping
    // depends on how the request arrived.
    final TypeMismatchException typeMismatch = typeMismatch(e);
    if (typeMismatch != null) {
      return new ErrorClassification(400, "Cannot execute command", typeMismatch, null, ErrorLogKind.USER);
    }

    // A function or procedure called with an argument value it is not defined for - a null where it needs a value, text that
    // does not parse, a number out of range (issue #11589). The same reasoning and the same chain-wide search as the type
    // mismatch above, and for the same reason ahead of the generic CommandExecutionException arm, which it extends
    final InvalidArgumentException invalidArgument = CauseChain.find(e, InvalidArgumentException.class);
    if (invalidArgument != null) {
      return new ErrorClassification(400, "Cannot execute command", invalidArgument, null, ErrorLogKind.USER);
    }

    // Ahead of the JSON arm below, which is the precedence the old CommandExecutionException|CommandParsingException
    // chain had: a statement whose text failed to parse is reported as the parsing failure it is, even when the
    // parser's own cause happens to be a JSONException. Both answer 400, so the order decides the message and the
    // wire contract's exception field, not the status - and "the query text is invalid" is the actionable half,
    // while how the parser tripped over it is an implementation detail.
    //
    // A parsing/semantic validation error (malformed query, unknown variable, invalid MERGE rebind, unsupported
    // Gremlin syntax such as Groovy closures, ...) is a client error - the query text is invalid, not an
    // internal server fault. Surfaced with the real validation message so API consumers can fix the query,
    // instead of a misleading 500. See issues #5191 and #5201.
    // The Lucene parser refusing the search expression the caller supplied. Its own arm rather than a wrap at
    // every call site, because the call sites keep arriving: issue #7393 re-typed the two the report came in
    // through and #7862 found four more - SEARCH_INDEX(), SEARCH_FIELDS() and the two db.index.fulltext.query
    // procedures - still answering 500 with a stack trace for a client's typo. FullTextQueryParseException
    // extends IndexException, which has NO arm here and must not get one: a tokenizer, an analyzer or an index
    // read failing IS a server fault. Only the parser's own exception is a client error, so only it is named.
    // Placed above the parsing arm because the two say the same thing and this one says which parser.
    final FullTextQueryParseException fullTextParsing = firstOf(e, cause, FullTextQueryParseException.class);
    if (fullTextParsing != null) {
      return new ErrorClassification(400, "Cannot execute command", fullTextParsing, null, ErrorLogKind.USER);
    }

    final CommandParsingException parsing = firstOf(e, cause, CommandParsingException.class);
    if (parsing != null) {
      return new ErrorClassification(400, "Cannot execute command", parsing, null, ErrorLogKind.USER);
    }

    // A call of a function nothing answers (issue #11314): the caller's mistake, as the parsing arm above treats openCypher's
    // refusal of the same call. Ahead of the generic CommandExecutionException arm, which it extends and which answers 500
    final UnknownFunctionException unknownFunction = firstOf(e, cause, UnknownFunctionException.class);
    if (unknownFunction != null) {
      return new ErrorClassification(400, "Cannot execute command", unknownFunction, null, ErrorLogKind.USER);
    }

    // A type, an index, a bucket, a property, a trigger or a view the statement names and the schema does not define (issue
    // #11384): the caller's mistake, as every other protocol answers it (ErrorCategory.SCHEMA). It answered 500 "Internal error",
    // logged with a stack trace, whichever statement met the name. Only a SchemaException with no cause: one that carries the
    // failure under it (a dictionary update that could not be written) is a server fault and keeps the 500 below
    final SchemaException schemaRefusal = firstOf(e, cause, SchemaException.class);
    if (schemaRefusal != null && schemaRefusal.getCause() == null) {
      return new ErrorClassification(400, "Schema error", schemaRefusal, null, ErrorLogKind.USER);
    }

    // A value a declared constraint refuses - NOT NULL, a MAX, a REGEXP - or that a listener vetoed (RecordVetoedException):
    // the request is refused, the server is fine. It answered 500 "Internal error" with a stack trace in the log, since no arm
    // named the type (issue #11314). The constraint goes in exceptionArgs, so the Java client rebuilds the kind, and in the
    // label, which survives production mode where 'detail' is concealed. Searched down the whole chain when the classifier finds one
    // there, as the duplicated key above is: a CREATE INDEX over a stored value too big for an index page fails with it under the
    // index builder's IndexException and the commit wrapper, and answered 500 while gRPC answered INVALID_ARGUMENT (issue #14927)
    ValidationException invalid = firstOf(e, cause, ValidationException.class);
    if (invalid == null && ErrorCategory.of(e) == ErrorCategory.VALIDATION)
      invalid = CauseChain.find(e, ValidationException.class);
    if (invalid != null) {
      final ValidationException.Kind kind = invalid.getKind();
      return new ErrorClassification(400, kind != null ? "Constraint violated (" + kind.name() + ")" : "Validation error", invalid,
          kind != null ? kind.name() : null, ErrorLogKind.USER);
    }

    // The request payload is missing a property, carries a null where a value is required, or holds the wrong
    // type for it: a malformed request, not a server fault. Without this it degraded to 500 (issue #5935).
    final JSONException invalidJson = firstOf(e, cause, JSONException.class);
    if (invalidJson != null) {
      return new ErrorClassification(400, "Invalid JSON payload", invalidJson, null, ErrorLogKind.USER);
    }

    // A backup command refused for what the caller asked: a file name it does not accept, an archive that is not there, a target
    // database that is taken without overwrite, an archive that cannot be read (issue #12406). The reason goes in the label, not
    // only in 'detail': detail is concealed in production mode, and the generic "Cannot execute command" left the operator unable
    // to tell the four apart. Ahead of the IllegalArgumentException arm below, which it extends
    final BackupRefusedException backupRefused = firstOf(e, cause, BackupRefusedException.class);
    if (backupRefused != null) {
      return new ErrorClassification(400, backupRefused.getMessage(), backupRefused, null, ErrorLogKind.USER);
    }

    // An index build refused for the definition the caller wrote (a FULL_TEXT analyzer class that does not exist, which only the
    // index factory can find out) or for a key a NULL_STRATEGY ERROR index refuses: the same refusal INSERT answers 400. A definition
    // the statement alone gets wrong never reaches the build and is the IllegalArgumentException below. IndexException has NO arm of
    // its own, a build that failed is a server fault, so the build says which it was with this subtype. Ahead of the
    // IllegalArgumentException arm only for the reading order: the refusal sits one link below the build's wrapper, which is not
    // one of the generic wrappers the unwrapping above knows
    final IndexBuildRefusedException buildRefused = firstOf(e, cause, IndexBuildRefusedException.class);
    if (buildRefused != null) {
      return new ErrorClassification(400, "Cannot execute command", buildRefused, null, ErrorLogKind.USER);
    }

    // The reason goes in the label: 'detail' is concealed in production mode, and the client has to be told what to do (issue #15819)
    final LinkedRecordsNotSupportedException linkedRecords = firstOf(e, cause, LinkedRecordsNotSupportedException.class);
    if (linkedRecords != null)
      return new ErrorClassification(400, linkedRecords.getMessage(), linkedRecords, null, ErrorLogKind.USER);

    // A change of a server setting the server or a plugin refused (issues #9749 and #15046). The refusal is worded for the
    // operator who asked for the change, an administrator, and it goes in the label, not only in 'detail': detail is concealed in
    // production mode, and the generic "Cannot execute command" told the operator neither which setting nor which value is
    // accepted. Ahead of the IllegalArgumentException arm below, which it extends
    final ServerSettingRefusedException settingRefused = firstOf(e, cause, ServerSettingRefusedException.class);
    if (settingRefused != null && settingRefused.getMessage() != null) {
      return new ErrorClassification(400, settingRefused.getMessage(), settingRefused, null, ErrorLogKind.USER);
    }

    // Bad client input (malformed parameter, unparseable marker, ...).
    final IllegalArgumentException badArgument = firstOf(e, cause, IllegalArgumentException.class);
    if (badArgument != null) {
      return new ErrorClassification(400, "Cannot execute command", badArgument, null, ErrorLogKind.USER);
    }

    // 400: the statement ran out of the time its caller gave it (a TIMEOUT clause) or the operator gave the caller (the group
    // readTimeout, arcadedb.command.timeout). Every other wire protocol answers it as its own timeout code
    // (ErrorCategory.TIMEOUT); here it fell through to the generic 500, which monitoring counts as a server failure and a client
    // cannot tell from one (issue #12923). The label and the exception field tell it from the other 400s.
    //
    // Not 408, the status that reads closest: a browser resends a request answered 408 on a reused HTTP/1.1 connection by
    // itself, POST included, so from Studio the statement that just proved too expensive would run again, more than once. And
    // not 504, which says the outcome is unknown (the arm above), while a timeout rolled its statement back.
    //
    // Decided by ErrorCategory and last among the caller's errors, as there: a chain that also carries a conflict or any other
    // classified failure keeps that verdict (COMMIT RETRY giving up at the command deadline carries the conflict as its cause).
    // Nor a block that committed part of its work before the deadline, which carries the TransactionException built for it
    // under the timeout (TransactionContext.notReplayable, issue #13251): it keeps the 500 and its own message, so nothing
    // reads it as a statement to send again with a larger limit. The chain is searched to any depth, since the engine wraps
    // the timeout in a planner or commit failure, more than once on some paths.
    final TimeoutException timeout = CauseChain.find(e, TimeoutException.class);
    if (timeout != null && ErrorCategory.of(e) == ErrorCategory.TIMEOUT
        && CauseChain.find(timeout.getCause(), TransactionException.class) == null)
      return new ErrorClassification(400, "Timeout", timeout, null, ErrorLogKind.USER);

    // A refusal the arms above did not find because it sits more than one level under the generic wrapper (issue #13942)
    final ErrorClassification buried = classifyBuriedFailure(e, cause);
    if (buried != null)
      return buried;

    // A failure of the caller's own script - a JavaScript one that does not compile, or that fails while it runs
    // (issue #14073). The script is the caller's, so it is the caller's mistake, exactly like the statement that does
    // not parse and the function that does not exist, which the arms above answer 400. After every typed arm and the
    // buried-failure search, so a failure the chain names keeps its own answer, and ahead of the generic
    // CommandExecutionException arm below, which it extends and which answers 500.
    final CommandScriptException scriptFailure = firstOf(e, cause, CommandScriptException.class);
    if (scriptFailure != null)
      return new ErrorClassification(400, "Cannot execute command", scriptFailure, null, ErrorLogKind.USER);

    // From here on nothing identified the failure as a client error, so the two generic wrappers answer for
    // whatever they carry. UNEXPECTED INTERNAL ERROR: log the FULL stack trace - passing the throwable is what
    // makes the logger emit one, and without it a BufferUnderflowException from a truncated record read was not
    // diagnosable at any log level.
    final CommandExecutionException commandFailure = firstOf(e, cause, CommandExecutionException.class);
    if (commandFailure != null) {
      // The failure happened during execute(), not at commit, so the honest label is "Cannot execute command".
      // The 500 stands: a runtime server-side error, matching Apache TinkerPop's SERVER_ERROR_SCRIPT_EVALUATION
      // mapping (issue #5219).
      //
      // Reported as itself and not as its cause, unlike the TransactionException arm below: this type is raised
      // BY the engine to say what failed, so its message is the diagnosis - "Backup failed for database 'x' to
      // directory 'y'" over a bare reflection failure - and dropping it would leave the client with the plumbing
      // and none of the context. Nothing is lost either way, since the error body's detail field renders the
      // whole cause chain and the logger prints it as "Caused by".
      return new ErrorClassification(500, "Cannot execute command", commandFailure, null, ErrorLogKind.INTERNAL_COMMAND);
    }

    if (firstOf(e, cause, TransactionException.class) != null) {
      // Reported as its CAUSE, unlike the arm above: this wrapper is put on by the plumbing rather than raised by
      // it, so its message ("Error on executing command") says nothing the label does not, while the cause is the
      // real fault - and the wire contract's exception field is what a customer report is diagnosed from.
      return new ErrorClassification(500, "Error on transaction commit", cause, null, ErrorLogKind.INTERNAL_TRANSACTION);
    }

    // Last resort, and the only place the cause chain is walked to any depth for a security failure: one buried
    // under an unrecognised wrapper must still be answered as one. Deliberately below every arm above, so a
    // recognised mapping keeps deciding - which is where this walk already sat, in the catch-Throwable arm. It
    // asks isSecurityFailure like the shallow probe does: the walk used to test only SecurityException, so a
    // ServerSecurityException buried two levels deep came out as a generic 500 while the same exception one
    // level up came out as 403.
    for (Throwable deep = e; deep != null; deep = deep.getCause())
      if (isSecurityFailure(deep)) {
        return new ErrorClassification(403, "Security error", deep, null, ErrorLogKind.SECURITY);
      }

    // UNEXPECTED RAW THROWABLE (typical for non-database handlers): same treatment as the other
    // unexpected-internal-error arms - full stack trace, visible in production mode (issue #5374).
    return new ErrorClassification(500, "Internal error", e, null, ErrorLogKind.INTERNAL_COMMAND);
  }

  /**
   * Answers a failure that reached the request boundary: {@link #classifyError} decides, this only logs what it
   * decided and sends it. Deliberately nothing else - a mapping added here instead of there would be the second
   * chain issue #7396 removed.
   */
  private void sendMappedErrorResponse(final HttpServerExchange exchange, final Throwable e) {
    final ErrorClassification classification = classifyError(e);
    rebaseSyntaxErrorPosition(exchange, classification.reported());
    logClassifiedError(classification);
    if (classification.retryAfter() != null && !exchange.isResponseStarted())
      exchange.getResponseHeaders().put(RETRY_AFTER_HEADER, classification.retryAfter());
    // A body refused mid-stream is discarded for a bounded budget at most, then cut off (issue #8081)
    sendErrorResponse(exchange, classification.status(), classification.message(), classification.reported(),
        classification.exceptionArgs(),
        classification.reported() instanceof RequestTooBigException
            || classification.reported() instanceof RequestBodyTooSlowException ? DISCARD_REFUSED_BODY_THEN_END_EXCHANGE : null);
  }

  /**
   * Ends the exchange of a 413 for a body refused mid-stream (issue #8081): what is left of the body is read and
   * discarded up to {@link #REFUSED_BODY_DISCARD_BUDGET}, and past that the request is cut off.
   * <p>
   * Undertow ends such an exchange by DRAINING the rest of the body ({@code UndertowInputStream.close()}, then
   * {@code HttpServerExchange.endExchange()}), however long it is: a body that never ends kept a worker thread reading
   * and discarding it for as long as the client kept sending, on HTTP/2 and on a kept-alive HTTP/1.1 connection alike,
   * and the HTTP/2 client never saw its request complete, since a client finishes sending before it reports the answer.
   * The cap bounded the heap, not the work.
   * <p>
   * Cutting the body off at once is not the answer either. On HTTP/1.1 it means closing a connection the client is still
   * writing to, whose reset can discard the 413 before the client reads it. On HTTP/2 the client may have DATA in
   * flight when the stream is reset, and Undertow answers such late frames with {@code GOAWAY} (see
   * {@link Http2StreamReset}), ending every other stream the client has on that connection. So the rest of the body is
   * read on this thread, which was already reading it, for a bounded budget - the same lingering close a front-end proxy
   * performs. A body that ends within it finishes cleanly and the connection is reused; past it, the HTTP/2 stream is
   * reset alone with {@code NO_ERROR}, the code RFC 9113, section 8.1, gives a server that answered before the request
   * ended, and the HTTP/1.1 connection is closed. Either way the request is then marked read, so ending the exchange
   * has nothing left to drain. The response was sent with its length, so the write completed it before any of this.
   */
  private static final IoCallback DISCARD_REFUSED_BODY_THEN_END_EXCHANGE = new IoCallback() {
    @Override
    public void onComplete(final HttpServerExchange completed, final Sender sender) {
      discardOrCutOffRequestBody(completed);
      IoCallback.END_EXCHANGE.onComplete(completed, sender);
    }

    @Override
    public void onException(final HttpServerExchange failed, final Sender sender, final IOException exception) {
      IoCallback.END_EXCHANGE.onException(failed, sender, exception);
    }
  };

  /**
   * Ends the request side of an exchange whose response is complete while its body may not be: what is left of it is read and
   * discarded for a bounded budget ({@link #discardRestOfRequestBody}), past which the request is cut off.
   */
  static void discardOrCutOffRequestBody(final HttpServerExchange exchange) {
    if (discardRestOfRequestBody(exchange))
      return;
    if (Protocols.HTTP_2_0.equals(exchange.getProtocol()))
      Http2StreamReset.resetWithNoError(exchange);
    else
      IoUtils.safeClose(exchange.getConnection());
    try {
      // Nothing more will be read: closing the stream now records that, where the close at the end of the exchange
      // would wait for the end of the body
      if (exchange.isBlocking())
        exchange.getInputStream().close();
    } catch (final IOException e) {
      // The stream or the connection was ended under it, which is the point
      LogManager.instance().log(AbstractServerHttpHandler.class, Level.FINE, "Refused request body closed: %s", e.getMessage());
    }
    Connectors.terminateRequest(exchange);
  }

  /**
   * Reads and discards the rest of the request body, up to {@link #REFUSED_BODY_DISCARD_BUDGET} bytes and
   * {@link #REFUSED_BODY_DISCARD_MAX_NANOS}, whichever comes first.
   *
   * @return true when the body ended within the budget
   */
  static boolean discardRestOfRequestBody(final HttpServerExchange exchange) {
    if (!exchange.isBlocking() || RequestBodyTransferRate.isRefused(exchange))
      return false;
    final byte[] scratch = new byte[REQUEST_BODY_READ_BUFFER_SIZE];
    final long deadline = System.nanoTime() + REFUSED_BODY_DISCARD_MAX_NANOS;
    long discarded = 0;
    try {
      final InputStream in = exchange.getInputStream();
      int read;
      while ((read = in.read(scratch)) != -1) {
        discarded += read;
        if (discarded > REFUSED_BODY_DISCARD_BUDGET || System.nanoTime() - deadline > 0)
          return false;
      }
      return true;
    } catch (final IOException e) {
      return false;
    }
  }

  /**
   * What {@link #classifyError} decided for a failure: the HTTP status, the client-facing label (the body's
   * {@code error} field), the throwable reported on the wire contract's {@code exception} field (not always the
   * one raised: a {@code TransactionException} is reported as its cause), the structured {@code exceptionArgs},
   * how the failure is logged, and the {@code Retry-After} header to send with it, or null for none.
   */
  protected record ErrorClassification(int status, String message, Throwable reported, String exceptionArgs,
                                       ErrorLogKind logKind, String retryAfter) {
    /** A classification that sends no {@code Retry-After}: every arm but the in-flight and retry-later refusals. */
    protected ErrorClassification(final int status, final String message, final Throwable reported,
        final String exceptionArgs, final ErrorLogKind logKind) {
      this(status, message, reported, exceptionArgs, logKind, null);
    }
  }

  /**
   * How a classified failure is logged. Kept with the classification rather than decided again by the sender, so
   * the level and the stack-trace choice stay exactly what each arm of {@link #classifyError} has always used.
   */
  protected enum ErrorLogKind {
    /** A security refusal: flood-protected level, message only. */
    SECURITY,
    /** A failure the caller caused: flood-protected level, message only - the client is told anyway. */
    USER,
    /** A transaction session that no longer resolves: FINE, message only. */
    SESSION,
    /** A transient failure the caller can retry as-is: FINE, message only. */
    RETRYABLE,
    /** An unexpected failure while executing: internal-error level WITH the stack trace. */
    INTERNAL_COMMAND,
    /** An unexpected failure under the transaction wrapper: internal-error level WITH the stack trace. */
    INTERNAL_TRANSACTION
  }

  private void logClassifiedError(final ErrorClassification classification) {
    final Throwable reported = classification.reported();
    switch (classification.logKind()) {
    case SECURITY -> LogManager.instance()
        .log(this, getUserSevereErrorLogLevel(), "Security error on command execution (%s): %s",
            SecurityException.class.getSimpleName(), reported.getMessage());
    case USER -> LogManager.instance()
        .log(this, getUserSevereErrorLogLevel(), "Error on command execution (%s): %s", getClass().getSimpleName(),
            reported.getMessage());
    case SESSION -> LogManager.instance()
        .log(this, Level.FINE, "Transaction session error on command execution (%s): %s", getClass().getSimpleName(),
            reported.getMessage());
    case RETRYABLE -> LogManager.instance()
        .log(this, Level.FINE, "Error on command execution (%s): %s", getClass().getSimpleName(), reported.getMessage());
    case INTERNAL_COMMAND -> LogManager.instance()
        .log(this, getInternalErrorLogLevel(), "Error on command execution (%s)", reported, getClass().getSimpleName());
    case INTERNAL_TRANSACTION -> LogManager.instance()
        .log(this, getInternalErrorLogLevel(), "Error on transaction execution (%s)", reported,
            getClass().getSimpleName());
    }
  }

  /**
   * The answer for a failure that sits more than one level under a generic wrapper, or {@code null} when there is none to give
   * (issue #13942). {@link #classifyError} unwraps one level, which is enough while at most one wrapper is produced, and a control
   * plane operation produces two: {@code import database} fails with a {@link CommandExecutionException} around the importer's own
   * wrapper around the engine's refusal (the importer wraps once more for the record it could not load), so a schema, validation,
   * parsing, not-found, already-exists or retryable refusal raised by the importer answered the generic 500, a server fault in a
   * client's retry policy and in the log.
   * <p>
   * Taken only when {@link ErrorCategory} says the chain is not a server fault, so what the engine classifies stays the engine's
   * verdict, and answered by {@link #classifyError} itself on each layer below the wrapper, so the status, the label and the log
   * treatment are those of the arm the refusal would have met bare. The first layer that answers anything but the generic 500
   * decides, which is how a refusal that carries a server fault under it (a {@link SchemaException} with a cause) keeps the 500.
   * <p>
   * Looks only through the layers that carry no classification of their own: the generic wrappers and the importer's. Any other
   * layer is a failure the engine raised to say what failed, and it keeps the 500 it always had, whatever refusal sits under it:
   * the {@code BACKUP} statement raises a {@link CommandExecutionException} around the reflective call into the integration
   * module, around a {@code BackupException}, around the {@link IllegalArgumentException} of a path it refuses, and a failed backup
   * is an execution error, not a 400 (issue #2244).
   *
   * @param e     the failure that reached the request boundary
   * @param cause {@code e} unwrapped by one level when it is a generic wrapper, {@code e} itself otherwise
   */
  private ErrorClassification classifyBuriedFailure(final Throwable e, final Throwable cause) {
    // Any other type is answered as itself, cause or no cause (see classifyError)
    if (cause == e || ErrorCategory.of(e) == ErrorCategory.SERVER)
      return null;

    int depth = 0;
    Throwable wrapper = cause;
    for (Throwable layer = cause.getCause(); layer != null && depth++ < MAX_CAUSE_WALK_DEPTH; wrapper = layer, layer = layer.getCause()) {
      // The layer is only looked at through a wrapper: below anything else the failure is that layer's to describe
      if (!isGenericWrapper(wrapper) && !isImporterWrapper(wrapper))
        return null;

      final ErrorClassification classification = classifyError(layer);
      if (classification.status() != 500)
        return classification;
    }
    return null;
  }

  /**
   * Whether {@code e} is the exception the importer wraps every failure in. Named, not referenced: the server does not depend on
   * the integration module, which it reaches by reflection (see {@code ServerControlPlane#runImport}).
   */
  private static boolean isImporterWrapper(final Throwable e) {
    return IMPORTER_WRAPPER_CLASS.equals(e.getClass().getName());
  }

  /**
   * Whether {@code e} is a security refusal the client must be told about as a 403. Two unrelated types express
   * one thing: {@link ServerSecurityException} extends {@code ServerException}, NOT {@link SecurityException}, so
   * neither {@code instanceof} implies the other and asking for one of them is always a half-answer. Written once
   * so the shallow probe and the last-resort cause walk cannot disagree about what counts.
   */
  private static boolean isSecurityFailure(final Throwable e) {
    return e instanceof SecurityException || e instanceof ServerSecurityException;
  }

  /**
   * The exceptions {@link #sendMappedErrorResponse} looks through rather than at: they carry no classification
   * of their own beyond "something failed while executing/committing", and the failure that matters is their
   * cause. Every other type is answered as itself, cause or no cause.
   */
  private static boolean isGenericWrapper(final Throwable e) {
    return e instanceof TransactionException || e instanceof CommandExecutionException
            || e instanceof CommandParsingException
            // UncheckedIOException is the definition above applied literally: it says "an IO failure happened"
            // and carries no classification of its own, so the failure that matters is always its cause. The
            // server's own reason for listing it is readRequestBody, which uses it to carry the body-too-large
            // refusal out of a call that cannot declare a checked exception (issue #7772).
            //
            // It is not the only producer that can reach this boundary - the two others in the tree are
            // LocalDatabase and JsonlExporterFormat:
            //   $ grep -rn --include='*.java' 'throw new UncheckedIOException' . | grep '/src/main/'
            //   integration/.../exporter/format/JsonlExporterFormat.java:345
            //   server/.../http/handler/AbstractServerHttpHandler.java:321
            //   engine/.../database/LocalDatabase.java:592
            // Both of those wrap a plain IOException, which no arm below classifies either, so unwrapping leaves
            // them on the same generic 500 they reached before.
            || e instanceof UncheckedIOException;
  }

  /**
   * Whether this server is shutting down, which is what turns a closed database into a transient failure (issue #8199).
   * Read without synchronization: the shutdown sets the status before it closes a database, so a request failing on a
   * database the shutdown closed always sees it.
   */
  private boolean isServerShuttingDown() {
    final ArcadeDBServer server = httpServer != null ? httpServer.getServer() : null;
    return server != null && server.getStatus() == ArcadeDBServer.STATUS.SHUTTING_DOWN;
  }

  /**
   * The first of {@code e} and its unwrapped {@code cause} that is an instance of {@code type}, or {@code null}
   * when neither is. {@code e} is tested first so a mapping reports the outermost throwable of its own type,
   * which is the one carrying the message and the structured arguments the client is given.
   */
  private static <T> T firstOf(final Throwable e, final Throwable cause, final Class<T> type) {
    if (type.isInstance(e))
      return type.cast(e);
    if (type.isInstance(cause))
      return type.cast(cause);
    return null;
  }

  /**
   * A 503 for a failure the caller can retry as-is - a Raft conflict, a resync race, or a TimeSeries read a
   * downsample overtook, all transient by construction. Shared by the {@link NeedRetryException},
   * {@link DatabaseIsReopeningException} and {@link TimeSeriesWalkCoarsenedException} arms of {@link #classifyError}, and
   * by a database closed by a shutdown. {@code retryAfter} is the {@code Retry-After} the answer carries ({@link #RETRY_AT_ONCE},
   * {@link #RETRY_WHEN_LESS_BUSY}), null for none: a commit that lost a race used to answer without one, so a client reading the
   * status alone could not tell a conflict that clears by itself from a busy server (issues #12440, #12441).
   */
  private static ErrorClassification retryable(final Throwable retryable, final String retryAfter) {
    return new ErrorClassification(503, "Cannot execute command", retryable, null, ErrorLogKind.RETRYABLE, retryAfter);
  }

  /**
   * Drops every cached timer. A cached {@link Timer} is bound to the registries backing
   * {@code Metrics.globalRegistry} when it was built, so it must not outlive them: recording into a meter
   * whose backing registry is gone silently discards the sample. Called when the server dismantles the
   * metrics subsystem, so the next server generation rebuilds its timers from scratch.
   */
  public static void invalidateTimerCache() {
    HTTP_REQUEST_TIMERS.clear();
    // No timer is left to carry a name: the next generation starts with the whole budget
    DATABASE_BUDGET.reset();
  }

  /**
   * Removes the {@code arcadedb.http.requests} timers of a dropped database, from the cache and from the registries: nothing else
   * removes them, so a server that creates and drops databases listed all of them in every scrape for the life of the JVM. The
   * name gives its place in the {@code db} tag budget back, once its timers are gone, so the budget bounds the databases that
   * have series and not the ones the server ever had (issue #15077). A database created again under the name registers its
   * timers again.
   * <p>
   * Reached through {@link DroppedDatabaseMetrics#remove(String)}, which says when (a drop, never a deregistration) and holds the
   * one rule for the values of the tag that name no database. A request of the database that ends after this is tagged
   * {@link #UNKNOWN_DB_TAG}: {@link #databaseTag} asks whether the database is there right before the timer is resolved, and
   * {@link #httpRequestTimer} refuses, on a miss, the name of a request that asked a moment before the drop and resolves its
   * timer a moment after, by the rule the two other caches follow ({@link DroppedDatabaseMetrics#isDropped}).
   */
  public static void removeDatabaseTimers(final String database) {
    if (DroppedDatabaseMetrics.isReservedDbTag(database))
      return;
    HTTP_REQUEST_TIMERS.values().removeIf(timer -> {
      if (!database.equals(timer.getId().getTag("db")))
        return false;
      Metrics.globalRegistry.remove(timer);
      return true;
    });
    DATABASE_BUDGET.release(database);
  }

  /**
   * The registry-side backstop of the {@code db} tag of {@code arcadedb.http.requests}: denies the meter of a database name the
   * budget of this handler does not admit. It asks the budget {@link #httpRequestTimer} asks, so the two agree on which names fit
   * and a dropped database frees its slot for both.
   */
  public static MeterFilter databaseTagFilter() {
    return DATABASE_BUDGET.meterFilter("arcadedb.http.requests");
  }

  /**
   * Returns the bounded {@code method} tag for a request: the method itself when it is one of the standard HTTP
   * methods, {@link #OTHER_METHOD_TAG} for any other token. Idempotent. Package-private for direct unit testing.
   */
  static String methodTag(final String method) {
    return STANDARD_METHOD_TAGS.contains(method) ? method : OTHER_METHOD_TAG;
  }

  // @VisibleForTesting
  static int httpRequestTimerCacheSize() {
    return HTTP_REQUEST_TIMERS.size();
  }

  /**
   * Resolves (and caches) the {@code arcadedb.http.requests} RED timer for the given bounded tag tuple.
   * Building the timer once per distinct {@code method|path|status|db} tuple and reusing it removes the
   * per-request {@code Timer.Builder}/{@code Tags}/{@code Meter.Id} allocation and registry hash lookup
   * on the hot path. The cache stays bounded because every tag is low-cardinality (issue #5025): the method
   * is normalised here by {@link #methodTag(String)}, so a caller can hand over the raw request method, and a
   * hard {@link #MAX_HTTP_REQUEST_TIMERS} ceiling backs that up: a registry {@code MeterFilter} can deny
   * the meter but cannot stop {@code computeIfAbsent} from retaining the key, so past the ceiling the
   * {@code db} half of the tuple collapses onto {@link #OVERFLOW_DB_TAG} (issue #6805).
   * Package-private for direct unit testing.
   */
  static Timer httpRequestTimer(final String requestMethod, final String path, final String status, final String db) {
    final String method = methodTag(requestMethod);
    final String key = method + '|' + path + '|' + status + '|' + db;
    final Timer cached = HTTP_REQUEST_TIMERS.get(key);
    if (cached != null)
      return cached;

    // The late sample of a request that was tagged with its database right before the database was dropped (issue #15083): it
    // is counted as databaseTag would have tagged it a moment later. The reserved values are never dropped names, so this
    // recurses once.
    if (DroppedDatabaseMetrics.isDropped(db, null))
      return httpRequestTimer(method, path, status, UNKNOWN_DB_TAG);

    // A name past the budget is collapsed before anything is cached or registered: the registry filter would deny its meter. The
    // constants the tag carries for a route without a database, or one naming none that exists, are not names and cost no budget.
    if (!DroppedDatabaseMetrics.isReservedDbTag(db) && !DATABASE_BUDGET.admit(db))
      return httpRequestTimer(method, path, status, OVERFLOW_DB_TAG);

    // Recurses at most once: the overflow tuple space is finite, so the collapsed key is always cacheable.
    if (HTTP_REQUEST_TIMERS.size() >= MAX_HTTP_REQUEST_TIMERS && !OVERFLOW_DB_TAG.equals(db))
      return httpRequestTimer(method, path, status, OVERFLOW_DB_TAG);

    return HTTP_REQUEST_TIMERS.computeIfAbsent(key,
        k -> Timer.builder("arcadedb.http.requests")
            .description("HTTP request duration")
            .tag("method", method)
            .tag("path", path)
            .tag("status", status)
            .tag("db", db)
            .publishPercentileHistogram()
            .register(Metrics.globalRegistry));
  }

  /**
   * Forgets the database names admitted to the "db" tag. For tests only: a running server releases the name of a dropped database,
   * and all of them when it dismantles its metrics.
   */
  static void resetDatabaseBudget() {
    DATABASE_BUDGET.reset();
  }

  /**
   * Returns a bounded, low-cardinality path tag for the request: the route template
   * (e.g. {@code /command/{database}}) resolved by the Undertow routing handler, never the raw URI
   * carrying the concrete database name. All {@code /api/v1/*} routes (including fixed ones such as
   * {@code /ready} and {@code /server}) are registered through a {@code RoutingHandler}, which always
   * attaches a {@link PathTemplateMatch}. A route a plugin declares through {@code PluginRoutes} is reached
   * through the outer path handler instead, so its {@code MethodRestrictedHandler} attaches the path the route
   * was declared at, never the requested one (issue #15089). Only prefix/fallback traffic (the Studio {@code /}
   * static handler and unmatched 404 probes) reaches the fallback branch. That path is client-controlled, so it
   * is collapsed to the constant {@link #UNMATCHED_PATH_TAG} to keep the meter cardinality bounded and
   * avoid a heap-growth DoS driven by arbitrary URIs (issue #5025). Package-private for direct unit testing.
   */
  static String pathTemplate(final HttpServerExchange exchange) {
    final PathTemplateMatch match = exchange.getAttachment(PathTemplateMatch.ATTACHMENT_KEY);
    if (match != null)
      return match.getMatchedTemplate();
    return UNMATCHED_PATH_TAG;
  }

  /**
   * Answers a request whose identical twin (same {@code X-Request-Id}, method, path, database and body) is still
   * executing on this server: {@code 409 Conflict} with {@code Retry-After}. Nothing was executed for this request,
   * so the client may retry it as it is, with the same id, and gets the first execution's answer once it settles.
   */
  /**
   * Claims {@code key} in the idempotency cache for the request being served. Returns null when the request has been
   * answered here - replayed from the cache, or refused because an identical request is still executing - and the
   * reservation otherwise, which the caller owns only when {@link IdempotencyCache.Reservation#isReserved()}: a
   * reservation that is not owned means the request executes without caching its answer (the cached answer belongs to
   * another principal, or the identical request settled without a replayable one).
   */
  private IdempotencyCache.Reservation claimIdempotencyKey(final HttpServerExchange exchange, final String key,
      final String currentPrincipal, final boolean isReplay) {
    final IdempotencyCache.Reservation reservation = httpServer.getIdempotencyCache().reserve(key);
    if (reservation.isHit()) {
      if (replayCachedResponse(exchange, reservation.entry(), currentPrincipal))
        return null;
      // Principal mismatch: fall through and execute as this caller, without owning the reservation. A replay never executes (issue #8526).
      if (isReplay) {
        sendReplayUnavailable(exchange);
        return null;
      }
    } else if (reservation.isInFlight()) {
      // A concurrent identical retry is already executing. Wait briefly for its result rather than running
      // the write a second time.
      if (!reservation.entry().await(IN_FLIGHT_WAIT_MS)) {
        // Still running (or this thread was interrupted while waiting). Executing now would run the same
        // write twice, side by side - for a long 'restore database' behind a follower's 504, the case a
        // retry is most likely in, that is a second restore over the first (issue #8324). Say so instead:
        // once the first execution settles, the same retry is replayed from the cache (or, if it failed,
        // executes afresh).
        sendStillInFlight(exchange);
        return null;
      }
      if (replayCachedResponse(exchange, httpServer.getIdempotencyCache().get(key), currentPrincipal))
        return null;
      // Settled without a replayable answer (it failed, or its response was not cacheable), or cached for a
      // different principal: execute as this caller, without owning the reservation. A replay never executes (issue #8526).
      if (isReplay) {
        sendReplayUnavailable(exchange);
        return null;
      }
    }
    return reservation;
  }

  /** Answers a replay the cache cannot answer: the earlier attempt may have been applied, so the request is not run again. */
  private void sendReplayUnavailable(final HttpServerExchange exchange) {
    new ExecutionResponse(412, error2json("The answer to the request is no longer available",
        "The earlier attempt may have been applied and its answer was not kept: the request is not run again", null, null, null))
        .send(exchange, streamingWriteTimeout());
  }

  /**
   * Settles a reservation this request owns with its response: cached when it is replayable, released otherwise. A
   * no-op for a null reservation.
   */
  private void settleReservation(final HttpServerExchange exchange, final String key,
      final IdempotencyCache.Reservation reservation, final ExecutionResponse response, final ServerSecurityUser user) {
    if (reservation == null)
      return;
    // Do not cache a response that established a client session (e.g. /begin): replaying it would
    // return the body without the arcadedb-session-id header, orphaning the real session. A null response
    // means the handler wrote its own answer, which there is nothing to replay from; a handler that streamed its
    // answer and still has one to replay returns it marked as already sent (issue #8331).
    if (response == null || exchange.getResponseHeaders().contains(SESSION_ID_HEADER))
      httpServer.getIdempotencyCache().abort(key, reservation);
    else
      httpServer.getIdempotencyCache().complete(key, reservation, response.getCode(), response.getResponse(),
          response.getBinary(), response.getEventStreamReplay(), user != null ? user.getName() : null);
  }

  /** Whether the client asked for the response as a Server-Sent Events stream. */
  protected static boolean isEventStreamRequested(final HttpServerExchange exchange) {
    final String accept = exchange.getRequestHeaders().getFirst(Headers.ACCEPT);
    return accept != null && accept.contains(EVENT_STREAM_CONTENT_TYPE);
  }

  /**
   * The write-side budget of every streamed response, in milliseconds: how long one blocking write may make no
   * progress before the connection is closed (issues #7381 and #7806). Re-read for every new stream, so SET SERVER
   * SETTING applies to the next streamed response without a restart; a response already in flight keeps the budget
   * it started with.
   */
  protected int streamingWriteTimeout() {
    return WriteBoundedOutputStream.budgetMs(httpServer);
  }

  /**
   * The silence, in milliseconds, after which a streamed query answer writes a keep-alive newline; not positive means
   * never (issue #8565). Read when a stream is created, like {@link #streamingWriteTimeout()}.
   */
  protected int streamingKeepAliveInterval() {
    return httpServer.getServer().getConfiguration().getValueAsInteger(GlobalConfiguration.SERVER_HTTP_STREAMING_KEEPALIVE_INTERVAL);
  }

  /**
   * The output stream a streamed response - NDJSON or Server-Sent Events - is written to, every write of which is
   * bounded by {@link #streamingWriteTimeout()} (issue #7806). Switches the exchange to blocking mode if it is not
   * already. A client that stops reading gets its connection closed instead of holding this worker thread for as
   * long as it keeps the socket open.
   *
   * @param what names the response in the warning logged when the bound fires
   */
  protected OutputStream streamedResponseOutput(final HttpServerExchange exchange, final Supplier<String> what) {
    return WriteBoundedOutputStream.of(exchange, streamingWriteTimeout(), what);
  }

  /** The response headers of a Server-Sent Events stream. */
  protected static void setEventStreamHeaders(final HttpServerExchange exchange) {
    exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, EVENT_STREAM_CONTENT_TYPE);
    exchange.getResponseHeaders().put(Headers.CACHE_CONTROL, "no-cache");
    exchange.getResponseHeaders().put(X_ACCEL_BUFFERING_HEADER, "no");
  }

  private void sendStillInFlight(final HttpServerExchange exchange) {
    // Through the shared classification rather than written by hand, so the body names the exception and carries
    // the back-off in exceptionArgs: that is what lets a follower that forwarded this request rebuild the refusal
    // and answer its own client 409 + Retry-After too (issue #8343).
    sendMappedErrorResponse(exchange, new RequestStillInFlightException(
        "The request was not executed again. Retry it later with the same " + IdempotencyCache.HEADER_REQUEST_ID
            + " to receive the result of the execution in progress", IN_FLIGHT_RETRY_AFTER_SECONDS));
  }

  /**
   * Replays a cached idempotent response onto {@code exchange}, honoring the stored principal so a
   * different user cannot replay another caller's response merely by guessing the request id. Returns
   * false (nothing written) when there is no usable entry or the principal does not match, so the caller
   * can fall back to executing the request.
   */
  private boolean replayCachedResponse(final HttpServerExchange exchange, final IdempotencyCache.CachedEntry cached,
      final String currentPrincipal) {
    if (cached == null)
      return false;
    if (cached.principal != null && !cached.principal.equals(currentPrincipal))
      return false;
    exchange.setStatusCode(cached.statusCode);
    // A request that asked for its progress as a stream, and was already executed: the stream is over, so the replay
    // is a stream of its terminal event, in the encoding the retry asked for (issue #8331)
    if (cached.eventStream != null && isEventStreamRequested(exchange)) {
      setEventStreamHeaders(exchange);
      WriteBoundedOutputStream.send(exchange, cached.eventStream, streamingWriteTimeout());
      return true;
    }
    // Replay a binary body faithfully; falling back to the string body would send an empty response for a
    // cached binary export/backup and silently lose data.
    if (cached.binary != null)
      WriteBoundedOutputStream.send(exchange, cached.binary, streamingWriteTimeout());
    else
      WriteBoundedOutputStream.send(exchange, cached.body != null ? cached.body : "", streamingWriteTimeout());
    return true;
  }

  /**
   * The bytes of THIS request's body, for handlers whose payload is not text (issue #7704). {@code null} here
   * means "this route has no binary body", and is what every text route answers.
   * <p>
   * The key below binds to the body precisely so a client reusing one {@code X-Request-Id} across two distinct
   * writes cannot be answered with the first write's cached response. It folded in {@code payloadAsString}, which
   * {@link AbstractBinaryHttpHandler#parseRequestPayload} returns as {@code null} BY CONSTRUCTION - the body is
   * bytes, and {@code execute} reads them back off the exchange. So on the two Prometheus routes
   * ({@code /prom/write} and {@code /prom/read}) the key was the request id, method, path and database and
   * nothing else, and two remote-write requests carrying DIFFERENT samples under one correlation id hashed the
   * same: the second was replayed the first's {@code 204} and its samples were never appended. Exactly the defect
   * the body was added to prevent, absent on the routes whose body is not text.
   */
  protected byte[] idempotencyBodyBytes(final HttpServerExchange exchange) {
    return null;
  }

  /**
   * Whether this route's body is exactly one command, so a follower that forwards that command to the leader from the
   * engine forwards the client's whole request, and may relay the key of that request with it (issue #8347). False by
   * default: on any other route the key names more than the one statement a forward carries, and settling it on the
   * leader with that statement's answer would replay the wrong response to a retry sent straight there.
   */
  protected boolean commandForwardIsWholeRequest() {
    return false;
  }

  /**
   * Whether this route's request body reaches {@link #buildIdempotencyKey}, as text through
   * {@link #parseRequestPayload} or as bytes through {@link #idempotencyBodyBytes}. A route that answers
   * {@code false} is never reserved in, and never replayed from, the idempotency cache.
   * <p>
   * The key exists to bind a cached response to the request that produced it, and the body is the field that
   * does the binding: without it the key degenerates to {@code (X-Request-Id, method, path, database)}, which
   * two different payloads of the same bulk load share. Reusing one correlation id across two loads - common
   * proxy and tracing practice, and exactly the collision the body was put in the key to prevent - then
   * replayed the FIRST load's response to the second and never executed it: the records were silently missing
   * and the client was told they had been created. That is the mirror image of the defect the cache exists to
   * fix, running a write zero times instead of twice, and it is worse because it reports success (issue #7381).
   * <p>
   * Answering {@code false} is the only honest option for a route that streams its body: the reservation is
   * taken before {@code execute} runs, and a body that is never buffered cannot be digested before then. Such a
   * route is simply not idempotent over HTTP, and says so here rather than pretending with a key that cannot
   * tell two requests apart.
   * <p>
   * Also {@code false} for the peer capability route, whose answer must be computed for every request.
   * <p>
   * Also {@code false} for {@link PostSecurityImportHandler}, whose options are in the query, which the key does not hold.
   * <p>
   * {@link PostBatchHandler} answers {@code false} because of its body, and it alone in this module, verified with
   * {@code grep -rn 'bodyReachesIdempotencyKey' server/src/main}: it is the only handler that overrides
   * {@link #parseRequestPayload} to return {@code null} without overriding {@link #idempotencyBodyBytes}
   * ({@code AbstractBinaryHttpHandler} does both, {@code PostTimeSeriesWriteHandler} returns the text).
   * <p>
   * Invariant (issue #8526): the remote driver resends a {@code command} whose response was lost and relies on this cache to answer the
   * repeat instead of running it twice, so the route that serves {@code command} must keep answering true here.
   */
  protected boolean bodyReachesIdempotencyKey() {
    return true;
  }

  /**
   * Builds the idempotency cache key for a POST request. The key is a SHA-256 over the client
   * {@code X-Request-Id} joined with the HTTP method, path, database and request body, so two unrelated
   * requests that reuse the same correlation id (a common proxy / client practice) never collide and
   * replay each other's response. Package-private for direct unit testing.
   * <p>
   * A route carries its body EITHER as text or as bytes, never as both, and both arms feed the same digest
   * (issue #7704). Digesting a multi-megabyte remote-write body is the deliberate choice over letting those
   * routes opt out of the replay cache the way a streaming route does (#7311): the digest is only computed when
   * the caller actually sent an {@code X-Request-Id}, which is the caller asking for replay protection, and
   * SHA-256 over a body the server is about to decompress and parse anyway is not the expensive part of that
   * request. Opting out would answer a client that asked to be protected by silently not protecting it.
   */
  static String buildIdempotencyKey(final String requestId, final String method, final String path,
      final String database, final String body) {
    return buildIdempotencyKey(requestId, method, path, database, body, null);
  }

  /** The same, for a route whose body is bytes. Package-private for direct unit testing. */
  static String buildIdempotencyKey(final String requestId, final String method, final String path,
      final String database, final String body, final byte[] binaryBody) {
    return buildIdempotencyKey(requestId, method, path, database, body, binaryBody, 0);
  }

  /**
   * The same, for a follower's SQL write forward after the first within one client request (issue #8323): a positive
   * {@code forwardOrdinal}, taken only from a request carrying a valid cluster token, is digested after both bodies as
   * a tagged section ending in a non-zero sentinel byte. Every untagged key's input ends in the zero separator that
   * follows the byte body, so the two forms can never be the same input, whatever the ordinal and whatever a client
   * puts in a body (the bodies carry no length prefix, so a client could otherwise spell the tagged section inside its
   * own body). {@code 0} digests nothing, leaving every other key exactly as it was. Package-private for direct unit
   * testing.
   */
  static String buildIdempotencyKey(final String requestId, final String method, final String path,
      final String database, final String body, final byte[] binaryBody, final int forwardOrdinal) {
    final MessageDigest md = SHA_256_DIGEST.get();
    md.reset();
    final Charset cs = DatabaseFactory.getDefaultCharset();
    updateDigest(md, requestId, cs);
    updateDigest(md, method, cs);
    updateDigest(md, path, cs);
    updateDigest(md, database, cs);
    if (body != null)
      md.update(body.getBytes(cs));
    // The NUL separator between the two body forms, so a text body and a byte body carrying the same bytes cannot
    // produce the same digest. An EMPTY byte body hashes as no byte body, exactly as an empty string hashes as no
    // text one: nothing downstream distinguishes them either.
    md.update((byte) 0);
    if (binaryBody != null)
      md.update(binaryBody);
    if (forwardOrdinal > 0) {
      md.update((byte) 0);
      md.update(FORWARD_ORDINAL_KEY_TAG);
      md.update((byte) (forwardOrdinal >>> 24));
      md.update((byte) (forwardOrdinal >>> 16));
      md.update((byte) (forwardOrdinal >>> 8));
      md.update((byte) forwardOrdinal);
      md.update(FORWARD_ORDINAL_KEY_END);
    }
    final byte[] digest = md.digest();
    final StringBuilder sb = new StringBuilder(digest.length * 2);
    for (final byte b : digest) {
      sb.append(Character.forDigit((b >> 4) & 0xF, 16));
      sb.append(Character.forDigit(b & 0xF, 16));
    }
    return sb.toString();
  }

  private static void updateDigest(final MessageDigest md, final String value, final Charset cs) {
    if (value != null)
      md.update(value.getBytes(cs));
    // NUL separator delimits fields so ("a","b") and ("ab","") cannot produce the same digest.
    md.update((byte) 0);
  }

  /**
   * Sanitizes a client-supplied {@code X-Request-Id} before it is echoed in the response and stored in
   * the log correlation context: drops control characters (which could corrupt a log line) and caps the
   * length, returning {@code null} when nothing usable remains so the caller generates a fresh id.
   * Allocates only when the input actually needs cleaning, keeping the request hot path cheap.
   * Package-private for direct unit testing.
   */
  static String sanitizeRequestId(final String raw) {
    if (raw == null || raw.isEmpty())
      return null;
    final int len = Math.min(raw.length(), MAX_REQUEST_ID_LENGTH);
    StringBuilder cleaned = null;
    for (int i = 0; i < len; i++) {
      final char c = raw.charAt(i);
      if (c < 0x20 || c == 0x7F) {
        if (cleaned == null)
          cleaned = new StringBuilder(len).append(raw, 0, i);
      } else if (cleaned != null)
        cleaned.append(c);
    }
    final String result = cleaned != null ? cleaned.toString()
        : raw.length() > MAX_REQUEST_ID_LENGTH ? raw.substring(0, MAX_REQUEST_ID_LENGTH) : raw;
    return result.isEmpty() ? null : result;
  }

  /**
   * Mints a cheap, non-cryptographic correlation id for a request that carries no {@code X-Request-Id}.
   * This value is used only for response echo and log correlation - it is never the idempotency key, which
   * always comes from the raw client header - so a fast {@link ThreadLocalRandom} high-entropy prefix plus a
   * process-wide monotonic counter is sufficient and avoids the shared-{@code SecureRandom} synchronization
   * of {@code UUID.randomUUID()} on the request hot path. The result is short and printable, so
   * {@link #sanitizeRequestId(String)} returns it unchanged.
   * Package-private for direct unit testing.
   */
  static String generateCorrelationId() {
    return Long.toHexString(ThreadLocalRandom.current().nextLong()) + "-"
        + Long.toHexString(CORRELATION_ID_COUNTER.incrementAndGet());
  }

  /**
   * Returns the database name resolved from the route's {@code {database}} path parameter, or
   * {@code none} for routes that are not database-scoped (e.g. {@code /ready}, {@code /server}).
   */
  private String databaseTag(final HttpServerExchange exchange) {
    return databaseTag(exchange, httpServer.getServer());
  }

  /**
   * Returns the route's {@code {database}} path parameter verbatim, or {@code null} when the route is not
   * database-scoped. Unlike {@link #databaseTag} this value is unbounded and client-chosen, so it belongs
   * only where the concrete name is the point - request identity - never in a meter tag or a log field.
   */
  private static String rawDatabaseParameter(final HttpServerExchange exchange) {
    final PathTemplateMatch match = exchange.getAttachment(PathTemplateMatch.ATTACHMENT_KEY);
    return match != null ? match.getParameters().get("database") : null;
  }

  /**
   * Bounded {@code db} tag for the RED timer: the raw {@code {database}} path parameter is echoed only when
   * it names a database this server actually has, and collapses to the constant {@link #UNKNOWN_DB_TAG}
   * otherwise. The parameter matches any path segment and the timer is recorded in a {@code finally} that
   * also runs for the early 401, so without the existence test any unauthenticated caller could register one
   * permanent percentile-histogram Timer per invented name - the {@code path}-tag leak of #5025, on the other
   * half of the tuple (issue #6805). Package-private for direct unit testing.
   */
  static String databaseTag(final HttpServerExchange exchange, final ArcadeDBServer server) {
    // Extracted through the same helper the idempotency key uses, so there is exactly one place that
    // answers "what is this request's database" and the bounded and unbounded forms cannot drift apart.
    final String db = rawDatabaseParameter(exchange);
    if (db == null)
      return "none";
    // Open or not (issue #11068): still bounded by the databases on disk, and a request that reopens one closed for idleness
    // is tagged with its name like every other request of it
    return server != null && server.isDatabaseAvailable(db) ? db : UNKNOWN_DB_TAG;
  }

  /**
   * The body of a 401 answered to a request whose cluster token does not match this node's (issue #10601). It starts
   * with the string issue #9554 was filed about, so existing log searches still match.
   */
  static final String INVALID_CLUSTER_TOKEN_MESSAGE =
      "Invalid cluster token: the caller's cluster token does not match this node's, or is not in force. See this node's "
          + "log for where its token comes from";

  /**
   * Whether {@code providedToken} is the shared secret this cluster's members authenticate to each other
   * with. This is a proof of <em>hop</em>, not of identity: it says a cluster peer sent the request, and
   * nothing about who the request is for. What the caller does with that answer - resolve a forwarded
   * identity, honor the one-hop marker, or both - is the caller's decision (issue #7516).
   * <p>
   * Resolved through {@link HAServerPlugin#effectiveClusterToken}, the same helper the sending side uses, so
   * the two ends of a forwarded hop cannot disagree about which token is current.
   */
  private boolean isValidClusterToken(final String providedToken) {
    final String clusterToken = HAServerPlugin.effectiveClusterToken(httpServer.getServer());
    return clusterToken != null && !clusterToken.isBlank() && constantTimeEquals(clusterToken, providedToken)
        && (answersClusterTokenNotInForce() || HAServerPlugin.isClusterTokenInForce(httpServer.getServer()));
  }

  /**
   * Whether this handler answers a peer whose cluster token matches this node's and is not in force (see
   * {@link HAServerPlugin#isClusterTokenInForce()}). False for every handler but the one the nodes negotiate with.
   */
  protected boolean answersClusterTokenNotInForce() {
    return false;
  }

  /**
   * Resolves the principal a peer named in {@code X-ArcadeDB-Forwarded-User} or its encoded form, answering 401 and returning
   * null when this node does not know that user. Only ever called after {@link #isValidClusterToken} has
   * accepted the request's cluster token.
   */
  private ServerSecurityUser resolveForwardedUser(final HttpServerExchange exchange, final String userName) {
    final ServerSecurityUser forwardedUser = httpServer.getServer().getSecurity().getUser(userName);
    if (forwardedUser == null) {
      exchange.setStatusCode(401);
      sendErrorResponse(exchange, 401, UNKNOWN_FORWARDED_USER, null, null);
      return null;
    }
    return forwardedUser;
  }

  private static boolean constantTimeEquals(final String a, final String b) {
    if (a == null || b == null)
      return false;
    final byte[] aBytes = a.getBytes(DatabaseFactory.getDefaultCharset());
    final byte[] bBytes = b.getBytes(DatabaseFactory.getDefaultCharset());
    return MessageDigest.isEqual(aBytes, bBytes);
  }

  /**
   * Whether this handler accepts the request from the web page that sent it: the server's {@link RequestOriginPolicy}. A handler
   * whose GET only returns a page answers it from anywhere with {@link #isPageRequest}, so a link on another site opens it.
   */
  protected boolean isOriginAccepted(final HttpServerExchange exchange) {
    return httpServer.getRequestOriginPolicy().isAccepted(exchange);
  }

  /** Whether the request only asks for a page or one of its assets, on a handler that serves nothing else. */
  protected static boolean isPageRequest(final HttpServerExchange exchange) {
    return Methods.GET.equals(exchange.getRequestMethod()) || Methods.HEAD.equals(exchange.getRequestMethod());
  }

  /**
   * Returns true if the handler require authentication to be executed, any valid user. False means the handler can be executed without authentication.
   */
  public boolean isRequireAuthentication() {
    return true;
  }

  protected ServerSecurityUser authenticate(final String userName, final String userPassword) {
    return httpServer.getServer().getSecurity().authenticate(userName, userPassword, null);
  }

  /**
   * Authorization choke point for database-scoped routes that do NOT extend {@link DatabaseAbstractHandler}
   * (time-series, batch, Prometheus and Grafana handlers). Without this check those handlers resolved and
   * operated on any database named in the path, letting a user authorized for one database read and write
   * another (cross-database IDOR, GHSA-x8mg-6r4p-87pf). Mirrors the gate in
   * {@link DatabaseAbstractHandler#execute}. Throws {@link SecurityException} (mapped to HTTP 403) when the
   * authenticated user cannot access the database; fails closed on a missing database name.
   * <p>
   * The coarse {@code canAccessToDatabase} gate above is database-level only. It is NOT enough for a
   * deployment that segments data with per-type/per-group ACLs: the engine's fine-grained per-type layer
   * ({@code LocalDatabase.checkPermissionsOnFile}, {@code LocalBucket} CREATE_RECORD/READ_RECORD) is
   * deliberately a no-op unless the authenticated principal is bound onto this thread's
   * {@link DatabaseContext}. Because these handlers do not extend {@link DatabaseAbstractHandler} (which
   * binds the principal in its own {@code execute}), the engine saw a null current user and silently skipped
   * every per-type check, so a user with DB access but only per-type READ on some types could read/write
   * types it was not entitled to (GHSA-c23x-pqcj-7hfm). Binding here - mirroring {@code DatabaseAbstractHandler}
   * - makes the per-type layer enforce. The binding is dropped in {@link #handleRequest}'s finally so it
   * cannot leak onto the pooled worker thread and be inherited by a later request.
   * <p>
   * Only a database that is already open is bound here. A handler that then resolves the database itself, opening it
   * from disk on the first request ({@link com.arcadedb.server.ArcadeDBServer#getDatabaseForRequest}), MUST bind the
   * principal again on the database it resolved with {@link #bindPrincipal}: the database was not open when this ran,
   * so nothing was bound and the request would run with every per-type check skipped.
   */
  protected void checkAuthorizationOnDatabase(final ServerSecurityUser user, final String databaseName) {
    if (databaseName == null || databaseName.isEmpty())
      throw new IllegalArgumentException("Database parameter is null");
    if (user != null && !user.canAccessToDatabase(databaseName))
      throw new SecurityException("User '" + user.getName() + "' is not allowed to access database '" + databaseName + "'");

    // Bind the authenticated principal so the engine's per-type ACL layer enforces on this handler.
    // A null user (unauthenticated handler) leaves the engine in its no-user no-op mode, matching prior behavior.
    if (user != null && httpServer.getServer().existsDatabase(databaseName))
      bindPrincipal(user, httpServer.getServer().getDatabase(databaseName, false, false));
  }

  /**
   * Rolls back whatever is still open on {@code current} (this thread's context for {@code database} when null) and removes the
   * context from the thread.
   */
  protected static void cleanTL(final DatabaseInternal database, DatabaseContext.DatabaseContextTL current) {
    if (current == null)
      current = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());

    if (current != null) {
      TransactionContext tx;
      while ((tx = current.popIfNotLastTransaction()) != null) {
        if (tx.isActive())
          tx.rollback();
        else
          break;
      }

      DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
    }
  }

  /**
   * Binds the authenticated principal onto this thread's {@link DatabaseContext} for {@code database}, so the engine's
   * per-type ACL layer enforces, and marks it for {@link #handleRequest}'s finally to clear. A transaction found open on the thread
   * is rolled back first. A no-op for a null user.
   */
  protected void bindPrincipal(final ServerSecurityUser user, final DatabaseInternal database) {
    if (user == null)
      return;
    DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context != null && context.hasActiveTransaction()) {
      // A transaction still open on a pooled worker thread belongs to no request in flight: this request must neither run in it nor
      // commit it, so it is rolled back and the thread starts from a clean context
      LogManager.instance().log(this, Level.WARNING, "Found a pending transaction from a previous operation. Rolling it back...");
      cleanTL(database, context);
      context = null;
    }
    if (context == null)
      context = DatabaseContext.INSTANCE.init(database);
    context.setCurrentUser(user.getDatabaseUser(database));
    BOUND_PRINCIPAL_DB.set(database);
  }

  /**
   * Companion of {@link #checkAuthorizationOnDatabase} for the server-scoped routes that enumerate the whole
   * database registry instead of naming one database in the path (database listing, server status, cluster
   * status). Those routes stay open to any authenticated user because what they primarily report is
   * server-level - but every per-database entry they emit has to be reduced to what the caller may access,
   * otherwise a tenant scoped to one database learns the names of all the others, and with them whatever the
   * route hangs off a name: transaction ids, bootstrap fingerprints, schema, index metrics.
   * <p>
   * Authorization is delegated to {@link ServerSecurityUser#canAccessToDatabase}, so the wildcard grant is
   * honoured in exactly one place. A {@code null} user means the route runs without authentication and
   * everything is returned, matching the permissive behaviour of {@link #checkAuthorizationOnDatabase}.
   *
   * @return a new set holding the accessible subset, in the iteration order of {@code databaseNames}
   */
  protected Set<String> filterAuthorizedDatabases(final ServerSecurityUser user, final Collection<String> databaseNames) {
    // The rule lives in ServerControlPlane so gRPC's ListDatabases narrows its answer the same way
    // (issue #7304); this stays as the handlers' entry point into it.
    return ServerControlPlane.filterAuthorizedDatabases(user, databaseNames);
  }


  /**
   * Tells a buffering reverse proxy to pass the streamed bytes through instead of accumulating them, which would
   * silently undo the encoding. Same header the SSE endpoints already set.
   */
  protected static final HttpString X_ACCEL_BUFFERING = new HttpString("X-Accel-Buffering");

  /** Precompiled rather than {@code String.split}, which recompiles the pattern on every request. */
  private static final Pattern ACCEPT_ENTRY     = Pattern.compile(",");
  private static final Pattern ACCEPT_PARAMETER = Pattern.compile(";");

  /**
   * Request header carrying the opaque label a client gives a statement, or a transaction session at {@code /begin}, so
   * that it can find the statement in {@code list queries} and terminate it (issue #9680). A header rather than a body
   * field: it reaches every route alike, including the GET query route and the batch route that carry no JSON body, it is
   * read before the payload is parsed, and the leader forward carries it with the other request headers.
   */
  public static final String QUERY_TAG_HEADER = "X-ArcadeDB-Query-Tag";

  /** Longest label accepted: it is for telling statements apart, and it ends up in listings and logs. */
  static final int MAX_QUERY_TAG_LENGTH = 256;

  /** The label the request carries in {@link #QUERY_TAG_HEADER}, or {@code null}. Refuses one that cannot be a label. */
  protected static String queryTag(final HttpServerExchange exchange) {
    final HeaderValues values = exchange.getRequestHeaders().get(QUERY_TAG_HEADER);
    return values == null || values.isEmpty() ? null : validateQueryTag(values.getFirst());
  }

  /**
   * {@code raw} stripped, or {@code null} when blank. Longer than {@link #MAX_QUERY_TAG_LENGTH} or carrying a control
   * character is refused with a 400, since the label is echoed into listings and log lines.
   */
  static String validateQueryTag(final String raw) {
    if (raw == null)
      return null;
    final String tag = raw.strip();
    if (tag.isEmpty())
      return null;
    if (tag.length() > MAX_QUERY_TAG_LENGTH)
      throw new IllegalArgumentException("Header " + QUERY_TAG_HEADER + " is longer than " + MAX_QUERY_TAG_LENGTH + " characters");
    for (int i = 0; i < tag.length(); i++)
      if (Character.isISOControl(tag.charAt(i)))
        throw new IllegalArgumentException("Header " + QUERY_TAG_HEADER + " contains a control character");
    return tag;
  }

  /**
   * Whether a peer's {@link LeaderForwardContext#FORWARDED_QUERY_HEADER} value can be an id of a running statement: bounded,
   * one token, nothing a listing would print as something else (issue #9689).
   */
  static boolean isForwardedQueryId(final String value) {
    if (value == null)
      return false;
    final String id = value.strip();
    if (id.isEmpty() || id.length() > MAX_QUERY_TAG_LENGTH)
      return false;
    for (int i = 0; i < id.length(); i++) {
      final char c = id.charAt(i);
      if (Character.isISOControl(c) || Character.isWhitespace(c))
        return false;
    }
    return true;
  }

  /**
   * Opens the registry entry of the statement this request runs, on the calling thread (issue #9680). The caller closes
   * it in a {@code finally} block once the request's work is over, its rollback and cleanup included: its absence from
   * {@code list queries} is what tells a client that the server stopped working on it.
   *
   * @param sessionTag the label of the transaction session the request runs in, used when the request carries none
   */
  protected RunningQuery registerRunningQuery(final HttpServerExchange exchange, final ServerSecurityUser user,
      final String databaseName, final String sessionId, final String sessionTag) {
    final String requestTag = queryTag(exchange);
    final RunningQuery runningQuery = httpServer.getServer().getRunningQueries()
        .register(databaseName, user != null ? user.getName() : null, "http", sessionId, requestTag != null ? requestTag : sessionTag,
            RunningQuery.Client.of(null, exchange.getSourceAddress()));
    // What the request is until the handler says which statement it runs: a commit, a batch load or a search has none
    runningQuery.setStatement(null, exchange.getRequestMethod() + " " + exchange.getRequestPath());
    final String forwardedFrom = exchange.getAttachment(FORWARDED_QUERY_ID);
    if (forwardedFrom != null)
      runningQuery.setForwardedFrom(forwardedFrom);
    return runningQuery;
  }

  /** Records which statement the request runs on its registry entry, once the handler has parsed it (issue #9680). */
  protected static void describeRunningQuery(final String language, final String text) {
    final RunningQuery runningQuery = RunningQuery.current();
    if (runningQuery != null)
      runningQuery.setStatement(language, text);
  }

  /**
   * True when the caller selected the streaming encoding by sending {@code Accept: application/x-ndjson}.
   * <p>
   * Negotiated rather than routed on purpose (issue #7306): the buffered {@code application/json} body is what
   * every existing client - the Studio webapp included - parses, so streaming had to be reachable without
   * changing what a request that does not ask for it receives. A caller that sends no {@code Accept}, or one
   * that names any other type, gets exactly the response it got before.
   * <p>
   * Lives here rather than on {@code AbstractQueryHandler}, where #7306 first wrote it, because
   * {@link PostBatchHandler} negotiates the same encoding for its streaming insert response (issue #7311) and
   * does not extend that hierarchy. One parser, so the two surfaces cannot drift on what {@code q=0} means.
   */
  protected static boolean isNdJsonRequested(final HttpServerExchange exchange) {
    final HeaderValues accept = exchange.getRequestHeaders().get(Headers.ACCEPT);
    if (accept == null)
      return false;
    for (final String header : accept) {
      if (header == null)
        continue;
      // One Accept header can list several types, each with its own parameters. Splitting them matters for
      // 'q': 'application/json, application/x-ndjson;q=0' is the standard spelling of "anything but that one",
      // and a bare contains() over the whole header would read it as a request for the stream.
      for (final String entry : ACCEPT_ENTRY.split(header)) {
        final String[] parts = ACCEPT_PARAMETER.split(entry.trim());
        if (parts[0].trim().equalsIgnoreCase(NdJsonResultStream.CONTENT_TYPE))
          return !isRejectedByQValue(parts);
      }
    }
    return false;
  }

  /**
   * True when an {@code Accept} entry carries {@code q=0}, which RFC 9110 defines as "not acceptable" rather
   * than as a weak preference. An unparseable q is treated as absent, the same as any other malformed
   * parameter: the type was still named.
   */
  private static boolean isRejectedByQValue(final String[] parts) {
    for (int i = 1; i < parts.length; i++) {
      final String parameter = parts[i].trim();
      if (!parameter.regionMatches(true, 0, "q=", 0, 2))
        continue;
      try {
        // Compared with a tolerance rather than against 0 exactly: q is a decimal with at most three digits,
        // so anything this small is the "not acceptable" the sender meant, and an exact float comparison on a
        // parsed decimal is the kind of thing that works until it does not.
        return Double.parseDouble(parameter.substring(2).trim()) < 0.0001d;
      } catch (final NumberFormatException ignored) {
        return false;
      }
    }
    return false;
  }
  /**
   * Resolves the {@link HAReplicatedDatabase} backing {@code database}, either directly or through
   * {@link DatabaseInternal#getWrappedDatabaseInstance()}, or {@code null} on a standalone (non-HA)
   * database. Shared by {@link DatabaseAbstractHandler} and {@link PostBatchHandler} so the
   * wrapper-unwrapping rule for HA read-your-writes support (bookmark header, read-consistency context)
   * lives in one place.
   */
  protected static HAReplicatedDatabase resolveHAReplicatedDatabase(final DatabaseInternal database) {
    if (database == null)
      return null;
    if (database instanceof HAReplicatedDatabase haDb)
      return haDb;
    return database.getWrappedDatabaseInstance() instanceof HAReplicatedDatabase haDb ? haDb : null;
  }

  /**
   * Emits the {@code X-ArcadeDB-Commit-Index} response header, the read-your-writes bookmark a
   * {@code READ_YOUR_WRITES} client captures and carries into its next read. A no-op when {@code haDb} is
   * {@code null} (standalone database) or has not applied anything yet. Shared by
   * {@link DatabaseAbstractHandler} (issue #5845), {@link PostBatchHandler} (issue #5862),
   * {@link PostTimeSeriesWriteHandler} and {@link PostPrometheusWriteHandler} (issue #5866) - every write
   * path whose commit happens outside, or beyond, the generic per-request wrapper in {@link #handleRequest}.
   */
  protected static void emitCommitIndexBookmark(final HttpServerExchange exchange, final HAReplicatedDatabase haDb) {
    if (haDb == null)
      return;
    // Not the bare applied index: a write this request forwarded to the leader may not be applied here yet (issue #11740)
    final long bookmark = haDb.getCommitIndexBookmark();
    if (bookmark >= 0)
      exchange.getResponseHeaders().put(COMMIT_INDEX_HEADER, String.valueOf(bookmark));
  }

  /**
   * Guarantees the {@code X-ArcadeDB-Commit-Index} bookmark reaches the client even when the handler writes the
   * response itself, which the eager {@link #emitCommitIndexBookmark} call in
   * {@link DatabaseAbstractHandler#execute} cannot do (issue #7351).
   * <p>
   * That call runs <b>after</b> the handler body returns. For a buffered response that is before anything has
   * been written, so the header is serialized with the rest. For a <b>streamed</b> response - the NDJSON query
   * encoding of issue #7306 - the body has been written and the output stream closed by the time the handler
   * returns, so the response headers went out long before: the {@code put} lands on a header map nothing will
   * read again, and the header is dropped with no error and no log line.
   * <p>
   * Rather than repeating the emission inside every streaming path - which is a fix that has to be remembered
   * again the next time one is added - this registers it on the exchange, where Undertow runs it at the one
   * moment that is correct on both encodings: immediately before the response is committed, i.e. before the
   * first byte of a streamed body and before the buffered body is written. A response that already carries the
   * header keeps the value it was given, so the buffered encoding stays byte-identical to what it sent before
   * and the eager call remains the one that decides its value.
   * <p>
   * On a read that value is a lower bound on the state the response reflects, which is exactly what the
   * bookmark means: a client feeding it back as {@code X-ArcadeDB-Read-After} asks a follower to have applied
   * at least that much. Emitting it before the rows can therefore only be conservative, never stale.
   * <p>
   * Not usable on the streamed <b>write</b> path: {@code PostBatchHandler}'s per-chunk encoding only learns its
   * commit index after the load has run, by which time the response has started, so it carries the bookmark in
   * band in its terminal line instead (issue #7311).
   * <p>
   * <b>It fires on a failed response too</b>, which the eager call did not: that one sits on the success path,
   * so a request answered 400 or 500 carried no bookmark. That widening is deliberate and matches what the
   * write endpoints already do - {@code PostBatchHandler} emits the header on its 400 and 408 answers precisely
   * because a batch is not atomic and the chunks committed before the failure still have to be readable
   * (issue #5862). The value means the same thing on either outcome: this server had applied at least that
   * index when it answered, which is a valid barrier for the client's next read whether or not this request
   * succeeded. It is registered after the per-database authorization check in
   * {@link DatabaseAbstractHandler#execute}, so a caller refused access to the database never reaches it.
   */
  protected static void emitCommitIndexBookmarkOnResponseCommit(final HttpServerExchange exchange,
      final HAReplicatedDatabase haDb) {
    if (haDb == null)
      return;
    exchange.addResponseCommitListener(ex -> emitCommitIndexBookmarkIfAbsent(ex, haDb));
  }

  /**
   * Emits the bookmark unless the response already carries one, and never throws. Called by the response-commit listener of
   * {@link #emitCommitIndexBookmarkOnResponseCommit} and by {@link DatabaseAbstractHandler#execute} just before it clears the
   * request's read-consistency context, which also holds the bookmark of any write the request forwarded to the leader (issue
   * #11740): a request that leaves through an exception is answered after that, so the listener alone would answer it with
   * this node's own applied index, below a write the leader had already committed.
   */
  protected static void emitCommitIndexBookmarkIfAbsent(final HttpServerExchange exchange, final HAReplicatedDatabase haDb) {
    if (exchange.getResponseHeaders().contains(COMMIT_INDEX_HEADER))
      return;
    try {
      emitCommitIndexBookmark(exchange, haDb);
    } catch (final RuntimeException e) {
      // Run from inside Undertow's response-commit path, or from a finally block, so outside the exception mapping in
      // handleRequest: letting anything escape would tear down a response that is otherwise complete and correct, or replace
      // the request's own failure. A missing bookmark costs the client one stale follower read; a torn response costs it the
      // answer.
      LogManager.instance().log(AbstractServerHttpHandler.class, Level.FINE,
          "Cannot read the last applied index while answering, the read-your-writes bookmark is not emitted for this request",
          e);
    }
  }

  /**
   * Ensures only the root user can execute server administration commands.
   * API token-authenticated users have synthetic names like "apitoken:&lt;name&gt;" and will
   * always fail this check — this is intentional, as token management requires root credentials.
   */
  protected void checkRootUser(ServerSecurityUser user) {
    if (!ServerSecurityUser.isServerAdministrator(user.getName()))
      throw new ServerSecurityException("Only root user is authorized to execute server commands");
  }

  protected String error2json(final String error, final String detail, final Throwable exception, final String exceptionArgs,
                              final String help) {
    final JSONObject json = new JSONObject();
    json.put("error", error);
    if (detail != null)
      json.put("detail", encodeError(detail));
    if (exception != null)
      json.put("exception", exception.getClass().getName());
    if (exceptionArgs != null)
      json.put("exceptionArgs", exceptionArgs);
    if (help != null)
      json.put("help", help);
    return json.toString();
  }

  /**
   * Returns true if the handler is reading the payload in the request. In this case, the execution is delegated to the worker thread.
   */
  protected boolean mustExecuteOnWorkerThread() {
    return false;
  }

  /**
   * Whether <b>this</b> request must run on a worker thread rather than on the Undertow IO thread. Defaults to
   * the handler-wide {@link #mustExecuteOnWorkerThread()}; a handler whose answer depends on the request
   * overrides this one instead - {@code GetQueryHandler} does, because the NDJSON encoding it negotiates per
   * request writes blocking output, and blocking an IO thread starves the server.
   */
  protected boolean mustExecuteOnWorkerThread(final HttpServerExchange exchange) {
    return mustExecuteOnWorkerThread();
  }

  /**
   * Whether this handler may park its thread in the query admission gate (issue #9518), which an Undertow IO thread must
   * never do: it serves every other connection multiplexed onto it. A handler that answers true is always dispatched to a
   * worker thread. Deciding per request whether the gate would make it wait cannot be exact - a slot taken between the
   * check and the admission leaves the request waiting anyway - so the answer is per handler.
   */
  protected boolean mayWaitForAdmission() {
    return false;
  }

  /**
   * Whether authenticating THIS request is expensive enough that it must not happen on an Undertow IO thread
   * (issue #7785).
   * <p>
   * Only Basic credentials are. They reach {@code ServerSecurity.passwordMatch} -> {@code encodePassword}, which on
   * a salt-cache miss runs {@code PBKDF2WithHmacSHA256} at {@code arcadedb.server.saltIterations} (65536 by
   * default): a KDF whose whole purpose is to be slow, measured in tens of milliseconds per call. The cache does
   * not make a miss rare - it holds {@code arcadedb.server.securitySaltCacheSize} (64) credentials server-wide, and
   * {@code POST /api/v1/login} exists precisely to turn a password nobody has presented yet into a token, so it
   * misses by definition.
   * <p>
   * Nothing else can be told from the header alone, and nearly everything else stays on the IO thread, where it
   * belongs: an API token is a hash-map lookup plus one SHA-256, a session token this node holds is a hash-map
   * lookup, and a request with no {@code Authorization} header at all - the readiness and liveness probes among
   * them - does no authentication work whatsoever. Dispatching those too would trade a cheap inline check for a
   * thread hand-off on the server's most frequent requests. The one Bearer credential that is not cheap - a session
   * token another node of the cluster has to confirm - depends on what this node holds, not on the header, and is
   * decided by {@link #sessionTokenNeedsWorkerThread(HttpServerExchange)}.
   *
   * @return {@code true} when the request carries a Basic {@code Authorization} header
   */
  static boolean authenticationNeedsWorkerThread(final HttpServerExchange exchange) {
    final String authorization = exchange.getRequestHeaders().getFirst(Headers.AUTHORIZATION);
    // Matched the same way the authentication below does, so the dispatch decision and the branch it is taken for cannot
    // drift apart.
    return authorization != null && hasAuthorizationScheme(authorization, AUTHORIZATION_BASIC);
  }

  /**
   * Whether an {@code Authorization} header value uses {@code scheme}: the scheme is a token the value starts with, followed by
   * whitespace or by nothing, and it is matched without regard to case ({@code RFC 9110 11.1}: "the authentication scheme is
   * case-insensitive"). {@code startsWith("Basic")} refused {@code basic <credentials>}, which many clients send, as an
   * unsupported scheme, and took {@code BasicX} for Basic.
   */
  public static boolean hasAuthorizationScheme(final String authorization, final String scheme) {
    final int length = scheme.length();
    return authorization != null && authorization.regionMatches(true, 0, scheme, 0, length)
        && (authorization.length() == length || authorization.charAt(length) == ' ' || authorization.charAt(length) == '\t');
  }

  /**
   * Whether authenticating THIS request's session token would call another node of the cluster, which must not
   * happen on an Undertow IO thread (issue #9864).
   * <p>
   * A login token lives on the node that issued it. A node that has never seen it asks the issuer the token names,
   * and a node that holds a copy asks again whenever the copy's lease is due (issue #7424). Both are one synchronous
   * HTTP call to a peer, bounded only by {@code arcadedb.ha.proxyConnectTimeout}: on a selector it stalls every
   * connection multiplexed onto it for as long as the peer takes to answer, and a made-up {@code AU-<peer>-...}
   * token is enough to cause it, so it is reachable without credentials.
   * <p>
   * The answer is {@link ClusterAuthSessionResolver#wouldDial(String)}, the guards of the very calls the
   * authentication makes, rather than a guess from the token's shape: a session this node issued, a copy inside its
   * lease, a token a peer refused a moment ago and every token on a server that is not clustered stay on the IO
   * thread. A request a peer relayed with a forwarded user never authenticates its own token and may still be handed
   * off here; that costs a hand-off and nothing else.
   *
   * @return {@code true} when the request carries a session token whose authentication is about to dial a peer
   */
  boolean sessionTokenNeedsWorkerThread(final HttpServerExchange exchange) {
    final String authorization = exchange.getRequestHeaders().getFirst(Headers.AUTHORIZATION);
    if (authorization == null || !hasAuthorizationScheme(authorization, AUTHORIZATION_BEARER))
      return false;
    // Read exactly as the Bearer branch of handleRequest reads it, API tokens first.
    final String token = authorization.substring(AUTHORIZATION_BEARER.length()).trim();
    return !ApiTokenConfiguration.isApiToken(token) && httpServer.getClusterAuthSessionResolver().wouldDial(token);
  }

  /**
   * Whether this handler can answer in the {@code application/x-ndjson} streaming encoding when the caller
   * negotiates it. False for every route that always writes the same buffered body.
   * <p>
   * Overridden by {@code PostCommandHandler} (issue #7306) and {@link PostBatchHandler} (issue #7311) - and by
   * those two only, verified with
   * {@code grep -rn 'protected boolean supportsNdJsonEncoding' server/src/main}. {@code GetQueryHandler}
   * streams as well but does not override it, and does not need to: the only caller is the idempotency gate,
   * which applies to POST requests alone.
   * <p>
   * That gate is the whole reason this exists: whether a streamed answer can be replayed from the cache is a
   * property of the handler, and reading it off the request header alone would change the behaviour of routes
   * that do not stream at all.
   */
  protected boolean supportsNdJsonEncoding() {
    return false;
  }

  protected boolean requiresJsonPayload() {
    return true;
  }

  /**
   * Returns true (the default) when the shared pipeline answers HTTP 400 to a request body that could not be parsed as JSON,
   * naming the parse error, instead of invoking {@link #execute(HttpServerExchange, ServerSecurityUser, JSONObject)} with a null
   * payload that is indistinguishable from "no body was sent" (issue #10395). Blank bodies are no body and are never refused.
   * <p>
   * A handler whose protocol has an error of its own for an unparseable body overrides this to false and reads the raw text
   * from {@link #RAW_PAYLOAD}: the MCP endpoint answers JSON-RPC {@code -32700} over HTTP 200, never a transport error.
   */
  protected boolean refusesMalformedPayload() {
    return true;
  }

  /**
   * What a client is told of a body that did not parse, and what the log keeps: the first line of the innermost cause when it is the
   * parser's own verdict with its position ("End of input at line 1 column 13"), capped. Never the message of the wrapper the JSON
   * classes throw: it repeats the whole body, which can be megabytes and can hold a password. And never a message without a
   * position either: "Not a JSON Object: &lt;the body&gt;", what a scalar body raises, quotes it (issue #10395).
   */
  static String describeParseFailure(final Throwable failure) {
    Throwable cause = failure;
    while (cause.getCause() != null && cause.getCause() != cause)
      cause = cause.getCause();

    final String message = cause.getMessage();
    final Matcher position = message != null ? PARSE_POSITION.matcher(message) : null;
    if (position == null || !position.find())
      return "the body is not a JSON object";

    final String verdict = position.group();
    return verdict.length() > MAX_PARSE_FAILURE_LENGTH ? verdict.substring(0, MAX_PARSE_FAILURE_LENGTH) + "..." : verdict;
  }

  /**
   * Returns true if the handler understands a request body that is a top-level JSON array. Default false: the
   * shared pipeline then answers HTTP 400 for an array body, instead of invoking
   * {@link #execute(HttpServerExchange, ServerSecurityUser, JSONObject)} with a null payload - a JSON array is
   * not a JSONObject, and every route in the server (except the MCP JSON-RPC endpoint) expects an object.
   * <p>
   * A handler that accepts arrays overrides this to true and reads the parsed array with
   * {@link #getPayloadAsArray(HttpServerExchange)}. The array is intentionally NOT delivered through a second
   * {@code execute()} overload: {@link DatabaseAbstractHandler} implements the single
   * {@code execute(exchange, user, payload)} entry point to resolve the database, enforce database-level
   * authorization and open the session/transaction around the handler body, so a parallel array entry point
   * would either duplicate that pipeline or silently bypass it. See issue #5415.
   */
  protected boolean acceptsArrayPayload() {
    return false;
  }

  /**
   * Returns the request body parsed as a top-level JSON array, or {@code null} when the body was not an array
   * (it was a JSON object, was empty, or failed to parse). Only meaningful for a handler that returns true from
   * both {@link #mustExecuteOnWorkerThread()} and {@link #requiresJsonPayload()}, and that accepts an array body
   * ({@link #acceptsArrayPayload()}). The body is parsed once by the shared request pipeline, so calling this
   * costs nothing beyond an exchange attachment lookup. See issue #5415.
   */
  protected JSONArray getPayloadAsArray(final HttpServerExchange exchange) {
    return exchange.getAttachment(ARRAY_PAYLOAD);
  }

  protected String encodeError(final String message) {
    return message.replace("\\\\", " ").replace('\n', ' ');
  }

  /**
   * Returns the per-request correlation id echoed in the response header (issue #4466), or {@code null} if none is set.
   * Handlers that build a bespoke error body (e.g. the streaming batch endpoint) reuse this so their client-facing
   * error stays cross-referenceable with the server log, exactly like the standard {@code sendErrorResponse} envelope.
   */
  protected String getCorrelationId(final HttpServerExchange exchange) {
    return exchange.getResponseHeaders().getFirst(REQUEST_ID_HEADER);
  }

  protected String getQueryParameter(final HttpServerExchange exchange, final String name) {
    return getQueryParameter(exchange, name, null);
  }

  protected String getQueryParameter(final HttpServerExchange exchange, final String name, final String defaultValue) {
    final Deque<String> par = exchange.getQueryParameters().get(name);
    return par == null || par.isEmpty() ? defaultValue : par.getFirst();
  }

  /**
   * Log level for UNEXPECTED INTERNAL faults (potential data corruption, engine bugs): SEVERE in development
   * mode, WARNING in production. Unlike user-triggered errors (see {@link #getUserSevereErrorLogLevel()}),
   * these must stay visible with default logging in production - demoting them to FINE is how a
   * BufferUnderflowException on a read-only command went undiagnosable (issue #5374).
   */
  protected Level getInternalErrorLogLevel() {
    return "development".equals(httpServer.getServer().getConfiguration().getValueAsString(GlobalConfiguration.SERVER_MODE)) ?
            Level.SEVERE :
            Level.WARNING;
  }

  protected Level getUserSevereErrorLogLevel() {
    return "development".equals(httpServer.getServer().getConfiguration().getValueAsString(GlobalConfiguration.SERVER_MODE)) ?
            Level.INFO :
            Level.FINE;
  }

  /**
   * Returns true when the server runs in {@code production} mode. In production the error responses conceal the
   * free-form cause chain ({@code detail}), which can leak file paths and engine internals; the bounded
   * {@code exception} class name and structured {@code exceptionArgs} are still emitted because the remote driver
   * and HA rely on them - except the duplicated-key VALUES inside {@code exceptionArgs}, which are stored data
   * and are replaced by {@link ArcadeDBServer#CONCEALED_DUPLICATED_KEYS} (issue #7760).
   * {@code development} and {@code test} keep the full verbose body to aid debugging.
   * <p>
   * The decision itself lives on {@link com.arcadedb.server.ArcadeDBServer#isProductionMode()} so every surface
   * that conceals reads ONE answer - this used to be the only place that asked, and the surfaces added since
   * (the control plane's SSE progress stream, the gRPC error paths) silently opted out (issue #7472).
   */
  protected boolean isProductionMode() {
    return ArcadeDBServer.isProductionMode(httpServer.getServer().getConfiguration());
  }

  /**
   * Whether the body of the failure {@code e} of this request carries the free-form {@code detail}: outside production mode, and
   * in it when {@code e} is the refusal of the statement the request sent at compilation (it did not parse, or names a function,
   * a procedure or a variable nothing answers, issue #15765). That message is built from the caller's own text and says what
   * the caller needs to fix it, so it is answered in every mode, as {@link CommandParsingException#hasPosition the position} of
   * a syntax error is. A failure raised while the statement runs is not one and stays concealed.
   */
  protected boolean isVerbose(final HttpServerExchange exchange, final Throwable e) {
    return !isProductionMode() || ErrorConcealment.isCompileRefusal(e, exchange.getAttachment(COMMAND_TEXT))
        || ErrorConcealment.isCompileRefusal(e, exchange.getAttachment(ENGINE_COMMAND_TEXT));
  }

  /**
   * The arithmetic error - a 64-bit overflow or a division by zero (issue #5602) - anywhere in the cause chain, or
   * {@code null} when there is none. Returning the exception itself rather than a boolean lets the caller report
   * ArcadeDB's message ({@code long overflow}) instead of whatever the wrapper happened to say.
   * <p>
   * The whole chain is searched rather than only the outermost throwable and its immediate cause, because the
   * exception is wrapped differently depending on how the request arrived: directly, inside the auto-commit
   * {@code TransactionException} wrapper, or with the JDK {@code ArithmeticException} it came from as its own cause.
   */
  private static ArithmeticErrorException arithmeticError(final Throwable error) {
    return CauseChain.find(error, ArithmeticErrorException.class);
  }

  private static TypeMismatchException typeMismatch(final Throwable error) {
    return CauseChain.find(error, TypeMismatchException.class);
  }

  private void sendErrorResponse(final HttpServerExchange exchange, final int code, final String errorMessage, final Throwable e,
                                 final String exceptionArgs) {
    sendErrorResponse(exchange, code, errorMessage, e, exceptionArgs, null);
  }

  /**
   * @param afterResponse what runs once the whole response is written, in place of ending the exchange; null to end it
   */
  private void sendErrorResponse(final HttpServerExchange exchange, final int code, final String errorMessage, final Throwable e,
                                 final String exceptionArgs, final IoCallback afterResponse) {
    if (!exchange.isResponseStarted())
      exchange.setStatusCode(code);

    // Reuse the correlation id already echoed in the response header so operators can cross-reference a
    // concealed production error with the detailed server log entry.
    final String correlationId = exchange.getResponseHeaders().getFirst(REQUEST_ID_HEADER);
    final String body = buildErrorBody(isVerbose(exchange, e), errorMessage, e, exceptionArgs, correlationId);

    if (afterResponse == null) {
      WriteBoundedOutputStream.send(exchange, body, streamingWriteTimeout());
      return;
    }

    // The sender sets the length itself only for its default callback, and the length is what makes the write
    // complete the response before afterResponse runs
    final byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
    if (!exchange.isResponseStarted())
      exchange.setResponseContentLength(bytes.length);
    WriteBoundedOutputStream.send(exchange, bytes, streamingWriteTimeout(), afterResponse);
  }

  /**
   * Moves the position of a syntax error from the text the parser saw onto the command text the caller sent, or drops it when it
   * names no place in that text (a statement a procedure runs from a string): see {@link CommandParsingException#rebaseTo}. A
   * request that put no command text (an endpoint that runs none) cannot say, so the position is dropped there too.
   */
  private static void rebaseSyntaxErrorPosition(final HttpServerExchange exchange, final Throwable reported) {
    final CommandParsingException syntaxError = reported != null ? CauseChain.find(reported, CommandParsingException.class) : null;
    if (syntaxError != null && syntaxError.hasPosition())
      syntaxError.rebaseTo(exchange.getAttachment(COMMAND_TEXT));
  }

  /**
   * Builds the JSON error body sent to the client. The exception class name ({@code exception}) and the structured
   * {@code exceptionArgs} are a wire contract consumed by the remote Java driver
   * ({@code RemoteHttpComponent.manageException}) and by HA leader-exception reconstruction
   * ({@code RaftReplicatedDatabase.reconstructLeaderException}) to rebuild typed exceptions, leader-redirect hints and
   * duplicate-key details; they are bounded, non-sensitive values and are therefore emitted in every mode. The one
   * exception is the duplicated-key VALUES, which {@code classifyError} replaces in production (issue #7760). Only the
   * free-form cause chain ({@code detail}), which can carry file paths and engine internals, is concealed in
   * production ({@code verbose == false}) so it is never leaked to a client probing endpoints. A syntax error also
   * carries its {@code position} ({@code line}, {@code column}, {@code length}, see {@link CommandParsingException}) in
   * every mode: it is bounded, names nothing but a place in the caller's own text, and is what lets a client mark the
   * failing token where the message is concealed. A parsing failure that has no position (it was refused after the grammar
   * accepted it, or the position names no place in the caller's text) sends {@code "position": null}, so a client can tell it
   * from a server that predates the member. Package-private for direct unit testing.
   */
  String buildErrorBody(final boolean verbose, final String errorMessage, final Throwable e, final String exceptionArgs,
                        final String correlationId) {
    final JSONObject json = new JSONObject();
    json.put("error", errorMessage);
    if (correlationId != null && !correlationId.isEmpty())
      json.put("requestId", correlationId);

    if (e != null)
      json.put("exception", e.getClass().getName());
    if (exceptionArgs != null)
      json.put("exceptionArgs", exceptionArgs);

    // Where the grammar failed (issue #15691): three bounded numbers about the caller's own text, so they are sent in
    // every mode, unlike the message that carries them in 'detail'. A client marks the failing token from them.
    // A parsing failure that has none says so with a null: a server that predates the member sends nothing, which a client
    // may still read from the message, while this one has dropped it on purpose (a statement a procedure runs from a string)
    final CommandParsingException syntaxError = e != null ? CauseChain.find(e, CommandParsingException.class) : null;
    if (syntaxError != null)
      json.put("position", syntaxError.hasPosition() ? new JSONObject().put("line", syntaxError.getLine())
          .put("column", syntaxError.getColumn()).put("length", syntaxError.getLength()) : JSONObject.NULL);

    // The cause chain is the only free-form field: conceal it outside development/test to avoid leaking
    // internal file paths and engine errors to a client probing endpoints.
    if (verbose && e != null)
      json.put("detail", encodeError(ErrorConcealment.detailChain(e)));

    return json.toString();
  }

  /**
   * Builds the body of the in-band {@code error} line a streamed (NDJSON) response writes once its 200 is already on
   * the wire: the body the buffered encoding sends for the same failure ({@link #buildErrorBody}, so production mode
   * conceals the free-form {@code detail} exactly as there), plus the {@code status} it would have been sent under
   * and, for a classification that carries one, the {@code Retry-After} back-off as a {@code retryAfter} member in
   * seconds - a header can no longer be added once the response has started (issue #8899).
   */
  protected JSONObject buildStreamedErrorLine(final HttpServerExchange exchange, final ErrorClassification classification) {
    rebaseSyntaxErrorPosition(exchange, classification.reported());
    final JSONObject error = new JSONObject(buildErrorBody(isVerbose(exchange, classification.reported()), classification.message(),
        classification.reported(), classification.exceptionArgs(), getCorrelationId(exchange)))
        .put("status", classification.status());
    if (classification.retryAfter() != null)
      // Defensive: the value doubles as the raw header, which HTTP also allows as a date. Every producer sends
      // integer seconds today, but a throw here would cut the stream instead of reporting the failure, so a value
      // that is not a number is left out of the line rather than allowed to lose the line itself.
      try {
        error.put(STREAMED_RETRY_AFTER_MEMBER, Long.parseLong(classification.retryAfter().trim()));
      } catch (final NumberFormatException e) {
        // Not in seconds: the client gets the line without a back-off hint
      }
    return error;
  }

  /**
   * Appends a TimeSeries value to a JSON response array, emitting JSON {@code null} for a non-finite one.
   * <p>
   * NaN is the absent marker of the time-series stack (see {@code TimeSeriesNaN}): a MIN/MAX over a window with
   * no real sample legitimately answers NaN. JSON has no NaN literal, and {@link JSONArray#put(Number)} resolves
   * that by rewriting NaN and ±Infinity to {@code 0} - which is indistinguishable from a genuine measurement of
   * zero and, for a Grafana dashboard, draws a dip to zero where the series actually has a gap. {@code null} is
   * the encoding both consumers already understand as "no value here".
   *
   * @param array the response array to append to
   * @param value the value; anything that is not a non-finite double or float is appended unchanged
   */
  protected static void putSampleValue(final JSONArray array, final Object value) {
    final boolean absent = (value instanceof Double d && !Double.isFinite(d))
        || (value instanceof Float f && !Float.isFinite(f));
    array.put(absent ? JSONObject.NULL : value);
  }

  /**
   * The failure recorded on the span of a 5xx answer that no exception reached the request boundary for: a handler answered the
   * error itself (issue #11638). No stack trace, which would only point at the handler's finally block.
   */
  static final class ServerErrorResponse extends RuntimeException {
    ServerErrorResponse(final int status) {
      super("The request was answered with HTTP status " + status, null, false, false);
    }
  }
}
