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
package com.arcadedb.remote;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseStats;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TransactionCommittedRemotelyException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.BoundedHttpExchange;
import com.arcadedb.network.HostUtil;
import com.arcadedb.network.binary.QuorumNotReachedException;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.schema.Property;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.serializer.json.NonFiniteNumbers;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.RWLockContext;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.net.ConnectException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Calendar;
import java.util.Collection;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.stream.Collectors;

import javax.net.ssl.SSLSession;

/**
 * Remote Database implementation. It's not thread safe. For multi-thread usage create one instance of RemoteDatabase per thread.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class RemoteHttpComponent extends RWLockContext {
  public static final  int    DEFAULT_PORT       = 2480;
  private static final String charset            = "UTF-8";
  private static final String RETRY_AFTER_HEADER = "Retry-After";
  // HOW MUCH OF AN ERROR BODY THAT IS NOT JSON (A PROXY'S ERROR PAGE) GOES INTO THE EXCEPTION AND THE LOG (ISSUE #11387)
  static final         int    NON_JSON_BODY_EXCERPT_MAX = 256;
  /**
   * The {@code limit} of a request that asks the server for every row (any value {@code <= 0} means unlimited): the
   * server's hard ceiling {@code arcadedb.server.httpQueryMaxResultRows} still applies, and refuses rather than truncates.
   */
  static final         int    UNLIMITED_ROWS            = -1;
  /**
   * The server's refusal of a request it did not run, with the back-off in {@code exceptionArgs}. Matched by name: the
   * class lives in the server module, which this client does not depend on.
   */
  private static final String RETRY_LATER_EXCEPTION = "com.arcadedb.server.http.RetryLaterException";

  /**
   * What the server calls a create that found its name taken: a user, a database and an API token (issue #10075).
   * Matched by name for the same reason as above. Every one of them is answered 409, which is also a lost update, a
   * duplicate key and a running backup, so the status alone cannot say it: the exception name has to. The database
   * name is sent by a server that has #10074; an older one answers a taken database with a plain
   * IllegalArgumentException, which stays an untyped RemoteException.
   */
  private static final String USER_ALREADY_EXISTS_EXCEPTION     = "com.arcadedb.server.security.UserAlreadyExistsException";
  private static final String DATABASE_ALREADY_EXISTS_EXCEPTION = "com.arcadedb.server.DatabaseAlreadyExistsException";
  private static final String TOKEN_ALREADY_EXISTS_EXCEPTION    = "com.arcadedb.server.ServerControlPlane$AlreadyExistsException";

  protected       String                      protocol                  = "http";
  private final   String                      originalServer;
  private final   int                         originalPort;
  private final   String                      userName;
  private final   String                      userPassword;
  private volatile List<Pair<String, Integer>> replicaServerList        = new ArrayList<>();
  private volatile Map<String, Integer>         advertisedPorts         = Map.of();
  protected final HttpClient                  httpClient;
  protected final DatabaseStats               stats                     = new DatabaseStats();
  protected final ContextConfiguration        configuration;
  private         int                         sameServerErrorRetries;
  private         int                         haServerErrorRetries;
  /**
   * Attempts an auto-committed request gets, echoed back to the server as the {@code retries} field. Visible to
   * {@link RemoteDatabase} so every request path states the same number.
   */
  final           Integer                     txRetries;
  private         int                         apiVersion                = 1;
  private         CONNECTION_STRATEGY         connectionStrategy        = CONNECTION_STRATEGY.ROUND_ROBIN;
  private volatile Pair<String, Integer>       leaderServer;
  // The server that answered the last successful reload: the one address a failover has just proven to be reachable
  private volatile Pair<String, Integer>       lastConfigurationSource;
  private volatile int                         currentReplicaServerIndex = -1;
  // Learned from any response of the server: it answers a request that carries the same X-Request-Id from its replay cache. The value
  // names the server process, kept per server (host:port) and sent back by a retry to that same server only, so a server that restarted
  // since refuses it while a failover to another server is not affected (issue #8526)
  final            Map<String, String>        serverReplayInstances   = new ConcurrentHashMap<>();
  static final     String                      HEADER_REQUEST_ID         = "X-Request-Id";
  static final     String                      HEADER_REPLAY_PROTECTION  = "X-ArcadeDB-Replay-Protection";
  static final     String                      HEADER_REPLAY_INSTANCE    = "X-ArcadeDB-Replay-Instance";
  private          int                         timeout;
  protected        String                      currentServer;
  protected        int                         currentPort;
  private         Pair<String, Integer>       stickyTransactionServer;
  // Volatile so a setMaxResultRows() from another thread is seen by the command-build path: this class is
  // documented as not thread safe, but the cap is a connection-wide knob an application may flip at any time.
  private volatile Integer                    maxResultRows;

  public enum CONNECTION_STRATEGY {
    STICKY, ROUND_ROBIN, FIXED
  }

  public interface Callback {
    Object call(HttpResponse<String> iArgument, JSONObject response) throws Exception;
  }

  public RemoteHttpComponent(final String server, final int port, final String userName, final String userPassword) {
    this(server, port, userName, userPassword, new ContextConfiguration());
  }

  public RemoteHttpComponent(String server, final int port, final String userName, final String userPassword,
      final ContextConfiguration configuration) {
    if (server.startsWith("https://")) {
      protocol = "https";
      server = server.substring("https://".length());
    } else if (server.startsWith("http://")) {
      protocol = "http";
      server = server.substring("http://".length());
    }

    this.originalServer = server;
    this.originalPort = port;

    this.currentServer = originalServer;
    this.currentPort = originalPort;

    this.userName = userName;
    this.userPassword = userPassword;

    this.configuration = configuration;
    this.timeout = this.configuration.getValueAsInteger(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT);

    setSameServerErrorRetries(this.configuration.getValueAsInteger(GlobalConfiguration.NETWORK_SAME_SERVER_ERROR_RETRIES));
    haServerErrorRetries = this.configuration.getValueAsInteger(GlobalConfiguration.HA_ERROR_RETRIES);

    this.txRetries = this.configuration.getValueAsInteger(GlobalConfiguration.TX_RETRIES);

    // HTTP/2 only over TLS, where the version is agreed in the handshake. On plain HTTP the JDK client upgrades an HTTP/1.1 connection, and
    // can lose its place in an answer that arrives meanwhile: the request fails with "exceeds MAX_FRAME_SIZE" (issue #16200)
    httpClient = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(60))
        .version("https".equals(protocol) ? HttpClient.Version.HTTP_2 : HttpClient.Version.HTTP_1_1)
        .build();

    requestClusterConfiguration();
  }

  public void close() {
    // httpClient is final and always assigned in the constructor, so no null check is needed. close()
    // performs an orderly shutdown that lets in-flight requests drain (each is already bounded by the
    // per-request watchdog timeout); shutdownNow() is intentionally not used so requests are not interrupted.
    httpClient.close();
  }

  /**
   * Sends one request under the shared watchdog budget. Package-private rather than private since #7306, so the
   * request paths that do not go through {@code httpCommand} - the vector endpoints - are bounded by the same
   * timeout instead of by the JDK's default of none.
   */
  HttpResponse<String> sendWithWatchdog(final HttpRequest request) throws IOException, InterruptedException {
    return sendWithWatchdog(request, computeWatchdogMs(timeout));
  }

  /**
   * Computes the watchdog budget, in milliseconds, for a single HTTP exchange. {@code timeoutMs} is
   * already expressed in milliseconds (see {@link GlobalConfiguration#NETWORK_SOCKET_TIMEOUT}) and
   * must not be re-scaled here; a 30 second floor keeps the watchdog usable even when the configured
   * timeout is unset or unreasonably small (see issue #5847).
   */
  static long computeWatchdogMs(final int timeoutMs) {
    return Math.max(timeoutMs, 30_000L);
  }

  /**
   * Package-private overload that accepts an explicit watchdog budget, used by tests to exercise the
   * watchdog without waiting on the 30 second floor computed by {@link #computeWatchdogMs(int)}.
   * <p>
   * The budget covers the whole exchange, body included, on every JDK: the request's own timeout does not (issue
   * #8473), since on JDK 21-25 it stops once the response headers arrive. On a timeout the exchange is cancelled
   * rather than abandoned, so the connection and its buffers are released instead of draining unbounded in the
   * background (see issue #5847), and the same happens when the waiting thread is interrupted. A thread interrupted before
   * the call sends nothing (issue #16002).
   */
  HttpResponse<String> sendWithWatchdog(final HttpRequest request, final long watchdogMs) throws IOException, InterruptedException {
    return BoundedHttpExchange.send(httpClient, request, HttpResponse.BodyHandlers.ofString(), watchdogMs,
        "HTTP request watchdog timeout after " + watchdogMs + "ms: " + request.uri());
  }

  /**
   * The silence, in milliseconds, a STREAMED answer may show before the read fails (issue #8565): the buffered path's
   * budget, so a caller that set a short timeout to fail fast on a dead node gets the same floor on a stream as on
   * every other call instead of a stricter one. A server that is alive but slow to produce the next row is not
   * silent: it sends a keep-alive newline (see {@code arcadedb.server.httpStreamingKeepAliveInterval}). Overridable
   * so a test can pin a short budget.
   */
  long streamSilenceMs() {
    return computeWatchdogMs(timeout);
  }

  /**
   * Sends a request whose answer is STREAMED and returns once its headers have arrived, with its body bounded by
   * silence rather than by length (issue #8473).
   * <p>
   * The wait for the headers is bounded by {@code timeoutMs}, and so is every later read of the body: a server that
   * keeps sending keeps the stream alive however long the result is, and one that stops for longer than that fails
   * the read with an {@link java.net.http.HttpTimeoutException}. The request must therefore carry no timeout of its
   * own (see {@link #createRequestBuilder(String, String, boolean)}), which on JDK 26+ would cap the stream's total
   * length.
   */
  HttpResponse<InputStream> sendStreamed(final HttpRequest request, final long timeoutMs)
      throws IOException, InterruptedException {
    final HttpResponse<InputStream> response = BoundedHttpExchange.send(httpClient, request,
        HttpResponse.BodyHandlers.ofInputStream(), timeoutMs);
    return new SilenceBoundedResponse(response, BoundedHttpExchange.silenceBounded(response.body(), timeoutMs));
  }

  /** A streamed answer whose body is the silence-bounded wrapper of the original one; everything else delegates. */
  private record SilenceBoundedResponse(HttpResponse<InputStream> response, InputStream body)
      implements HttpResponse<InputStream> {
    @Override
    public int statusCode() {
      return response.statusCode();
    }

    @Override
    public HttpRequest request() {
      return response.request();
    }

    @Override
    public Optional<HttpResponse<InputStream>> previousResponse() {
      return response.previousResponse();
    }

    @Override
    public HttpHeaders headers() {
      return response.headers();
    }

    @Override
    public Optional<SSLSession> sslSession() {
      return response.sslSession();
    }

    @Override
    public URI uri() {
      return response.uri();
    }

    @Override
    public HttpClient.Version version() {
      return response.version();
    }
  }

  /**
   * Maximum number of rows the server is asked to serialize per command, or {@code null} (the default) to
   * leave the decision to the server. It governs the commands the application writes: the driver's own whole-result
   * reads, {@code iterateType()} and {@code iterateBucket()}, ignore it and ask for every row (issue #12185).
   *
   * @see #setMaxResultRows(Integer)
   */
  public Integer getMaxResultRows() {
    return maxResultRows;
  }

  /**
   * Sets the maximum number of rows the server serializes per command, sent as the {@code limit} field of the
   * request. Use {@code -1} for no cap, so a query with no LIMIT of its own returns every row exactly like the
   * embedded API does, and {@code null} to leave the decision to the server: a query stating its own LIMIT is
   * always honored as written, while a query stating none is capped by the server default
   * ({@code arcadedb.server.httpQueryDefaultLimit}) and the driver logs a warning when that cap drops rows
   * (issue #5711).
   * <p>
   * The cap applies to {@code query()}, {@code command()} and the streams ({@code queryStream()}, {@code commandStream()}).
   * With {@code null} the buffered calls keep the server default, but a stream asks for every row, because it is the API
   * for results too large to buffer (issue #12185). {@code iterateType()} and {@code iterateBucket()} ignore this setting
   * altogether: their contract is the whole type or bucket, so a small cap must not hand the application a partial
   * iteration that {@code countType()} contradicts.
   * <p>
   * Beware that removing the cap makes the server materialize the whole result set in memory before answering,
   * up to the server's hard ceiling ({@code arcadedb.server.httpQueryMaxResultRows}, 1,000,000 rows by
   * default): a result larger than that is refused with HTTP 413 rather than truncated, so a driver asking for
   * an unbounded page must be ready for a response it has to narrow or paginate (issue #5719).
   */
  public void setMaxResultRows(final Integer maxResultRows) {
    this.maxResultRows = maxResultRows;
  }

  public int getTimeout() {
    return timeout;
  }

  public void setTimeout(final int timeout) {
    this.timeout = timeout;
  }

  public void setSameServerErrorRetries(Integer maxRetries) {
    if (maxRetries == null || maxRetries < 0)
      maxRetries = 0;
    this.sameServerErrorRetries = maxRetries;
  }

  public String getUserName() {
    return userName;
  }

  public String getUserPassword() {
    return userPassword;
  }

  /**
   * Whether the database was opened with an {@code https://} address. For the layers on top of this component that may
   * open a connection of their own, such as the remote {@code ArcadeGraph}.
   */
  public boolean isHttps() {
    return "https".equals(protocol);
  }

  public CONNECTION_STRATEGY getConnectionStrategy() {
    return connectionStrategy;
  }

  public void setConnectionStrategy(final CONNECTION_STRATEGY connectionStrategy) {
    this.connectionStrategy = connectionStrategy;
  }

  protected void setStickyTransactionServer(final Pair<String, Integer> server) {
    this.stickyTransactionServer = server;
  }

  /**
   * The server the open remote transaction is bound to, or {@code null} outside one. An HTTP session lives on the node that
   * answered {@code begin}, so every request of the transaction (commands, queries, commit, rollback) has to reach that node
   * whatever the strategy: under {@code ROUND_ROBIN} a command that was leader-preferred went to the leader while the session was
   * on the node the client is connected to, and the leader answered "Remote transaction ... not found or expired" (issue #13330).
   * Set by {@code RemoteDatabase.begin()} and released with the session.
   */
  private Pair<String, Integer> getStickyPin() {
    return stickyTransactionServer;
  }

  Pair<String, Integer> getLeaderServer() {
    return leaderServer;
  }

  /**
   * How many servers a request that may go to any of them is tried against before giving up: the configured HA error retries,
   * or every known server once when none is configured.
   */
  int maxFailoverAttempts() {
    return Math.max(1, haServerErrorRetries == 0 ? getReplicaServerList().size() + 1 : haServerErrorRetries);
  }

  /**
   * The server a request that failed over goes to next, once the caller has run {@link #reloadClusterConfiguration()}: the leader
   * when the request prefers it, else the server that answered the reload, else the next known server not tried yet. Shared by
   * {@code httpCommand()} and {@code RemoteDatabase.begin()} so the two failover paths cannot drift (issue #12615). The advertised
   * leader is not trusted otherwise: during an election the server that answered can still name the stopped node as leader.
   * <p>
   * Without an answer to the reload the replicas are walked first, then the leader, which can still accept requests while it
   * refuses the topology, skipping every server this call already tried; only once each known server was tried does the walk
   * revisit them. A walk that ignored the attempts could start on the server that just failed (the replica list names it too when
   * the client was connected to a replica) and never reach the leader at all.
   *
   * @param failed    the server the last attempt could not reach
   * @param attempted every server this call could not reach so far, {@code failed} included
   *
   * @return the server to try next, or {@code null} when none is known
   */
  Pair<String, Integer> nextFailoverServer(final Pair<String, Integer> failed, final boolean leaderIsPreferable,
      final Set<Pair<String, Integer>> attempted) {
    final Pair<String, Integer> snapshotLeader = leaderServer;
    if (leaderIsPreferable && snapshotLeader != null && !failed.equals(snapshotLeader))
      return snapshotLeader;

    // The server's list names every configured peer, dead ones included, so its first entry proves nothing (issue #11304). A responder
    // this call already could not reach goes behind the servers not tried yet
    final Pair<String, Integer> answeringServer = lastConfigurationSource;
    if (answeringServer != null && !answeringServer.equals(failed) && !attempted.contains(answeringServer))
      return answeringServer;

    for (int i = 0, known = replicaServerList.size(); i < known; i++) {
      final Pair<String, Integer> replica = getNextReplicaAddress();
      if (replica != null && !attempted.contains(replica))
        return replica;
    }

    if (snapshotLeader != null && !attempted.contains(snapshotLeader))
      return snapshotLeader;

    // EVERY KNOWN SERVER WAS TRIED: WALK THEM AGAIN, AS THE BUDGET MAY OUTLAST ONE ROUND
    return getNextReplicaAddress();
  }

  /** The server a raw request ({@link #getUrl(String)}) is routed to: the server of the open transaction, else the current server. */
  Pair<String, Integer> getRoutedServer() {
    final Pair<String, Integer> pin = getStickyPin();
    return pin != null ? pin : new Pair<>(currentServer, currentPort);
  }

  /** The URL of {@code command} on an explicit server, for a raw request that failed over away from {@link #getUrl(String)}. */
  String getUrl(final Pair<String, Integer> server, final String command) {
    return buildUrl(server.getFirst(), server.getSecond(), command);
  }

  List<Pair<String, Integer>> getReplicaServerList() {
    return replicaServerList;
  }

  public Map<String, Object> getStats() {
    return stats.toMap();
  }

  // Routing for query/command traffic. RemoteDatabase.begin/commit/rollback build
  // their URLs through getUrl() instead - any transaction pin routing change must update both paths.
  Object httpCommand(final String method,
      final String extendedURL,
      final String operation,
      final String language,
      final String payloadCommand,
      final Map<String, Object> params,
      final boolean leaderIsPreferable,
      final boolean autoReconnect,
      final Callback callback) {
    return httpCommand(method, extendedURL, operation, language, payloadCommand, params, leaderIsPreferable, autoReconnect,
        callback, payloadCommand != null ? payloadCommand : operation);
  }

  /**
   * As {@link #httpCommand(String, String, String, String, String, Map, boolean, boolean, Callback)}, naming the
   * failed request in an error message as {@code errorOperation} rather than by its command text. A command whose
   * text carries a secret - {@code create user} carries the password (issue #7796) - must not have that text
   * copied into an exception message, and from there into whatever logs it.
   */
  Object httpCommand(final String method,
      final String extendedURL,
      final String operation,
      final String language,
      final String payloadCommand,
      final Map<String, Object> params,
      final boolean leaderIsPreferable,
      final boolean autoReconnect,
      final Callback callback,
      final String errorOperation) {
    return httpCommand(method, extendedURL, operation, language, payloadCommand, params, leaderIsPreferable, autoReconnect,
        callback, errorOperation, isReplayable(method, operation));
  }

  /**
   * As above, with the caller stating whether the request may be sent again after a transport failure that leaves
   * its outcome unknown (issue #8570). {@link #isReplayable(String, String)} classifies by route name, which cannot
   * tell a read-only server command such as {@code list databases} from {@code create database}: both are POSTs to
   * {@code /server}. Only the caller knows what the command does, so it says so.
   */
  Object httpCommand(final String method,
      final String extendedURL,
      final String operation,
      final String language,
      final String payloadCommand,
      final Map<String, Object> params,
      final boolean leaderIsPreferable,
      final boolean autoReconnect,
      final Callback callback,
      final String errorOperation,
      final boolean replayable) {
    return httpCommand(method, extendedURL, operation, language, payloadCommand, params, leaderIsPreferable, autoReconnect,
        callback, errorOperation, replayable, null, null);
  }

  /**
   * Runs a query on {@code extendedURL} as {@link #httpCommand(String, String, String, String, String, Map, boolean, boolean,
   * Callback)} runs one ({@code POST}, {@code query} route, any replica, reconnecting), sending {@code rowLimit} as the
   * {@code limit} of the request instead of {@link #getMaxResultRows()}. For the driver's own reads whose contract is the
   * whole result rather than a page of it ({@code iterateType()}, {@code iterateBucket()}): {@link #UNLIMITED_ROWS} asks
   * for every row, and the server refuses (HTTP 413) a result above its hard ceiling instead of truncating it, so the read
   * never ends short without saying so (issue #12185).
   */
  Object httpQueryWithRowLimit(final String extendedURL,
      final String language,
      final String query,
      final Map<String, Object> params,
      final Callback callback,
      final int rowLimit) {
    return httpCommand("POST", extendedURL, "query", language, query, params, false, true, callback, query,
        isReplayable("POST", "query"), null, rowLimit);
  }

  /**
   * How a {@code /server/*} control-plane request (issue #8710) differs from a command: its body is sent as it is
   * rather than wrapped in a command document, {@code 201} is a success as well as {@code 200}, an empty answer is an
   * empty document, and {@code urlGuard} vets the URL of every attempt - failover changes the host a request reaches.
   *
   * @param body     the request body, or null for none
   * @param urlGuard called with each URL before the request is sent, or null
   * @param replacesCredentials whether the request can change the password it is sent with: a resend that is refused for its
   *                            credentials then does not hide the answer it was sent again for
   */
  record ControlPlaneRequest(JSONObject body, Consumer<String> urlGuard, boolean replacesCredentials) {
  }

  /**
   * Sends a {@code /server/*} control-plane request ({@code /server/users}, {@code /server/groups},
   * {@code /server/api-tokens}) through the {@link #httpCommand} loop, so it gets the election retry, the failover and
   * the replay guard every other server command has (issue #8710). Routed to the leader when known.
   *
   * @param path the route and query string, relative to {@code /api/v<n>/}
   *
   * @return the parsed answer, an empty document when the route answered with none
   */
  JSONObject controlPlaneRequest(final String method, final String path, final JSONObject body, final String operation,
      final Consumer<String> urlGuard) {
    return controlPlaneRequest(method, path, body, operation, urlGuard, false);
  }

  /** @param replacesCredentials see {@link ControlPlaneRequest} */
  JSONObject controlPlaneRequest(final String method, final String path, final JSONObject body, final String operation,
      final Consumer<String> urlGuard, final boolean replacesCredentials) {
    // Leader-preferred like every server command (list databases included): that keeps the same-server retry budget, which
    // a read spread over a stale replica list would lose. isReplayable only looks at the method (GET); the path has a query string.
    return (JSONObject) httpCommand(method, null, path, null, null, null, true, true, (response, json) -> json, operation,
        isReplayable(method, path), new ControlPlaneRequest(body, urlGuard, replacesCredentials), null);
  }

  private Object httpCommand(final String method,
      final String extendedURL,
      final String operation,
      final String language,
      final String payloadCommand,
      final Map<String, Object> params,
      final boolean leaderIsPreferable,
      final boolean autoReconnect,
      final Callback callback,
      final String errorOperation,
      final boolean replayable,
      final ControlPlaneRequest controlPlane,
      final Integer rowLimit) {

    // The route of a control-plane request carries names and ids; messages and logs name the operation instead
    final String messageLabel = controlPlane != null ? errorOperation : operation;

    Exception lastException = null;
    NeedRetryException answerBeforeResend = null;

    final Pair<String, Integer> stickyPin = getStickyPin();
    final boolean stickyPinned = stickyPin != null;

    int maxRetry =
        leaderIsPreferable || connectionStrategy == CONNECTION_STRATEGY.FIXED || stickyPinned ?
            sameServerErrorRetries :
            maxFailoverAttempts();
    if (maxRetry < 1)
      maxRetry = 1;

    // The election/503 budget is independent of maxRetry: maxRetry bounds IO failures and server
    // failover, while these bound how long the client waits out a transient server-side condition
    // (election in progress, snapshot install) on the SAME server. Keeping them separate matters
    // because maxRetry collapses to 1 for the FIXED strategy - NETWORK_SAME_SERVER_ERROR_RETRIES
    // defaults to 0 - which would otherwise consume the whole election budget before it is ever used.
    final int maxElectionRetries = this instanceof RemoteDatabase db ? db.getElectionRetryCount() :
        configuration.getValueAsInteger(GlobalConfiguration.HA_CLIENT_ELECTION_RETRY_COUNT);
    final long electionRetryDelayMs = this instanceof RemoteDatabase db ? db.getElectionRetryDelayMs() :
        configuration.getValueAsLong(GlobalConfiguration.HA_CLIENT_ELECTION_RETRY_DELAY_MS);
    final int maxAttempts = Math.max(maxRetry, maxElectionRetries + 1);

    Pair<String, Integer> connectToServer;
    if (connectionStrategy == CONNECTION_STRATEGY.FIXED)
      connectToServer = new Pair<>(originalServer, originalPort);
    else if (stickyPinned)
      connectToServer = stickyPin;
    else
      connectToServer = leaderIsPreferable && leaderServer != null ? leaderServer : new Pair<>(currentServer, currentPort);

    String server = null;

    // One id per logical call, sent again with every attempt, so that a write whose response was lost can be sent again: the server
    // answers the replay from its IdempotencyCache instead of running the statement twice (issue #8526). Not for a request inside
    // a remote transaction, whose outcome is not settled until the commit and which the server never caches.
    // Only the command route, which the server caches by request id (other routes may opt out of the cache)
    final boolean replayProtected = !replayable && controlPlane == null && "command".equals(operation) && "POST".equalsIgnoreCase(method)
        && payloadCommand != null
        && !(this instanceof RemoteDatabase sessionDb && sessionDb.getSessionId() != null);
    final String requestId = replayProtected ? UUID.randomUUID().toString() : null;
    // Whether an earlier attempt may have reached the server: only then does the retry name the server process it expects, because a
    // request that provably never left (connection refused) is a first execution, whatever process answers it now
    boolean mayHaveBeenSent = false;
    // The process each server was known to be when the call started: another thread's answer in between must not change what this retry expects
    final Map<String, String> instancesAtStart = requestId != null ? new HashMap<>(serverReplayInstances) : Map.of();
    // Once a reload found no server able to answer, asking them all again on every retry only multiplies the timeouts of a dead cluster
    boolean reloadFailed = false;
    // The servers this call could not reach, so a failover walks the ones not tried yet first: allocated on the first failover only
    Set<Pair<String, Integer>> unreachable = null;

    for (int retry = 0; retry < maxAttempts && connectToServer != null; ++retry) {
      server = connectToServer.getFirst() + ":" + connectToServer.getSecond();
      String url = protocol + "://" + server + "/api/v" + apiVersion + "/" + operation;

      if (extendedURL != null)
        url += "/" + extendedURL;

      try {
        if (controlPlane != null && controlPlane.urlGuard() != null)
          controlPlane.urlGuard().accept(url);

        HttpRequest.Builder requestBuilder = createRequestBuilder(method, url);

        // Inject HA read-consistency headers when used from a RemoteDatabase.
        // Semantics:
        //   X-ArcadeDB-Read-Consistency : consistency level requested by the client.
        //   X-ArcadeDB-Read-After       : client-supplied bookmark - the commit index
        //                                 the follower must have applied before serving
        //                                 the read (read-your-writes barrier).
        //   X-ArcadeDB-Commit-Index     : response-only - the server echoes its current
        //                                 last-applied commit index so the client can
        //                                 use it as the next Read-After bookmark.
        requestBuilder = addReadConsistencyHeaders(requestBuilder);

        if (requestId != null) {
          requestBuilder = requestBuilder.header(HEADER_REQUEST_ID, requestId);
          final String advertisedInstance = instancesAtStart.get(server);
          if (retry > 0 && mayHaveBeenSent && advertisedInstance != null)
            requestBuilder = requestBuilder.header(HEADER_REPLAY_INSTANCE, advertisedInstance);
        }

        HttpRequest request;

        if (controlPlane != null) {
          if (controlPlane.body() != null)
            request = requestBuilder.method(method, HttpRequest.BodyPublishers.ofString(getRequestPayload(controlPlane.body())))
                .header("Content-Type", "application/json").build();
          else if ("GET".equalsIgnoreCase(method))
            request = requestBuilder.GET().build();
          else
            request = requestBuilder.method(method, HttpRequest.BodyPublishers.noBody()).build();
        } else if (payloadCommand != null) {
          if ("GET".equalsIgnoreCase(method))
            throw new IllegalArgumentException("Cannot execute a HTTP GET request with a payload");

          final JSONObject jsonRequest = new JSONObject();
          if (language != null)
            jsonRequest.put("language", language);
          jsonRequest.put("command", payloadCommand);
          jsonRequest.put("serializer", "record");
          // Issue #5812: the @props per-column type hint is off by default on the HTTP surface - a generic
          // client never asked for it - so this driver, which needs it to rebuild the exact Java type of a
          // non-element (projection/aggregate) column, opts in explicitly.
          jsonRequest.put("typeHints", true);
          jsonRequest.put("retries", txRetries);
          final Integer limit = rowLimit != null ? rowLimit : maxResultRows;
          if (limit != null)
            jsonRequest.put("limit", limit);

          if (params != null)
            jsonRequest.put("params", new JSONObject(encodeParameters(params)));

          String payload = getRequestPayload(jsonRequest);
          request = requestBuilder
              .method(method, HttpRequest.BodyPublishers.ofString(payload))
              .header("Content-Type", "application/json")
              .build();
        } else {
          if ("GET".equalsIgnoreCase(method)) {
            request = requestBuilder.GET().build();
          } else {
            request = requestBuilder
                .method(method, HttpRequest.BodyPublishers.noBody())
                .build();
          }
        }

        HttpResponse<String> response = sendWithWatchdog(request);

        final String replayServer = server;
        response.headers().firstValue(HEADER_REPLAY_PROTECTION).ifPresent(instance -> serverReplayInstances.put(replayServer, instance));

        // Capture commit-index from response for read-your-writes consistency.
        if (this instanceof RemoteDatabase remoteDb)
          remoteDb.captureResponseHeaders(response);

        // POST /server/users and POST /server/api-tokens answer 201, DELETE /server/support/connect answers 204 (no body),
        // every other control-plane route 200
        if (response.statusCode() != 200 && !(controlPlane != null && (response.statusCode() == 201 || response.statusCode() == 204))) {
          lastException = manageException(response, errorOperation);
          // A control-plane write is never replayed on an empty answer: the server may have applied it
          if (lastException instanceof RuntimeException && "Empty payload received".equals(lastException.getMessage())
              && (controlPlane == null || replayable)) {
            LogManager.instance()
                .log(this, Level.FINE, "Empty payload received, retrying (retry=%d/%d)...", null, retry, maxRetry);
            continue;
          }

          throw lastException;
        }

        // The server returned HTTP 200 but the body is not valid JSON: this is a protocol/transport
        // problem, not a callback bug. Surface it as a clearly-labelled RemoteException (issue #4580)
        // so it is not confused with a network failure or buried as a generic error.
        final JSONObject jsonResponse;
        try {
          jsonResponse = controlPlane != null && (response.body() == null || response.body().isBlank()) ?
              new JSONObject() :
              new JSONObject(response.body());
        } catch (final JSONException e) {
          throw new RemoteException("Malformed server response for operation '" + messageLabel + "'", e);
        }

        if (callback == null)
          return null;

        return callback.call(response, jsonResponse);

      } catch (final IOException | ServerIsNotTheLeaderException e) {
        lastException = e;
        mayHaveBeenSent |= mayHaveReachedTheServer(e);

        if (!autoReconnect || retry + 1 >= maxRetry)
          break;

        if (connectionStrategy == CONNECTION_STRATEGY.FIXED || stickyPinned) {
          // The same server, which holds the entry of a write it applied: with the id on the request the replay is answered, not run again
          refuseToReplayAPossiblyAppliedRequest(e, replayable || (requestId != null && instancesAtStart.containsKey(server)), messageLabel,
              connectToServer);
          LogManager.instance()
              .log(this, Level.WARNING, "Remote server (%s:%d) seems unreachable, retrying...",
                  connectToServer.getFirst(), connectToServer.getSecond());
        } else {
          if (this instanceof RemoteDatabase remoteDb && remoteDb.getSessionId() != null) {
            remoteDb.setSessionId(null);
            throw new TransactionException("Server failover during active transaction", e);
          }

          // Failing over hands the same write to the next server, which runs it again if the first one applied it.
          refuseToReplayAPossiblyAppliedRequest(e, replayable, messageLabel, connectToServer);

          // A failed reload is not the end of the call: the servers that could not name a leader during an election can still answer,
          // and the retries left walk the list the client kept
          if (!reloadFailed)
            reloadFailed = !reloadClusterConfiguration();

          final Pair<String, Integer> currentConnectToServer = connectToServer;
          if (unreachable == null)
            unreachable = new HashSet<>();
          unreachable.add(currentConnectToServer);
          connectToServer = nextFailoverServer(currentConnectToServer, leaderIsPreferable, unreachable);

          if (connectToServer != null)
            LogManager.instance()
                .log(this, Level.WARNING, "Remote server (%s:%d) seems unreachable, switching to server %s:%d...", null,
                    currentConnectToServer.getFirst(), currentConnectToServer.getSecond(), connectToServer.getFirst(),
                    connectToServer.getSecond());
        }

      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RemoteException("Request interrupted", e);
      } catch (final NeedRetryException e) {
        // A 503 page from a hop in front of the server may come after the hop forwarded the request (issue #11387): retried
        // only where a transport failure after sending would be. That is the rule of the IO clause above: a replayable request
        // anywhere, a write only on a strategy that never leaves this server, with the request id it answers a replay from
        if (e instanceof RemoteIntermediaryRefusalException) {
          mayHaveBeenSent = true;
          if (!replayable && !((connectionStrategy == CONNECTION_STRATEGY.FIXED || stickyPinned) && requestId != null
              && instancesAtStart.containsKey(server)))
            throw new RemoteException("Error on executing remote operation '" + messageLabel + "' on server " + server
                + ": a hop in front of the server answered 503 (" + e.getMessage()
                + "), possibly after forwarding the request, so the server may already have applied it. It is not sent again,"
                + " because a replay could apply it twice", e);
        } else if (this instanceof RemoteDatabase sessionDb && sessionDb.getSessionId() != null)
          // The server itself answered a request of a remote transaction (issue #13405). A failure while the request ran rolls
          // the session's transaction back, so a resend in that session is refused, or runs without the work it lost: the
          // answer goes to the caller, and the retry is the transaction owner's (RemoteDatabase.transaction() re-runs the block)
          throw e;
        // Transient server-side condition (election in progress, snapshot install) - retry the SAME
        // server after a delay. Bounded by the election budget only, never by maxRetry, so the FIXED
        // strategy's maxRetry of 1 does not reduce this to a single attempt.
        if (retry >= maxElectionRetries) {
          if (answerBeforeResend != null && provablyRefusedBeforeRunning(e)) {
            // This attempt changed nothing, so the answer of the one that ran still says what is in force (issue #15716)
            answerBeforeResend.addSuppressed(e);
            lastException = answerBeforeResend;
          } else
            lastException = e;
          break;
        }
        if (controlPlane != null && !replayable && !provablyRefusedBeforeRunning(e))
          answerBeforeResend = e;
        // THE SERVER'S Retry-After, WHEN IT SENT ONE, IS A FLOOR ON THE CONFIGURED DELAY (ISSUE #8617)
        final long retryDelayMs = Math.max(electionRetryDelayMs, retryAfterPauseMs(e));
        try {
          Thread.sleep(retryDelayMs);
        } catch (final InterruptedException ie) {
          Thread.currentThread().interrupt();
          throw new RemoteException("Request interrupted during election retry", ie);
        }
        LogManager.instance().log(this, Level.WARNING,
            "Server asked to retry, retrying after %dms (retry=%d/%d)...", null, retryDelayMs, retry,
            maxElectionRetries);
      } catch (final SecurityException e) {
        if (answerBeforeResend == null || !controlPlane.replacesCredentials())
          throw e;
        // The credentials were good for the previous attempt, so that attempt replaced them: its answer is the one that says
        // what is in force (issue #15716)
        answerBeforeResend.addSuppressed(e);
        throw answerBeforeResend;
      } catch (final RuntimeException e) {
        // Propagate any RuntimeException unchanged (issue #4580): a callback-side bug (e.g. NPE), a
        // malformed-response RemoteException, or a typed ArcadeDB exception (DuplicatedKeyException,
        // TransactionException, TimeoutException, SecurityException, RecordNotFoundException, ...) must
        // keep its original type and stack trace instead of being buried as a generic RemoteException.
        throw e;
      } catch (final Exception e) {
        // Only checked exceptions thrown by the callback reach here: wrap them as a RemoteException.
        throw new RemoteException("Error on executing remote operation " + messageLabel + " (cause: " + e.getMessage() + ")", e);
      }
    }

    if (lastException instanceof RuntimeException exception)
      throw exception;

    throw new RemoteException(
        "Error on executing remote operation '" + messageLabel + "' (server=" + server + " retry=" + maxRetry + ")", lastException);
  }

  /** The refusal of a node that did not run the request, nor check its credentials, such as one that installs a snapshot. */
  private static final class RefusedBeforeRunningException extends NeedRetryException {
    private RefusedBeforeRunningException(final String message) {
      super(message);
    }
  }

  private static boolean provablyRefusedBeforeRunning(final NeedRetryException e) {
    return e instanceof RefusedBeforeRunningException;
  }

  /**
   * Stops the retry loop of {@link #httpCommand} before it re-sends a request the server may already have applied
   * (issue #8136). A {@link ServerIsNotTheLeaderException} is the server's own answer that it did not run the
   * request, and a failure to connect proves the request never left this client: both are retried as before. Any
   * other transport failure on a request that is not {@link #isReplayable replayable} propagates, because the
   * statement may have run and only its response been lost - a replay would run it twice and report success.
   */
  private static void refuseToReplayAPossiblyAppliedRequest(final Exception e, final boolean replayable, final String operation,
      final Pair<String, Integer> server) {
    if (e instanceof IOException ioe && !replayable && !provablyNeverSent(ioe))
      throw new RemoteException("Error on executing remote operation '" + operation + "' on server " + server.getFirst() + ":"
          + server.getSecond() + ": the connection failed after the request was sent (" + e.getMessage()
          + "), so the server may already have applied it. It is not sent again, because a replay could apply it twice",
          e);
  }

  /**
   * Whether a request may be sent again after a transport failure without first knowing what the server did with
   * it (issue #8136). A {@code GET} changes nothing, and a {@code query} is executed through
   * {@code Database.query()}, whose engines refuse a statement that is not idempotent. Everything else - a
   * {@code command}, a server-level admin command - may write, so sending it twice may apply it twice.
   */
  static boolean isReplayable(final String method, final String operation) {
    return "GET".equalsIgnoreCase(method) || "query".equals(operation);
  }

  /** Whether the failure leaves open that the server read the request: an I/O failure that is not a failure to connect. */
  private static boolean mayHaveReachedTheServer(final Exception e) {
    return e instanceof IOException ioe && !provablyNeverSent(ioe);
  }

  /**
   * Whether a transport failure proves the request never reached the server (issue #8136). Only a failure to
   * establish the connection does: a refused connection ({@link ConnectException}) or a connect timeout
   * ({@link HttpConnectTimeoutException}). Every other {@link IOException} - a reset, a read timeout, the watchdog
   * of {@link #sendWithWatchdog} - can be raised after the server read the request and applied it, with only the
   * response lost on the way back.
   */
  static boolean provablyNeverSent(final IOException e) {
    for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause())
      if (t instanceof ConnectException || t instanceof HttpConnectTimeoutException)
        return true;
    return false;
  }

  /**
   * Adds the HA read-consistency request headers a {@link RemoteDatabase} is configured with, and returns the
   * builder unchanged for every other component.
   * <ul>
   * <li>{@code X-ArcadeDB-Read-Consistency} - the consistency level the client is asking for;</li>
   * <li>{@code X-ArcadeDB-Read-After} - the commit index the follower must have applied before serving this
   *     read, i.e. the read-your-writes barrier. The response echo is {@code X-ArcadeDB-Commit-Index}.</li>
   * </ul>
   * Package-private and shared rather than inlined in {@code httpCommand}, so a request path added later - the
   * streaming query encoding of issue #7306 is the first - cannot silently drop the consistency level the
   * application configured and read from a follower that is behind.
   */
  HttpRequest.Builder addReadConsistencyHeaders(HttpRequest.Builder requestBuilder) {
    if (!(this instanceof final RemoteDatabase remoteDb))
      return requestBuilder;

    final ReadConsistency rc = remoteDb.getReadConsistency();
    if (rc != ReadConsistency.EVENTUAL)
      requestBuilder = requestBuilder.header("X-ArcadeDB-Read-Consistency", rc.name().toLowerCase(Locale.ROOT));
    if (rc == ReadConsistency.READ_YOUR_WRITES) {
      final long last = remoteDb.getLastCommitIndex();
      if (last >= 0)
        requestBuilder = requestBuilder.header("X-ArcadeDB-Read-After", String.valueOf(last));
    }
    return requestBuilder;
  }

  /**
   * Query parameters as they go on the wire. A value JSON cannot carry with its type is sent as a typed marker the server
   * decodes before binding it, so the parameter is bound as the embedded API binds the same Java value:
   * <ul>
   * <li>{@link LocalDate}: {@code {"$date": "2024-01-15"}}. The server reads a number in a comparison as epoch days, so
   * {@code WHERE fecha = ?} never matched the epoch milliseconds the plain JSON form carried (issue #10908)</li>
   * <li>{@link RID}, and a record that has an identity: {@code {"$rid": "#12:0"}}, a link rather than its text</li>
   * <li>{@link BigDecimal}: {@code {"$decimal": "0.10"}}, rather than a JSON number the server parses as a double</li>
   * <li>a non-finite {@link Double} or {@link Float} ({@code NaN}, the infinities): {@code {"$double": "NaN"}} or
   * {@code {"$float": "PosInfinity"}}, with the {@link NonFiniteNumbers} spelling the server writes them with. JSON has no
   * number for them, and the writer sent {@code null}: the parameter was bound as null, and the value stored was null, with no
   * error</li>
   * <li>{@code byte[]}: {@code {"$bytes": "<base64>"}}, rather than a list of integers</li>
   * <li>{@link Date} and {@link Calendar}: {@code {"$datetime": <epoch millis>}}, a {@link Calendar} being the DATETIME the engine
   * stores it as, rather than the LONG epoch milliseconds the JSON writer sent (issue #13937); {@link LocalDateTime}, {@link Instant} and {@link ZonedDateTime}:
   * {@code $localDateTime}, {@code $instant} and {@code $zonedDateTime} with their ISO-8601 text, nanoseconds and zone kept,
   * rather than LONG epoch milliseconds (issue #12187)</li>
   * <li>{@link OffsetDateTime}: {@code $zonedDateTime} with its ISO-8601 offset text, the zone being the fixed offset, so it
   * binds as the {@link ZonedDateTime} of the same instant and offset rather than LONG epoch milliseconds (issue #13181). A
   * predicate binds it exactly as the embedded {@link OffsetDateTime}; an undeclared property stores it as a ZONED_DATETIME
   * that keeps the offset, a declared DATETIME or ZONED_DATETIME property converts it as it converts the embedded value</li>
   * <li>{@link LocalTime} and {@link OffsetTime}: {@code {"$localTime": "10:15:30"}} and {@code {"$offsetTime": "10:15:30+02:00"}},
   * their ISO-8601 text with the seconds always spelled, so an undeclared property stores a LOCAL_TIME or an OFFSET_TIME as the
   * embedded API does, rather than the STRING the plain JSON form was bound as (issue #13937)</li>
   * <li>a document without an identity (an embedded document): a map of its properties, encoded the same way, with its
   * {@code @type}</li>
   * </ul>
   * Collections, maps and arrays of objects are encoded item by item; a {@code float[]} or {@code double[]} is sent as it is
   * unless it holds a non-finite element, which is then a marker in the list. A server older than a marker sees a map for such a
   * parameter.
   * Returns the same map when no parameter needed a marker.
   */
  static Map<String, Object> encodeParameters(final Map<String, Object> params) {
    Map<String, Object> result = null;
    for (final Map.Entry<String, Object> entry : params.entrySet()) {
      final Object encoded = encodeParameter(entry.getValue());
      if (encoded != entry.getValue() && result == null)
        result = new LinkedHashMap<>(params);
      if (result != null)
        result.put(entry.getKey(), encoded);
    }
    return result != null ? result : params;
  }

  static Object encodeParameter(final Object value) {
    if (value instanceof Double d && !Double.isFinite(d))
      return Map.of("$double", NonFiniteNumbers.encode(d));
    if (value instanceof Float f && !Float.isFinite(f))
      return Map.of("$float", NonFiniteNumbers.encode(f));
    if (value == null || value instanceof String || value instanceof Number && !(value instanceof BigDecimal) || value instanceof Boolean)
      return value;
    if (value instanceof LocalDate date)
      return Map.of("$date", date.toString());
    if (value instanceof RID rid)
      return Map.of("$rid", rid.toString());
    if (value instanceof BigDecimal decimal)
      return Map.of("$decimal", decimal.toString());
    if (value instanceof byte[] bytes)
      return Map.of("$bytes", Base64.getEncoder().encodeToString(bytes));
    if (value instanceof Date date)
      return Map.of("$datetime", date.getTime());
    if (value instanceof Calendar calendar)
      return Map.of("$datetime", calendar.getTimeInMillis());
    if (value instanceof LocalDateTime dateTime)
      return Map.of("$localDateTime", dateTime.toString());
    if (value instanceof Instant instant)
      return Map.of("$instant", instant.toString());
    if (value instanceof ZonedDateTime zoned)
      return Map.of("$zonedDateTime", zoned.format(DateTimeFormatter.ISO_ZONED_DATE_TIME));
    if (value instanceof OffsetDateTime offset)
      return Map.of("$zonedDateTime", offset.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME));
    if (value instanceof LocalTime time)
      return Map.of("$localTime", DateTimeFormatter.ISO_LOCAL_TIME.format(time));
    if (value instanceof OffsetTime time)
      return Map.of("$offsetTime", DateTimeFormatter.ISO_OFFSET_TIME.format(time));
    if (value instanceof Document document) {
      if (document.getIdentity() != null)
        return Map.of("$rid", document.getIdentity().toString());
      // An embedded document: its properties, each encoded, and the type the server builds it with
      final Map<String, Object> embedded = new LinkedHashMap<>();
      if (document.getTypeName() != null)
        embedded.put(Property.TYPE_PROPERTY, document.getTypeName());
      for (final String name : document.getPropertyNames())
        embedded.put(name, encodeParameter(document.get(name)));
      return embedded;
    }
    if (value instanceof Identifiable identifiable && identifiable.getIdentity() != null)
      return Map.of("$rid", identifiable.getIdentity().toString());
    if (value instanceof Collection<?> collection) {
      List<Object> rewritten = null;
      int i = 0;
      for (final Object item : collection) {
        final Object encoded = encodeParameter(item);
        if (encoded != item && rewritten == null) {
          rewritten = new ArrayList<>(collection.size());
          final Iterator<?> prior = collection.iterator();
          for (int j = 0; j < i; j++)
            rewritten.add(prior.next());
        }
        if (rewritten != null)
          rewritten.add(encoded);
        i++;
      }
      return rewritten != null ? rewritten : value;
    }
    if (value instanceof Map<?, ?> map) {
      Map<Object, Object> rewritten = null;
      for (final Map.Entry<?, ?> entry : map.entrySet()) {
        final Object encoded = encodeParameter(entry.getValue());
        if (encoded != entry.getValue() && rewritten == null)
          rewritten = new LinkedHashMap<>(map);
        if (rewritten != null)
          rewritten.put(entry.getKey(), encoded);
      }
      return rewritten != null ? rewritten : value;
    }
    if (value instanceof Object[] array) {
      // The elements of an array of objects are values to encode like the items of a collection: a NaN or an infinity in it is a
      // marker, as it is alone, and so is every other value JSON cannot carry
      List<Object> rewritten = null;
      for (int i = 0; i < array.length; i++) {
        final Object encoded = encodeParameter(array[i]);
        if (encoded != array[i] && rewritten == null) {
          rewritten = new ArrayList<>(array.length);
          for (int j = 0; j < i; j++)
            rewritten.add(array[j]);
        }
        if (rewritten != null)
          rewritten.add(encoded);
      }
      return rewritten != null ? rewritten : value;
    }
    // A primitive array (an embedding) is the value itself unless it holds a number JSON cannot spell: the JSON writer sent null for
    // that element. Nothing is allocated for an array of finite numbers
    if (value instanceof float[] floats) {
      for (int i = 0; i < floats.length; i++)
        if (!Float.isFinite(floats[i])) {
          final List<Object> rewritten = new ArrayList<>(floats.length);
          for (final float f : floats)
            rewritten.add(Float.isFinite(f) ? (Object) f : Map.of("$float", NonFiniteNumbers.encode(f)));
          return rewritten;
        }
      return value;
    }
    if (value instanceof double[] doubles) {
      for (int i = 0; i < doubles.length; i++)
        if (!Double.isFinite(doubles[i])) {
          final List<Object> rewritten = new ArrayList<>(doubles.length);
          for (final double d : doubles)
            rewritten.add(Double.isFinite(d) ? (Object) d : Map.of("$double", NonFiniteNumbers.encode(d)));
          return rewritten;
        }
      return value;
    }
    return value;
  }

  public int getApiVersion() {
    return apiVersion;
  }

  public void setApiVersion(final int apiVersion) {
    this.apiVersion = apiVersion;
  }

  public String getLeaderAddress() {
    final Pair<String, Integer> snapshot = leaderServer;
    return snapshot != null ? snapshot.getFirst() + ":" + snapshot.getSecond() : null;
  }

  public List<String> getReplicaAddresses() {
    return replicaServerList.stream().map(e -> e.getFirst() + ":" + e.getSecond()).collect(Collectors.toList());
  }

  /**
   * The {@code Authorization} header value every request on this connection carries. Package-private so the
   * {@code /ws} insert session (issue #7403) authenticates its handshake with exactly the same credentials as
   * the HTTP requests beside it, rather than re-encoding them from its own copy.
   */
  String getBasicAuthorizationHeader() {
    final String authorization = userName + ":" + userPassword;
    return "Basic " + Base64.getEncoder().encodeToString(authorization.getBytes(DatabaseFactory.getDefaultCharset()));
  }

  /**
   * The shared JDK client, reused for the {@code /ws} handshake (issue #7403). Its HTTP/2 preference
   * over TLS does not reach the upgrade: the JDK's own opening handshake pins the request to HTTP/1.1, which is the
   * only version a WebSocket upgrade is defined over.
   */
  HttpClient getHttpClient() {
    return httpClient;
  }

  /**
   * The {@code ws://} / {@code wss://} address of this connection's {@code /ws} endpoint, honouring the sticky
   * pin the way {@link #getUrl} does - a session that joins a transaction opened with {@code /begin} has to
   * reach the server that holds it.
   */
  String getWebSocketUrl() {
    final Pair<String, Integer> pin = getStickyPin();
    final String host = pin != null ? pin.getFirst() : currentServer;
    final int port = pin != null ? pin.getSecond() : currentPort;
    return ("https".equals(protocol) ? "wss" : "ws") + "://" + host + ":" + port + "/ws";
  }

  HttpRequest.Builder createRequestBuilder(final String httpMethod, final String url) {
    return createRequestBuilder(httpMethod, url, true);
  }

  /**
   * @param withRequestTimeout whether the request carries the connection's timeout as its own. A request whose answer
   *                           is read as a stream passes {@code false}: on JDK 26+ that timeout covers the whole body
   *                           and would cap the stream's total length, so {@link #sendStreamed} bounds it instead
   *                           (issue #8473)
   */
  HttpRequest.Builder createRequestBuilder(final String httpMethod, final String url, final boolean withRequestTimeout) {
    final String authHeader = getBasicAuthorizationHeader();

    final HttpRequest.Builder builder = HttpRequest.newBuilder()
        .uri(URI.create(url))
        .header("charset", "utf-8")
        // This client reads the RIDs of linked databases (issue #15819): without the header the server refuses to send them
        .header("X-ArcadeDB-Linked-RIDs", "true")
        .header("Authorization", authHeader);
    if (withRequestTimeout)
      builder.timeout(Duration.ofMillis(timeout));
    return builder;
  }

  /**
   * Reads the topology when the client connects. There is no earlier topology to protect here, so a server that cannot give one is
   * used directly: the client works against any reachable node, whose topology may also name internal addresses it cannot reach.
   * A failover goes through {@link #reloadClusterConfiguration()} instead, where a failure must be reported, not absorbed.
   */
  void requestClusterConfiguration() {
    final JSONObject response;
    try {
      response = fetchClusterConfiguration(new Pair<>(currentServer, currentPort));
      publishAdvertisedPorts(response);
    } catch (final SecurityException e) {
      throw e;
    } catch (final Exception e) {
      if (e instanceof InterruptedException)
        Thread.currentThread().interrupt();
      LogManager.instance()
          .log(this, Level.WARNING, "Unable to fetch cluster configuration from %s:%d, using direct connection (%s)",
              null, currentServer, currentPort, describeFailure(e));
      publishDirectConnection();
      // A REFRESH THAT FAILED MUST NOT LEAVE THE PORTS OF THE PREVIOUS ANSWER BEHIND
      advertisedPorts = Map.of();
      return;
    }

    try {
      if (response.has("ha"))
        publishTopology(parseTopology(response.getJSONObject("ha")));
      else
        publishDirectConnection();
    } catch (final Exception e) {
      // Cluster configuration response was malformed or contained unresolvable addresses.
      // Fall back to direct connection.
      LogManager.instance()
          .log(this, Level.WARNING, "Unable to parse cluster configuration, using direct connection (%s)",
              null, describeFailure(e));
      publishDirectConnection();
    }
  }

  /**
   * Refreshes the topology from one server and fails if it cannot give one. Nothing is published until the whole answer has been
   * read, so whatever goes wrong leaves the client with what it knew (issue #11304).
   */
  private void refreshClusterConfiguration(final Pair<String, Integer> server) throws Exception {
    final JSONObject response = fetchClusterConfiguration(server);

    if (response.has("ha")) {
      final ClusterTopology topology = parseTopology(response.getJSONObject("ha"));
      publishAdvertisedPorts(response);
      publishTopology(topology);
    } else if (server.equals(new Pair<>(originalServer, originalPort))) {
      publishAdvertisedPorts(response);
      publishDirectConnection();
    } else
      // A node that is not in the cluster, or not yet, cannot speak for it: this is not a standalone server the client was given
      throw new RemoteException("Server " + server.getFirst() + ":" + server.getSecond() + " answered without a cluster configuration");
  }

  private JSONObject fetchClusterConfiguration(final Pair<String, Integer> server) throws Exception {
    final HttpRequest request = createRequestBuilder("GET", buildUrl(server.getFirst(), server.getSecond(), "server?mode=cluster"))
        .GET()
        .build();

    final HttpResponse<String> httpResponse = sendWithWatchdog(request);

    if (httpResponse.statusCode() != 200) {
      final Exception detail = manageException(httpResponse, "cluster configuration");
      if (detail instanceof SecurityException)
        throw detail;
      throw new RemoteException("Error on requesting cluster configuration", detail);
    }

    final JSONObject response = new JSONObject(httpResponse.body());

    LogManager.instance().log(this, Level.FINE, "Configuring remote database: %s", null, response);

    return response;
  }

  private ClusterTopology parseTopology(final JSONObject ha) {
    final String cfgLeaderServer = (String) ha.get("leaderAddress");

    final String[] leaderServerParts = HostUtil.parseHostAddress(cfgLeaderServer, HostUtil.HA_DEFAULT_PORT);

    final Pair<String, Integer> leader = new Pair<>(leaderServerParts[0], Integer.parseInt(leaderServerParts[1]));

    final String cfgReplicaServers = (String) ha.get("replicaAddresses");

    // PARSE SERVER LISTS INTO A FRESH LIST, THEN PUBLISH IT ATOMICALLY (SEE publishReplicaServerList).
    // Never mutate the live list in place: a concurrent getNextReplicaAddress() could observe a
    // non-empty size and then read past the end after a clear() (issue #4579).
    final List<Pair<String, Integer>> newReplicaServerList = new ArrayList<>();

    if (cfgReplicaServers != null && !cfgReplicaServers.isEmpty()) {
      final String[] serverEntries = cfgReplicaServers.split(",");
      for (final String serverEntry : serverEntries) {
        try {
          final String[] serverParts = HostUtil.parseHostAddress(serverEntry, HostUtil.CLIENT_DEFAULT_PORT);
          final String sHost = serverParts[0];
          final int sPort = Integer.parseInt(serverParts[1]);

          newReplicaServerList.add(new Pair(sHost, sPort));
        } catch (Exception e) {
          LogManager.instance().log(this, Level.SEVERE, "Invalid replica server address '%s'", null, serverEntry);
        }
      }
    }

    return new ClusterTopology(leader, newReplicaServerList);
  }

  private void publishTopology(final ClusterTopology topology) {
    leaderServer = topology.leader();
    publishReplicaServerList(topology.replicas());

    LogManager.instance()
        .log(this, Level.FINE, "Remote Database configured with leader=%s and replicas=%s strategy=%s",
            leaderServer, replicaServerList, connectionStrategy);
  }

  private void publishDirectConnection() {
    leaderServer = new Pair<>(originalServer, originalPort);
    publishReplicaServerList(new ArrayList<>());
  }

  /** What to say about a failure in a log line: a refused connection, for one, carries no message of its own. */
  static String describeFailure(final Exception e) {
    return e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
  }

  /**
   * The client-side settings this component was built with, for the layers on top of it (such as the remote
   * {@code ArcadeGraph}) that resolve their own client settings from the same place.
   */
  public ContextConfiguration getClientConfiguration() {
    return configuration;
  }

  /**
   * The port the server advertised for {@code service} (issue #8578), or 0 when it advertised none - an older server,
   * a plugin that is not running, or a cluster configuration that could not be fetched. The plugins' listeners are not
   * the HTTP port this client was pointed at, so a client that needs one asks here instead of assuming a default.
   */
  public int getAdvertisedPort(final String service) {
    final Integer port = advertisedPorts.get(service);
    return port != null ? port : 0;
  }

  private void publishAdvertisedPorts(final JSONObject response) {
    final Map<String, Integer> ports = new HashMap<>();
    final JSONObject json = response.getJSONObject("ports", null);
    if (json != null)
      for (final String service : json.keySet()) {
        // A MALFORMED ENTRY IS SKIPPED: IT MUST NOT FAIL THE TOPOLOGY THE SAME ANSWER CARRIES
        final Object value = json.get(service);
        if (value instanceof Number number && number.longValue() > 0 && number.longValue() <= 65535)
          ports.put(service, number.intValue());
      }
    this.advertisedPorts = ports.isEmpty() ? Map.of() : Map.copyOf(ports);
  }

  /**
   * Atomically replaces the replica server list with a freshly built one and resets the round-robin cursor.
   * The list reference is volatile, so readers (e.g. {@link #getNextReplicaAddress}) that snapshot it observe
   * either the complete old list or the complete new one, never an intermediate cleared state (issue #4579).
   */
  private void publishReplicaServerList(final List<Pair<String, Integer>> newList) {
    this.replicaServerList = newList;
    this.currentReplicaServerIndex = -1;
  }

  private Pair<String, Integer> getNextReplicaAddress() {
    // Snapshot the reference once: a concurrent publishReplicaServerList() may swap it at any time, but the
    // local snapshot is stable for the size check and the get() below, so it can never go out of bounds.
    final List<Pair<String, Integer>> snapshot = replicaServerList;
    final int size = snapshot.size();
    if (size == 0)
      return leaderServer;

    int index = currentReplicaServerIndex + 1;
    if (index < 0 || index >= size)
      index = 0;
    currentReplicaServerIndex = index;

    return snapshot.get(index);
  }

  /**
   * Finds a server able to give the topology, asking the known replicas first, then the old leader, then the address the client was
   * given, which is the way back in when the topology names addresses this client cannot reach. A failed refresh changes nothing the
   * client routes by: a candidate is only probed, and {@link #currentServer} moves once one has answered, so that calls running
   * meanwhile are not sent to a server that may take a whole timeout to prove dead.
   *
   * @return {@code false} if no known server could answer, in which case the leader and the replica list are the ones it started with
   */
  boolean reloadClusterConfiguration() {
    // ASK REPLICA FIRST, FROM A COPY: a refresh below swaps the live list, and a concurrent reload may too (issue #4579)
    final List<Pair<String, Integer>> candidates = new ArrayList<>(replicaServerList);

    final Pair<String, Integer> oldLeader = leaderServer;
    if (oldLeader != null && !candidates.contains(oldLeader))
      candidates.add(oldLeader);

    final Pair<String, Integer> original = new Pair<>(originalServer, originalPort);
    if (!candidates.contains(original))
      candidates.add(original);

    for (final Pair<String, Integer> candidate : candidates) {
      try {
        refreshClusterConfiguration(candidate);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RemoteException("Request interrupted", e);
      } catch (final Exception e) {
        LogManager.instance()
            .log(this, Level.WARNING, "Unable to fetch cluster configuration from %s:%d, trying the next known server (%s)", null,
                candidate.getFirst(), candidate.getSecond(), describeFailure(e));
        continue;
      }

      currentServer = candidate.getFirst();
      currentPort = candidate.getSecond();
      lastConfigurationSource = candidate;
      return true;
    }

    lastConfigurationSource = null;
    // A REFRESH THAT FAILED MUST NOT LEAVE THE PORTS OF THE PREVIOUS ANSWER BEHIND
    advertisedPorts = Map.of();
    return false;
  }

  /**
   * A database name as one segment of a URL path: a space, a quote or a '#', '?' or ';' inside a name the server accepts
   * would otherwise end the path early or make the request URI invalid. A space is written as {@code %20}: the '+' that
   * {@link URLEncoder} writes for it means a space in a query string only, in a path the server reads it as a plus sign.
   * No name gives no segment, which leaves the answer to the server as before.
   * <p>
   * Public because the server writes a database name into the URLs it dials on a peer with this same encoding (issue #15630).
   */
  public static String pathSegment(final String name) {
    if (name == null)
      return null;
    return URLEncoder.encode(name, StandardCharsets.UTF_8).replace("+", "%20");
  }

  // Routing for raw httpClient.send() callers (RemoteDatabase.begin/commit/rollback).
  // Regular query/command traffic flows through httpCommand() - any transaction pin
  // routing change must update both paths.
  protected String getUrl(final String command) {
    final Pair<String, Integer> pin = getStickyPin();
    final String host = pin != null ? pin.getFirst() : currentServer;
    final int port = pin != null ? pin.getSecond() : currentPort;
    return buildUrl(host, port, command);
  }

  private String buildUrl(final String host, final int port, final String command) {
    return protocol + "://" + host + ":" + port + "/api/v" + apiVersion + "/" + command;
  }

  String getRequestPayload(final JSONObject jsonRequest) {
    return jsonRequest.toString();
  }

  /**
   * Maps a failed HTTP response onto the ArcadeDB exception it stands for. Kept in terms of the status code and
   * the body rather than the {@link HttpResponse} itself so the streaming path - whose response body arrives as
   * an {@link java.io.InputStream} - can reach the same mapping instead of growing a second, divergent one.
   */
  protected Exception manageException(final HttpResponse<String> response, final String operation) {
    final Exception exception = manageException(response.statusCode(), response.body(), operation);

    // A REFUSAL THAT SAYS HOW LONG TO WAIT CARRIES IT TO THE RETRY LOOP, WHATEVER TYPE IT WAS REBUILT AS (ISSUE #8617). THE
    // HEADER WINS OVER THE BODY: IT IS THE STANDARD CARRIER, AND THE ONLY ONE A PROXY IN FRONT OF THE SERVER SETS
    final HttpHeaders headers = response.headers();
    if (exception instanceof NeedRetryException retryable && headers != null) {
      final long retryAfterMs = retryAfterMs(headers.firstValue(RETRY_AFTER_HEADER).orElse(null), System.currentTimeMillis());
      if (retryAfterMs > 0)
        retryable.setRetryAfterMs(retryAfterMs);
    }
    return exception;
  }

  /**
   * The wait a {@code Retry-After} value asks for, in milliseconds, or 0 when there is none or it cannot be read (issue
   * #8617). Both forms of RFC 9110 are accepted: delay-seconds, which ArcadeDB sends, and an HTTP-date, which a proxy or
   * a load balancer in front of it may send instead. A date already past asks for no wait.
   */
  static long retryAfterMs(final String value, final long nowMs) {
    if (value == null)
      return 0L;

    final String trimmed = value.trim();
    if (trimmed.isEmpty())
      return 0L;

    if (Character.isDigit(trimmed.charAt(0))) {
      try {
        final long seconds = Long.parseLong(trimmed);
        return seconds > Long.MAX_VALUE / 1_000L ? Long.MAX_VALUE : seconds * 1_000L;
      } catch (final NumberFormatException e) {
        return unreadableRetryAfter(trimmed);
      }
    }

    try {
      return Math.max(0L, ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant().toEpochMilli() - nowMs);
    } catch (final DateTimeParseException e) {
      return unreadableRetryAfter(trimmed);
    }
  }

  /** A hint neither form of RFC 9110 can read is ignored, and said so for whoever is diagnosing the proxy that sent it. */
  private static long unreadableRetryAfter(final String value) {
    LogManager.instance().log(RemoteHttpComponent.class, Level.FINE, "Ignoring unreadable Retry-After value '%s'", null, value);
    return 0L;
  }

  /**
   * The part of a server's {@code Retry-After} the client honors: all of it up to {@link
   * GlobalConfiguration#NETWORK_RETRY_AFTER_MAX_WAIT}, so a misbehaving server cannot park the client, and none of it
   * when that cap is 0 (issue #8617).
   */
  private long boundedRetryAfterMs(final Exception exception) {
    if (!(exception instanceof NeedRetryException retryable) || retryable.getRetryAfterMs() <= 0)
      return 0L;
    return Math.min(retryable.getRetryAfterMs(),
        Math.max(0L, configuration.getValueAsLong(GlobalConfiguration.NETWORK_RETRY_AFTER_MAX_WAIT)));
  }

  /**
   * The pause a server's {@code Retry-After} asks for before the next attempt: the {@link #boundedRetryAfterMs bounded}
   * hint plus a random spread of up to a tenth of it, or 0 when there is none. A node answers every client it refuses
   * with the same hint, so without the spread they would all come back at the same instant and be refused together
   * again - the synchronised re-entry the full jitter of {@code RetryBackoff} exists to break (issue #8617).
   */
  long retryAfterPauseMs(final Exception exception) {
    final long bounded = boundedRetryAfterMs(exception);
    return bounded <= 0 ? 0L : bounded + ThreadLocalRandom.current().nextLong(bounded / 10 + 1);
  }

  /**
   * Maps the in-band {@code error} line of a streamed query onto the exception the buffered encoding raises for the
   * same failure (issue #8874). Since #8235 the line carries the {@code status}, {@code exception} and
   * {@code exceptionArgs} the buffered body would have, so it goes through the same {@link #manageException} mapping
   * rather than a second one that could drift from it; {@code message} plays the role of the buffered {@code detail}.
   *
   * @return the typed exception, or null when the line does not name one the mapping recognizes: a server that
   * predates #8235 (no {@code status}, no {@code exception}), an exception type this client has no class for, or
   * arguments too malformed to rebuild it from. The caller then raises its generic {@link RemoteException}, so the
   * message an existing caller reads does not change for a failure that gains no type.
   */
  RuntimeException manageStreamedError(final JSONObject error, final String operation) {
    final String exception = error.getString("exception", null);
    final int status = error.getInt("status", 0);
    if (exception == null && status == 0)
      return null;

    final JSONObject body = new JSONObject().put("detail", error.getString("message", "unknown error"));
    if (exception != null)
      body.put("exception", exception);
    final String exceptionArgs = error.getString("exceptionArgs", null);
    if (exceptionArgs != null)
      body.put("exceptionArgs", exceptionArgs);

    final Exception mapped;
    try {
      mapped = manageException(status, body.toString(), operation);
    } catch (final RuntimeException e) {
      // The mapping tolerates malformed arguments itself (a DuplicatedKeyException without its three parts falls back to
      // the generic mapping, issue #9473), so this guards against a mapping bug: reporting the failure matters more than
      // typing it, so nothing the mapping throws may escape hasNext(). Logged at WARNING: a line the mapping cannot read
      // is a server/client contract mismatch (or a mapping bug) someone should see
      LogManager.instance()
          .log(this, Level.WARNING, "Cannot rebuild the typed exception of the streamed error line %s", e, error);
      return null;
    }

    // The generic RemoteException is the mapping saying "no type": the caller's own message says the same, the way
    // it always has
    if (!(mapped instanceof final RuntimeException runtime) || mapped.getClass() == RemoteException.class)
      return null;
    return runtime;
  }

  protected Exception manageException(final int statusCode, final String responseBody, final String operation) {
    String detail = null;
    String reason = null;
    String exception = null;
    String exceptionArgs = null;
    // A bounded excerpt of a body that is not JSON, null when the body was JSON or empty (issue #11387)
    String unparsedBody = null;
    final String responsePayload = responseBody;

    try {
      if (responsePayload != null && !responsePayload.isEmpty()) {
        final JSONObject jsonResponse = new JSONObject(responsePayload);
        reason = jsonResponse.has("error") ? jsonResponse.getString("error") : null;
        detail = jsonResponse.has("detail") ? jsonResponse.getString("detail") : null;
        exception = jsonResponse.has("exception") ? jsonResponse.getString("exception") : null;
        exceptionArgs = jsonResponse.has("exceptionArgs") ? jsonResponse.getString("exceptionArgs") : null;
      }
    } catch (final Exception e) {
      // A BODY THAT IS NOT JSON (ISSUE #11387) IS NOT ONE OF THE SERVER'S OWN ANSWERS BUT A HOP'S IN FRONT OF IT: AN INGRESS, A LOAD
      // BALANCER OR A SIDECAR ANSWERING A 502/503/504 WITH AN HTML OR PLAIN-TEXT PAGE. THE PARSER'S EXCEPTION USED TO BE RETURNED
      // HERE, WHICH LOST THE STATUS CODE AND SKIPPED THE 503 -> NeedRetryException CONTRACT BELOW. NOTHING IN THE BODY IS USED: THE
      // MAPPING FALLS THROUGH ON THE STATUS CODE ALONE, AND THE EXCEPTION CARRIES A BOUNDED EXCERPT OF THE BODY FOR DIAGNOSIS
      reason = null;
      detail = null;
      exception = null;
      exceptionArgs = null;
      unparsedBody = bodyExcerpt(responsePayload);
      LogManager.instance()
          .log(this, Level.FINE, "Error answer to '%s' is not JSON (httpErrorCode=%d body=%s): %s", null, operation, statusCode,
              unparsedBody, e.getClass().getSimpleName());
    }

    if (exception != null) {
      if (detail == null)
        detail = "Unknown";

      // A MISSING RECORD, WITH THE RID ITS MESSAGE NAMES (e.g. "Record #12:7 not found", null WHEN IT NAMES NONE OR A MALFORMED
      // ONE, ISSUE #4551), A MISSING EDGE ENDPOINT AS ITS OWN TYPE (ISSUE #11045), AND A TAKEN SCHEMA OBJECT NAME (ISSUE #10153)
      // WITH THE KIND OF OBJECT THAT HOLDS IT IN exceptionArgs. READ IN ONE PLACE, WHICH A FOLLOWER REBUILDING ITS LEADER'S
      // ANSWER SHARES (ISSUE #12931)
      final RuntimeException withArguments = RemoteExceptionRebuilder.rebuildWithArguments(exception, exceptionArgs, detail);
      if (withArguments != null)
        return withArguments;

      if (exception.equals(ServerIsNotTheLeaderException.class.getName())) {
        // The leader-address hint travels in its own field (exceptionArgs); it is not parsed out of the
        // human-readable detail. Keep the detail message intact so a period in it no longer truncates the
        // text, and preserve the leader address so the client retains the hint to the current leader.
        return new ServerIsNotTheLeaderException(detail, exceptionArgs);
      } else if (exception.equals(DatabaseNotFoundException.class.getName())) {
        // THE NAME IS NO DATABASE OF THE SERVER (ISSUE #10872): PERMANENT, NOTHING TO RETRY
        return new DatabaseNotFoundException(detail);
      } else if (exception.equals(DatabaseNotAvailableException.class.getName())) {
        // THE DATABASE EXISTS AND AN OPERATOR OR THE CLUSTER HOLDS IT (ISSUE #10872), SENT WITH 503: REBUILT AS ITS OWN TYPE AND
        // REASON RATHER THAN AS THE NeedRetryException AN UNTYPED 503 BECOMES, SO NO RETRY LOOP SPINS ON A DATABASE CLOSED ON PURPOSE
        return new DatabaseNotAvailableException(detail, DatabaseNotAvailableException.Reason.fromName(exceptionArgs));
      } else if (exception.equals(QuorumNotReachedException.class.getName())) {
        return new QuorumNotReachedException(detail);
      } else if (exception.equals(DuplicatedKeyException.class.getName())
          && DuplicatedKeyException.fromExceptionArgs(exceptionArgs) instanceof final DuplicatedKeyException duplicatedKey) {
        // Missing or malformed exceptionArgs (fewer than three parts, a last part that is not a RID) fall through to the
        // generic mapping below: the caller still gets the server's failure, just untyped, instead of an
        // ArrayIndexOutOfBoundsException out of this method (issue #9473)
        return duplicatedKey;
      } else if (exception.equals(ConcurrentModificationException.class.getName())) {
        return new ConcurrentModificationException(detail);
      } else if (exception.equals(TransactionException.class.getName())) {
        return new TransactionException(detail);
      } else if (exception.equals(TransactionCommittedRemotelyException.class.getName())
          || "com.arcadedb.server.ha.raft.MajorityCommittedAllFailedException".equals(exception)) {
        // THE SERVER ANSWERS THESE 409: THE TRANSACTION IS COMMITTED CLUSTER-WIDE, SO IT MUST NOT BE RETRIED. REBUILT AS THE
        // TYPED 'DO NOT RETRY' EXCEPTION INSTEAD OF AN UNTYPED RemoteException, SO A CALLER CAN TELL A WRITE THAT LANDED
        // FROM ONE THAT FAILED. THE HA SUBCLASS (ALL QUORUM MISSED AFTER THE MAJORITY COMMITTED, ISSUE #8481) LIVES IN A
        // SERVER MODULE THIS CLIENT DOES NOT DEPEND ON, SO ITS NAME IS MATCHED AS A STRING
        return new TransactionCommittedRemotelyException(detail);
      } else if ("com.arcadedb.server.http.HttpSessionException".equals(exception)) {
        // SERVER-SIDE SUBCLASS OF TransactionException: THE WIRE CARRIES ONLY THE CLASS NAME, SO THE
        // SUBCLASS RELATIONSHIP MUST BE RESTORED EXPLICITLY HERE
        return new TransactionException(detail);
      } else if (exception.equals(TimeoutException.class.getName())) {
        return new TimeoutException(detail);
      } else if (exception.equals(QueryTerminatedException.class.getName())) {
        // STOPPED ON REQUEST (issue #9689): ITS OWN TYPE, SO NO RETRY LOOP MISTAKES IT FOR A FAILURE WORTH REPEATING
        return new QueryTerminatedException(detail);
      } else if (exception.equals(SchemaException.class.getName())) {
        return new SchemaException(detail);
      } else if (exception.equals(RecordVetoedException.class.getName())) {
        // A LISTENER REFUSED THE WRITE (ISSUES #10085, #10161): ITS OWN TYPE, SO A CALLER CAN TELL A REFUSAL FROM A FAULT
        return new RecordVetoedException(detail);
      } else if (exception.equals(ValidationException.class.getName())) {
        // WITH THE CONSTRAINT IT VIOLATES IN exceptionArgs (ISSUE #11314), NULL FROM A SERVER THAT DOES NOT SEND IT
        return new ValidationException(ValidationException.Kind.fromName(exceptionArgs), detail);
      } else if (exception.equals(NoSuchElementException.class.getName())) {
        return new NoSuchElementException(detail);
      } else if (exception.equals(SecurityException.class.getName())) {
        return new SecurityException(detail);
      } else if ("com.arcadedb.server.security.ServerSecurityException".equals(exception)) {
        return new SecurityException(detail);
      } else if (USER_ALREADY_EXISTS_EXCEPTION.equals(exception) || DATABASE_ALREADY_EXISTS_EXCEPTION.equals(exception)
          || TOKEN_ALREADY_EXISTS_EXCEPTION.equals(exception)) {
        return new RemoteAlreadyExistsException(detail);
      } else if (exception.equals(ConnectException.class.getName())) {
        return new NeedRetryException(detail);
      } else if ("com.arcadedb.server.ha.ReplicationException".equals(exception)) {
        return new NeedRetryException(detail);
      } else if (exception.equals(NeedRetryException.class.getName())) {
        return new NeedRetryException(detail);
      } else if (RETRY_LATER_EXCEPTION.equals(exception)) {
        // A NODE REFUSED THE REQUEST BEFORE RUNNING IT AND SAID HOW LONG TO WAIT, IN exceptionArgs AS WELL AS IN THE
        // Retry-After HEADER, SO THE BACK-OFF SURVIVES A HOP THAT DROPS THE HEADER (ISSUES #8355, #8617)
        final NeedRetryException retryLater = new RefusedBeforeRunningException(detail);
        retryLater.setRetryAfterMs(retryAfterMs(exceptionArgs, System.currentTimeMillis()));
        return retryLater;
      }

      // ANY OTHER ARCADEDB EXCEPTION THIS CLIENT HAS A CLASS FOR, REBUILT BY ITS NAME (ISSUE #11045): THE COMMAND FAMILY
      // (CommandSQLParsingException, CommandExecutionException, ...) USED TO COME BACK AS AN UNTYPED RemoteException. A 503 KEEPS
      // ITS STATUS-CODE CONTRACT BELOW: A TYPE REBUILT FROM IT HAS TO BE RETRYABLE TOO, OR IT COMES BACK AS A NeedRetryException
      final RuntimeException rebuilt = RemoteExceptionRebuilder.rebuild(exception, detail);
      if (rebuilt != null && (statusCode != 503 || rebuilt instanceof NeedRetryException))
        return rebuilt;

      if (statusCode == 503)
        // An unrecognised exception type (e.g. added by a newer server) delivered with 503 is still
        // retry-worthy by the status-code contract below.
        return new NeedRetryException(detail);

      // A type this client cannot rebuild (a class of a newer server, or of a plugin) is still an ArcadeDBException, as
      // RemoteException is one. The server's own sentence leads, as in the untyped arm below (issue #7716)
      return new RemoteException(
          "Error on executing remote command '" + operation + "': " + detail + " (httpErrorCode=" + statusCode + " exception="
              + exception + ")");
    }

    // No typed exception in the payload. The server reserves 503 for deflections it wants the client to
    // come back from - a snapshot being installed, a node that has not caught up - and those are emitted
    // before any handler runs, so the status code is the only signal available. Classify on it so they
    // stay retryable instead of surfacing as a hard failure. Retrying is safe because the request is
    // refused before execution and nothing was committed; responses that must NOT be retried use 409
    // (TransactionCommittedRemotely, DuplicatedKey) precisely so 503 can carry this meaning.
    // Typed 503s are deliberately NOT handled here: they are dispatched above so a caller still sees the
    // specific type (QuorumNotReachedException in particular, which the server sends with 503).
    if (statusCode == 503) {
      final String message = detail != null && !detail.isEmpty() ? detail :
          reason != null ? reason : "Server temporarily unavailable, please retry";
      // A PAGE THE SERVER DID NOT WRITE DOES NOT CARRY ITS "REFUSED BEFORE RUNNING" GUARANTEE: ITS OWN TYPE, SO A WRITE IS NOT
      // REPLAYED ON IT (ISSUE #11387)
      return unparsedBody != null ?
          new RemoteIntermediaryRefusalException(message + " (httpErrorCode=503 body=" + unparsedBody + ")") :
          new NeedRetryException(message);
    }

    final String httpErrorDescription = statusCode == 400 ? "Bad Request" :
        statusCode == 404 ? "Not Found" :
            statusCode == 500 ? "Internal Server Error" :
                "HTTP Error";

    // TEMPORARY FIX FOR AN ISSUE WITH THE CLIENT/SERVER COMMUNICATION WHERE THE PAYLOAD ARRIVES AS EMPTY
    if (statusCode == 400 && "Bad Request".equals(httpErrorDescription) && "Command text is null".equals(reason)) {
      // RETRY
      return new RemoteException("Empty payload received");
    }

    // The server's own sentence FIRST, then the envelope (issue #7716). A refusal the server was careful to
    // word - which tag did not resolve, which projection member names nothing - used to sit in the middle of a
    // diagnostic envelope, so an application logging getMessage() led with "Error on executing remote command"
    // and a caller reading a truncated log line never reached the reason. The envelope is kept: the status code
    // and the absence of a typed exception are what tell a maintainer this arm was the one taken.
    // Whichever of the two the server actually filled in - the TimeSeries endpoints answer 'error', the generic
    // mapper answers 'detail' - promoted to the front of the message.
    final String explanation = reason != null && !reason.isEmpty() ? reason : detail;
    final boolean promoted = explanation != null && !explanation.isEmpty();
    // The envelope then carries only what the leading sentence did NOT already say. Repeating the promoted text
    // verbatim under 'reason=' stated the same diagnosis twice in one message, which is exactly the readability
    // this was meant to buy back.
    //
    // A server that filled in BOTH fields with the same text therefore drops both, leaving the sentence alone.
    // That is deliberate and not a case falling through the cracks: printing "reason=X detail=X" after having
    // already said X states it three times. The fields are dropped only when they ADD nothing - a detail that
    // differs from the promoted reason by so much as a character is still printed.
    final StringBuilder envelope = new StringBuilder(" (httpErrorCode=").append(statusCode)
        .append(" httpErrorDescription=").append(httpErrorDescription);
    // A field the server did not fill in is omitted rather than printed as "reason=null" or a bare "reason=":
    // the envelope exists to say what the server answered, and neither a literal null nor an empty value says
    // anything the absence of a typed exception had not already said.
    if (reason != null && !reason.isEmpty() && !reason.equals(explanation))
      envelope.append(" reason=").append(reason);
    if (detail != null && !detail.isEmpty() && !detail.equals(explanation))
      envelope.append(" detail=").append(detail);
    envelope.append(" exception=").append(exception);
    if (unparsedBody != null)
      envelope.append(" body=").append(unparsedBody);
    envelope.append(')');

    return new RemoteException(
        "Error on executing remote command '" + operation + "'" + (promoted ? ": " + explanation : "") + envelope);
  }

  /**
   * The first {@link #NON_JSON_BODY_EXCERPT_MAX} characters of an error body that is not JSON, with its whitespace collapsed so
   * a multi-line HTML page stays on one line of the message and the log (issue #11387). It goes into the exception message,
   * so an application that shows that message to its own users shows this text too: a proxy's page can name internal hosts
   * or request ids.
   */
  static String bodyExcerpt(final String body) {
    if (body == null)
      return "";
    final int length = body.length();
    final StringBuilder excerpt = new StringBuilder(Math.min(length, NON_JSON_BODY_EXCERPT_MAX) + 3);
    boolean pendingSpace = false;
    for (int i = 0; i < length; i++) {
      final char c = body.charAt(i);
      if (Character.isWhitespace(c) || Character.isISOControl(c)) {
        pendingSpace = excerpt.length() > 0;
        continue;
      }
      if (pendingSpace) {
        excerpt.append(' ');
        pendingSpace = false;
      }
      if (excerpt.length() >= NON_JSON_BODY_EXCERPT_MAX)
        return excerpt.append("...").toString();
      excerpt.append(c);
    }
    return excerpt.toString();
  }

  /** A cluster configuration read in full: only this, never a part of it, is published. */
  private record ClusterTopology(Pair<String, Integer> leader, List<Pair<String, Integer>> replicas) {
  }
}
