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
package com.arcadedb.server.http;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.SocketFactory;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerException;
import com.arcadedb.server.ServerPlugin;
import com.arcadedb.server.http.handler.BackupArchiveHandler;
import com.arcadedb.server.http.handler.DeleteApiTokenHandler;
import com.arcadedb.server.http.handler.DeleteGroupHandler;
import com.arcadedb.server.http.handler.DeleteUserHandler;
import com.arcadedb.server.http.handler.GetApiDocsHandler;
import com.arcadedb.server.http.handler.GetSecurityExportHandler;
import com.arcadedb.server.http.handler.NotFoundRouteHandler;
import com.arcadedb.server.http.handler.GetApiTokensHandler;
import com.arcadedb.server.http.handler.GetDatabasesHandler;
import com.arcadedb.server.http.handler.GetGroupsHandler;
import com.arcadedb.server.http.handler.GetUsersHandler;
import com.arcadedb.server.http.handler.LeaderCommandForwarder;
import com.arcadedb.server.http.handler.GetDynamicContentHandler;
import com.arcadedb.server.http.handler.GetExistsDatabaseHandler;
import com.arcadedb.server.http.handler.GetHealthHandler;
import com.arcadedb.server.http.handler.GetOpenApiHandler;
import com.arcadedb.server.http.handler.GetProgressHandler;
import com.arcadedb.server.http.handler.GetQueryHandler;
import com.arcadedb.server.http.handler.GetReadyHandler;
import com.arcadedb.server.http.handler.GetServerHandler;
import com.arcadedb.server.http.handler.GetSessionsHandler;
import com.arcadedb.server.http.handler.PostApiTokenHandler;
import com.arcadedb.server.http.handler.PostBatchHandler;
import com.arcadedb.server.http.handler.PostBeginHandler;
import com.arcadedb.server.http.handler.PostGroupHandler;
import com.arcadedb.server.http.handler.PostSecurityImportHandler;
import com.arcadedb.server.http.handler.PostUserHandler;
import com.arcadedb.server.http.handler.PostVectorFullTextSearchHandler;
import com.arcadedb.server.http.handler.PostVectorHybridSearchHandler;
import com.arcadedb.server.http.handler.PostVectorSearchHandler;
import com.arcadedb.server.http.handler.PutUserHandler;
import com.arcadedb.server.http.handler.PostCommandHandler;
import com.arcadedb.server.http.handler.PostCommitHandler;
import com.arcadedb.server.http.handler.PostLoginHandler;
import com.arcadedb.server.http.handler.PostClusterAuthSessionHandler;
import com.arcadedb.server.http.handler.PostLogoutHandler;
import com.arcadedb.server.http.handler.PostQueryHandler;
import com.arcadedb.server.http.handler.PostRollbackHandler;
import com.arcadedb.server.http.handler.PostServerCommandHandler;
import com.arcadedb.server.http.handler.PostTimeSeriesQueryHandler;
import com.arcadedb.server.http.handler.PostTimeSeriesWriteHandler;
import com.arcadedb.server.http.handler.GetTimeSeriesLatestHandler;
import com.arcadedb.server.http.handler.GetPromQLQueryHandler;
import com.arcadedb.server.http.handler.GetPromQLQueryRangeHandler;
import com.arcadedb.server.http.handler.GetPromQLLabelsHandler;
import com.arcadedb.server.http.handler.GetPromQLLabelValuesHandler;
import com.arcadedb.server.http.handler.GetPromQLSeriesHandler;
import com.arcadedb.server.http.handler.GetGrafanaHealthHandler;
import com.arcadedb.server.http.handler.GetGrafanaMetadataHandler;
import com.arcadedb.server.http.handler.PostGrafanaQueryHandler;
import com.arcadedb.server.http.handler.PostPrometheusWriteHandler;
import com.arcadedb.server.http.handler.PostPrometheusReadHandler;
import com.arcadedb.server.http.ssl.SslUtils;
import com.arcadedb.server.http.ssl.TlsProtocol;
import com.arcadedb.server.http.ws.WebSocketConnectionHandler;
import com.arcadedb.server.http.ws.WebSocketEventBus;
import com.arcadedb.server.http.ws.insert.WebSocketInsertProtocol;
import com.arcadedb.server.http.ws.insert.WebSocketInsertSessionManager;
import com.arcadedb.server.ai.AiActivateHandler;
import com.arcadedb.server.ai.AiAnalyzeProfilerHandler;
import com.arcadedb.server.ai.AiChatHandler;
import com.arcadedb.server.ai.AiChatsHandler;
import com.arcadedb.server.ai.AiConfigHandler;
import com.arcadedb.server.ai.AiPortal;
import com.arcadedb.server.ai.ChatStorage;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.support.SupportHandler;
import com.arcadedb.utility.CodeUtils;
import io.undertow.Handlers;
import io.undertow.Undertow;
import io.undertow.UndertowOptions;
import io.undertow.server.HttpHandler;
import io.undertow.server.handlers.PathHandler;
import io.undertow.util.Headers;
import io.undertow.util.StatusCodes;
import org.xnio.Options;
import org.xnio.XnioWorker;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.net.BindException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.ServerSocket;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.cert.CertificateException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;

import static com.arcadedb.GlobalConfiguration.NETWORK_SSL_KEYSTORE;
import static com.arcadedb.GlobalConfiguration.NETWORK_SSL_KEYSTORE_PASSWORD;
import static com.arcadedb.GlobalConfiguration.NETWORK_SSL_TRUSTSTORE;
import static com.arcadedb.GlobalConfiguration.NETWORK_SSL_TRUSTSTORE_PASSWORD;
import static com.arcadedb.server.http.ssl.KeystoreType.JKS;
import static com.arcadedb.server.http.ssl.KeystoreType.PKCS12;
import static io.undertow.UndertowOptions.SHUTDOWN_TIMEOUT;

public class HttpServer implements ServerPlugin {
  private final    ArcadeDBServer         server;
  private final    HttpSessionManager     sessionManager;
  private final    HttpAuthSessionManager authSessionManager;
  private final    ClusterAuthSessionResolver clusterAuthSessionResolver;
  private final    LeaderCommandForwarder leaderCommandForwarder;
  private final    WebSocketEventBus      webSocketEventBus;
  private final    RequestOriginPolicy    requestOriginPolicy;
  private final    WebSocketInsertSessionManager  insertSessionManager;
  private final    WebSocketInsertProtocol        insertProtocol;
  private final    IdempotencyCache       idempotencyCache;
  private          ScheduledExecutorService idempotencyCleanupExecutor;
  // Kept so stopService() can release the HttpClient the /batch handler forwards to the leader on (issue #8024).
  // Built per startService() by setupRoutes(), like every other route handler, so there is one per start.
  private volatile PostBatchHandler         postBatchHandler;
  private          Undertow               undertow;
  // The XNIO threads the started Undertow accepts and serves connections on (issue #12552): an OutOfMemoryError can end
  // one and leave the port accepting connections nobody answers. Empty while not started.
  private volatile List<Thread>           listenerThreads = List.of();
  private volatile String                 listeningAddress;
  private          int                    httpPortListening;
  private          int                    httpsPortListening = -1;
  private volatile List<RouteRecordingRoutingHandler.RouteDescriptor> registeredRoutes = List.of();
  private volatile Map<RouteRecordingRoutingHandler.RouteDescriptor, HttpHandler> registeredRouteHandlers = Map.of();
  /**
   * Test-only: runs after the ports are probed and right before {@code Undertow.start()}, so a test can take a port in
   * the window between the two (issue #9479). Always {@code null} in production. It is JVM-wide: every server started
   * while it is set runs it, so a test that sets it relies on test classes running one at a time (the surefire setup
   * today) and must reset it when done.
   */
  static volatile Runnable beforeUndertowStart;

  public HttpServer(final ArcadeDBServer server) {
    this.server = server;
    this.requestOriginPolicy = new RequestOriginPolicy(server.getConfiguration());
    this.sessionManager = new HttpSessionManager(
        server.getConfiguration().getValueAsInteger(GlobalConfiguration.SERVER_HTTP_SESSION_EXPIRE_TIMEOUT) * 1_000L);
    this.authSessionManager = new HttpAuthSessionManager(
        server.getConfiguration().getValueAsLong(GlobalConfiguration.SERVER_HTTP_AUTH_SESSION_EXPIRE_TIMEOUT) * 1_000L,
        server.getConfiguration().getValueAsLong(GlobalConfiguration.SERVER_HTTP_AUTH_SESSION_ABSOLUTE_TIMEOUT) * 1_000L,
        server.getConfiguration().getValueAsInteger(GlobalConfiguration.SERVER_HTTP_AUTH_SESSION_MAX),
        server.getConfiguration().getValueAsInteger(GlobalConfiguration.SERVER_HTTP_AUTH_SESSION_MAX_PER_USER),
        server.getServerName());
    this.clusterAuthSessionResolver = new ClusterAuthSessionResolver(server, authSessionManager);
    this.leaderCommandForwarder = new LeaderCommandForwarder(this);
    this.webSocketEventBus = new WebSocketEventBus(this.server);
    // A /ws insert session holds a transaction between frames, so an abandoned one has to expire the way an
    // 'arcadedb-session-id' transaction does - on its own budget, because a bulk loader pauses between chunks
    // for reasons an HTTP command never does (issue #7382).
    this.insertSessionManager = new WebSocketInsertSessionManager(this.server, this.sessionManager,
        server.getConfiguration().getValueAsLong(GlobalConfiguration.SERVER_WS_INSERT_SESSION_EXPIRE_TIMEOUT) * 1_000L);
    this.insertProtocol = new WebSocketInsertProtocol(this.insertSessionManager, server.getConfiguration(), this.webSocketEventBus);
    final long ttlMs = server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_IDEMPOTENCY_CACHE_TTL_MS);
    final int maxEntries = server.getConfiguration().getValueAsInteger(GlobalConfiguration.HA_IDEMPOTENCY_CACHE_MAX_ENTRIES);
    final long maxBytes = server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_IDEMPOTENCY_CACHE_MAX_BYTES);
    final long maxBodyBytes = server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_IDEMPOTENCY_CACHE_MAX_BODY_BYTES);
    this.idempotencyCache = new IdempotencyCache(ttlMs, maxEntries, maxBytes, maxBodyBytes);
    this.idempotencyCleanupExecutor = Executors.newSingleThreadScheduledExecutor(
        r -> new Thread(r, "IdempotencyCache-cleanup"));
    this.idempotencyCleanupExecutor.scheduleAtFixedRate(idempotencyCache::cleanupExpired, 30, 30, TimeUnit.SECONDS);
  }

  /**
   * Releases everything this service owns, and releases ALL of it even when one step fails (issue #7985).
   * <p>
   * Every step is guarded individually, the way {@code ArcadeDBServer.stopInternal()} guards each service it
   * stops and the way {@code undertow.stop()} alone was guarded here. Without that, a throw from any step
   * skipped the ones after it - including {@code leaderCommandForwarder.close()}, which is last - and
   * {@code stopInternal()} calls this method inside {@code CodeUtils.executeIgnoringExceptions}, so the throw
   * did not even reach the caller: the server reported a clean stop while holding the forwarder's HTTP client,
   * its connection pool and its selector thread for the life of the JVM.
   * <p>
   * Order matters: both forward clients are released after {@code undertow.stop()}, so no new request can reach
   * them - the {@code /batch} handler's own client first (issue #8024), then the forwarder's client last, once
   * nothing is left that could ask it for a forward.
   * <p>
   * The guards log the throwable ({@code logException = true}) rather than the message alone, because this
   * catch is now the last one a failure here meets: before, a throw propagated to {@code stopInternal()}, and
   * a reader at least saw "Error on stopping HTTP service" with something to chase. {@code undertow.stop()}
   * keeps its original silence - it was the one step already guarded, with a bare {@code // IGNORE IT}, and
   * making an already-tolerated shutdown failure start logging at SEVERE is a separate decision from stopping
   * it skipping the steps below.
   */
  @Override
  public void stopService() {
    CodeUtils.executeIgnoringExceptions(webSocketEventBus::stop, "Error on stopping the WebSocket event bus", true);
    CodeUtils.executeIgnoringExceptions(insertSessionManager::close, "Error on closing the WebSocket insert sessions",
        true);

    if (idempotencyCleanupExecutor != null) {
      CodeUtils.executeIgnoringExceptions(idempotencyCleanupExecutor::shutdown,
          "Error on stopping the idempotency cache cleanup", true);
      idempotencyCleanupExecutor = null;
    }

    // Before the stop, which ends these threads on purpose
    listenerThreads = List.of();
    if (undertow != null)
      CodeUtils.executeIgnoringExceptions(undertow::stop);

    CodeUtils.executeIgnoringExceptions(sessionManager::close, "Error on closing the HTTP sessions", true);
    CodeUtils.executeIgnoringExceptions(authSessionManager::close, "Error on closing the HTTP auth sessions", true);
    final PostBatchHandler batchHandler = postBatchHandler;
    if (batchHandler != null) {
      CodeUtils.executeIgnoringExceptions(batchHandler::close, "Error on releasing the batch handler's HTTP client", true);
      postBatchHandler = null;
    }
    CodeUtils.executeIgnoringExceptions(leaderCommandForwarder::close,
        "Error on releasing the leader command forwarder's HTTP client", true);
  }

  @Override
  public void startService() {
    final ContextConfiguration configuration = server.getConfiguration();
    final String host = configuration.getValueAsString(GlobalConfiguration.SERVER_HTTP_INCOMING_HOST);
    final int[] httpPortRange = extractPortRange(configuration.getValue(GlobalConfiguration.SERVER_HTTP_INCOMING_PORT));
    final int[] httpsPortRange = getHttpsPortRange(configuration);

    LogManager.instance().log(this, Level.INFO, "- Starting HTTP Server (host=%s port=%s httpsPort=%s)...",
        host, //
        Arrays.toString(httpPortRange), //
        httpsPortRange != null ? Arrays.toString(httpsPortRange) : "-");

    final PathHandler routes = setupRoutes();
    // Every local address the host name resolves to, not only the first one: see resolveListenHosts() (issue #8692)
    final List<String> listenHosts = resolveListenHosts(host);

    final boolean useSSL = configuration.getValueAsBoolean(GlobalConfiguration.NETWORK_USE_SSL);
    int httpsPortListening = httpsPortRange != null ? httpsPortRange[0] : 0;
    // Undertow.start() binds its listeners in order and, when a later one fails, the whole attempt is lost and the retry
    // below moves the HTTP port on too, although it was free. So whenever more than one listener is about to be bound
    // (several addresses, or HTTP + HTTPS) every port is probed first, and a taken HTTPS port advances through ITS OWN
    // range while the HTTP port stays (issue #9225).
    final boolean probeHttps = useSSL && httpsPortListening > 0;
    final boolean probe = listenHosts.size() > 1 || probeHttps;

    httpPortListening = httpPortRange[0];
    while (httpPortListening <= httpPortRange[1]) {
      if (probe) {
        final String httpConflict = portConflict(listenHosts, httpPortListening);
        if (httpConflict != null) {
          LogManager.instance().log(this, Level.WARNING, "- HTTP Port %s skipped, '%s' cannot listen on every address: %s",
              httpPortListening, host, httpConflict);
          ++httpPortListening;
          continue;
        }
        if (probeHttps) {
          final String httpsConflict = portConflict(listenHosts, httpsPortListening);
          if (httpsConflict != null) {
            LogManager.instance().log(this, Level.WARNING, "- HTTPS Port %s skipped, '%s' cannot listen on every address: %s",
                httpsPortListening, host, httpsConflict);
            httpsPortListening = advanceHttpsPortOrFail(httpsPortListening, httpsPortRange);
            continue;
          }
        }
      }

      try {
        undertow = buildUndertowServer(configuration, listenHosts, routes, httpsPortListening);
        final Runnable hook = beforeUndertowStart;
        if (hook != null)
          hook.run();
        undertow.start();
        listenerThreads = xnioListenerThreads(undertow.getWorker());

        LogManager.instance().log(this, Level.INFO, "- HTTP Server started (host=%s port=%d httpsPort=%s)",
            listenHosts.size() > 1 ? host + " " + listenHosts : host, httpPortListening,
            httpsPortListening > 0 ? httpsPortListening : "-");

        // Record the bound HTTPS port (when SSL is enabled) so the HA layer can advertise/derive
        // encrypted peer endpoints for snapshot download. Left at -1 when SSL is disabled.
        if (useSSL && httpsPortListening > 0)
          this.httpsPortListening = httpsPortListening;

        listeningAddress = "0.0.0.0".equals(host) ?
            server.getHostAddress() + ":" + httpPortListening :
            host + ":" + httpPortListening;
        return;

      } catch (final Exception e) {
        handleServerStartException(e);
        // A stranger took a port between the probe and the bind, and the exception does not say which. Move past the
        // HTTP port (an earlier listener of the failed attempt may still be closing on it) and past the HTTPS one too when
        // it is the taken one, so neither attempt is retried on a port that cannot be bound. The HTTPS re-probe is a
        // heuristic: if both ports were taken in that window, both move on, which costs at most one port of each range.
        // The listeners the failed attempt already bound are not leaked: Undertow.start() calls shutdownNow() on the XNIO
        // worker it created, and each I/O thread closes the channels registered with its selector before exiting. The
        // failed instance is dropped (handleServerStartException nulls it) and never stopped, because Undertow.stop() on
        // it would block forever closing channels on I/O threads that are gone (issue #9479).
        ++httpPortListening;
        if (probeHttps && portConflict(listenHosts, httpsPortListening) != null)
          httpsPortListening = advanceHttpsPortOrFail(httpsPortListening, httpsPortRange);
      }
    }

    handleServerStartFailure(httpPortRange);
  }

  /**
   * The first XNIO thread of the HTTP listener found terminated, or {@code null} while all are alive and while the server
   * is not started (issue #12552). Read by the readiness probe; the HTTP probe itself cannot answer once its accept thread
   * is gone, but the gRPC one, which asks the same question, can.
   */
  @Override
  public String getListenerFailure() {
    for (final Thread thread : listenerThreads)
      if (!thread.isAlive())
        return "HTTP listener thread '" + thread.getName() + "' has terminated: this node no longer serves HTTP requests";
    return null;
  }

  /**
   * The I/O threads of {@code worker} and its accept thread. The I/O threads come from the worker's public API; the accept
   * thread has none, and is found once, at start, by the name XNIO gives it ({@code "<worker name> Accept"}), unique per
   * worker in the JVM. An XNIO version that names it otherwise only loses that one thread from the check.
   */
  static List<Thread> xnioListenerThreads(final XnioWorker worker) {
    if (worker == null)
      return List.of();
    final List<Thread> threads = new ArrayList<>(worker.getIoThreadCount() + 1);
    for (int i = 0; i < worker.getIoThreadCount(); i++)
      threads.add(worker.getIoThread(i));
    final String acceptThreadName = worker.getName() + " Accept";
    for (final Thread thread : Thread.getAllStackTraces().keySet())
      if (acceptThreadName.equals(thread.getName())) {
        threads.add(thread);
        break;
      }
    return List.copyOf(threads);
  }

  /** Builds the {@code /api/v1/batch} handler and keeps it, so {@link #stopService()} can release its HTTP client. */
  private PostBatchHandler newPostBatchHandler() {
    postBatchHandler = new PostBatchHandler(this);
    return postBatchHandler;
  }

  private int[] getHttpsPortRange(final ContextConfiguration configuration) {
    final Object configuredHTTPSPort = configuration.getValue(GlobalConfiguration.SERVER_HTTPS_INCOMING_PORT);
    return configuredHTTPSPort != null && !configuredHTTPSPort.toString().isEmpty() ? extractPortRange(configuredHTTPSPort) : null;
  }

  private PathHandler setupRoutes() {
    // A path that matches no prefix at all is answered with the same envelope as a route that refuses the request:
    // the error field and the correlation and replay-protection headers (issue #12410)
    final PluginPathHandler routes = new PluginPathHandler(new NotFoundRouteHandler(), requestOriginPolicy);
    final RouteRecordingRoutingHandler basicRoutes = new RouteRecordingRoutingHandler();

    // Shared with the GET registrations below (issue #8133): container healthchecks such as
    // `wget --spider` issue HEAD instead of GET, and Undertow's RoutingHandler does not fall back
    // from HEAD to a registered GET route on its own, so it answered 405. Registering the same
    // handler instance under HEAD costs nothing extra - Undertow's HeadStreamSinkConduit discards
    // whatever body the handler writes at the connector level, so headers and status code still
    // match what GET would have returned.
    final GetReadyHandler readyHandler = new GetReadyHandler(this);
    final GetHealthHandler healthHandler = new GetHealthHandler(this);

    final BackupArchiveHandler backupArchiveHandler = new BackupArchiveHandler(this);

    routes.addPrefixPath("/ws", new WebSocketConnectionHandler(this, webSocketEventBus));
    routes.addPrefixPath("/api/v1", basicRoutes
        .post("/batch/{database}", newPostBatchHandler())
        .post("/begin/{database}", new PostBeginHandler(this))
        .post("/command/{database}", new PostCommandHandler(this))
        .post("/commit/{database}", new PostCommitHandler(this))
        .get("/databases", new GetDatabasesHandler(this))
        .get("/exists/{database}", new GetExistsDatabaseHandler(this))
        .get("/progress/{database}", new GetProgressHandler(this))
        .post("/login", new PostLoginHandler(this))
        .post("/logout", new PostLogoutHandler(this))
        .post("/cluster/auth-session", new PostClusterAuthSessionHandler(this))
        .get("/query/{database}/{language}/{command}", new GetQueryHandler(this))
        .get("/sessions", new GetSessionsHandler(this))
        .post("/query/{database}", new PostQueryHandler(this))
        .post("/rollback/{database}", new PostRollbackHandler(this))
        .post("/vector/{database}/search", new PostVectorSearchHandler(this))
        .post("/vector/{database}/hybrid", new PostVectorHybridSearchHandler(this))
        .post("/vector/{database}/fulltext", new PostVectorFullTextSearchHandler(this))
        .get("/server", new GetServerHandler(this))
        .post("/server", new PostServerCommandHandler(this))
        .get("/ready", readyHandler)
        .add("HEAD", "/ready", readyHandler)
        .get("/health", healthHandler)
        .add("HEAD", "/health", healthHandler)
        .get("/openapi.json", new GetOpenApiHandler(this))
        .get("/docs", new GetApiDocsHandler(this))
        .get("/server/api-tokens", new GetApiTokensHandler(this))
        .post("/server/api-tokens", new PostApiTokenHandler(this))
        .delete("/server/api-tokens", new DeleteApiTokenHandler(this))
        .get("/server/security/export", new GetSecurityExportHandler(this))
        .post("/server/security/import", new PostSecurityImportHandler(this))
        .get("/server/users", new GetUsersHandler(this))
        .post("/server/users", new PostUserHandler(this))
        .put("/server/users", new PutUserHandler(this))
        .delete("/server/users", new DeleteUserHandler(this))
        .get("/server/backups/{database}/{archive}", backupArchiveHandler)
        .delete("/server/backups/{database}/{archive}", backupArchiveHandler)
        .get("/server/support", new SupportHandler(this, SupportHandler.Action.STATUS))
        .post("/server/support/register", new SupportHandler(this, SupportHandler.Action.REGISTER))
        .delete("/server/support/register", new SupportHandler(this, SupportHandler.Action.UNREGISTER))
        .post("/server/support/installation", new SupportHandler(this, SupportHandler.Action.REGISTER_INSTALLATION))
        .post("/server/support/connect", new SupportHandler(this, SupportHandler.Action.CONNECT_START))
        .get("/server/support/connect", new SupportHandler(this, SupportHandler.Action.CONNECT_STATUS))
        .delete("/server/support/connect", new SupportHandler(this, SupportHandler.Action.CONNECT_CANCEL))
        .get("/server/support/peers", new SupportHandler(this, SupportHandler.Action.PEERS))
        .post("/server/support/peer-query", new SupportHandler(this, SupportHandler.Action.PEER_QUERY))
        .post("/server/support/preview", new SupportHandler(this, SupportHandler.Action.PREVIEW))
        .post("/server/support/bundle", new SupportHandler(this, SupportHandler.Action.BUNDLE))
        .get("/server/support/issues", new SupportHandler(this, SupportHandler.Action.LIST_ISSUES))
        .post("/server/support/issues", new SupportHandler(this, SupportHandler.Action.CREATE_ISSUE))
        .get("/server/support/issues/{number}", new SupportHandler(this, SupportHandler.Action.GET_ISSUE))
        .put("/server/support/issues/{number}", new SupportHandler(this, SupportHandler.Action.SET_OPEN))
        .post("/server/support/issues/{number}/comments", new SupportHandler(this, SupportHandler.Action.COMMENT))
        .post("/server/support/screenshots", new SupportHandler(this, SupportHandler.Action.STAGE_SCREENSHOT))
        .delete("/server/support/screenshots/{id}", new SupportHandler(this, SupportHandler.Action.DISCARD_SCREENSHOT))
        .post("/server/support/issues/{number}/requests/{requestId}/response",
            new SupportHandler(this, SupportHandler.Action.ANSWER_REQUEST))
        .post("/server/support/issues/{number}/responses", new SupportHandler(this, SupportHandler.Action.ANSWER_REQUESTS))
        .post("/server/support/issues/{number}/attachments", new SupportHandler(this, SupportHandler.Action.ATTACH))
        .get("/server/groups", new GetGroupsHandler(this))
        .post("/server/groups", new PostGroupHandler(this))
        .delete("/server/groups", new DeleteGroupHandler(this))
        .post("/ts/{database}/write", new PostTimeSeriesWriteHandler(this))
        .post("/ts/{database}/query", new PostTimeSeriesQueryHandler(this))
        .get("/ts/{database}/latest", new GetTimeSeriesLatestHandler(this))
        .get("/ts/{database}/grafana/health", new GetGrafanaHealthHandler(this))
        .get("/ts/{database}/grafana/metadata", new GetGrafanaMetadataHandler(this))
        .post("/ts/{database}/grafana/query", new PostGrafanaQueryHandler(this))
        .post("/ts/{database}/prom/write", new PostPrometheusWriteHandler(this))
        .post("/ts/{database}/prom/read", new PostPrometheusReadHandler(this))
        .get("/ts/{database}/prom/api/v1/query", new GetPromQLQueryHandler(this))
        .get("/ts/{database}/prom/api/v1/query_range", new GetPromQLQueryRangeHandler(this))
        .get("/ts/{database}/prom/api/v1/labels", new GetPromQLLabelsHandler(this))
        .get("/ts/{database}/prom/api/v1/label/{name}/values", new GetPromQLLabelValuesHandler(this))
        .get("/ts/{database}/prom/api/v1/series", new GetPromQLSeriesHandler(this))
    );

    // AI routes are always registered; the chat handler checks isConfigured() at request time
    final var aiConfig = server.getAiConfiguration();
    // One portal status for all the AI routes, so the plan is asked of the portal once a minute and not once per route
    final var aiPortal = new AiPortal(server, aiConfig);
    final var chatStorage = new ChatStorage(server.getRootPath(), () -> server.getSecurity().getUsers());
    final var aiChatsHandler = new AiChatsHandler(this, chatStorage);
    final RouteRecordingRoutingHandler aiRoutes = new RouteRecordingRoutingHandler();
    routes.addPrefixPath("/api/v1/ai", aiRoutes//
        .get("/config", new AiConfigHandler(this, aiConfig, aiPortal))//
        .post("/activate", new AiActivateHandler(this, aiConfig))//
        .post("/chat", new AiChatHandler(this, server, aiConfig, chatStorage, false, aiPortal))//
        .post("/chat/stream", new AiChatHandler(this, server, aiConfig, chatStorage, true, aiPortal))//
        .post("/analyze-profiler", new AiAnalyzeProfilerHandler(this, server, aiConfig, aiPortal))//
        .get("/chats", aiChatsHandler)//
        .get("/chats/{id}", aiChatsHandler)//
        .put("/chats/{id}", aiChatsHandler)//
        .delete("/chats/{id}", aiChatsHandler)//
    );

    // Studio (static content) is served in development/test mode, and in production only when explicitly
    // force-enabled. Read through the SERVER's configuration, never off the GlobalConfiguration enum: both settings
    // are SCOPE.SERVER, and the enum is populated by system properties and environment variables ALONE - so a
    // deployment that declares them in the server configuration file, or through SET SERVER SETTING, used to get
    // this gate decided by the compiled-in default instead of by what it asked for, silently and in the permissive
    // direction (issue #7233).
    final ContextConfiguration configuration = server.getConfiguration();
    if (!"production".equals(configuration.getValueAsString(GlobalConfiguration.SERVER_MODE))
        || configuration.getValueAsBoolean(GlobalConfiguration.STUDIO_ENABLED)) {
      routes.addPrefixPath("/", Handlers.routing().setFallbackHandler(new GetDynamicContentHandler(this)));
    }

    // The routes the two routers above answer: a plugin path that would shadow one is refused, not served instead (issue #10385).
    // What the server registered directly on this handler (/ws, /api/v1, /api/v1/ai and the Studio mount /) needs no entry
    // here: PluginPathHandler records those paths as the server's own when they are added, and refuses a plugin claim on them
    routes.reserveServerRoutes("/api/v1", basicRoutes.getRegisteredRoutes());
    routes.reserveServerRoutes("/api/v1/ai", aiRoutes.getRegisteredRoutes());

    // A plugin declares its routes with their methods through PluginRoutes (issue #10296). A route that is not one plugin's
    // alone - another plugin's, or the server's - is refused there, and the refusal fails the start (issue #10385)
    for (final ServerPlugin plugin : server.getPlugins()) {
      if (PluginPathHandler.declaresRemovedRegisterAPI(plugin))
        LogManager.instance().log(this, Level.SEVERE,
            "Plugin '%s' implements registerAPI(HttpServer, PathHandler), which was removed and is no longer called, so none of its "
                + "HTTP routes are registered: implement registerAPI(HttpServer, PluginRoutes) instead (issue #10310)", plugin.getName());
      routes.setRegisteringPlugin(plugin.getName());
      try {
        plugin.registerAPI(this, new PluginRoutes(routes));
      } finally {
        routes.setRegisteringPlugin(null);
      }
    }

    registeredRouteHandlers = mergeWithPrefix("/api/v1", basicRoutes, "/api/v1/ai", aiRoutes);
    registeredRoutes = List.copyOf(registeredRouteHandlers.keySet());

    return routes;
  }

  private static Map<RouteRecordingRoutingHandler.RouteDescriptor, HttpHandler> mergeWithPrefix(final String basicPrefix,
      final RouteRecordingRoutingHandler basicRoutes, final String aiPrefix, final RouteRecordingRoutingHandler aiRoutes) {
    final Map<RouteRecordingRoutingHandler.RouteDescriptor, HttpHandler> merged = new LinkedHashMap<>();
    for (final Map.Entry<RouteRecordingRoutingHandler.RouteDescriptor, HttpHandler> route : basicRoutes.getRegisteredHandlers().entrySet())
      merged.put(new RouteRecordingRoutingHandler.RouteDescriptor(route.getKey().method(), basicPrefix + route.getKey().path()),
          route.getValue());
    for (final Map.Entry<RouteRecordingRoutingHandler.RouteDescriptor, HttpHandler> route : aiRoutes.getRegisteredHandlers().entrySet())
      merged.put(new RouteRecordingRoutingHandler.RouteDescriptor(route.getKey().method(), aiPrefix + route.getKey().path()),
          route.getValue());
    return Collections.unmodifiableMap(merged);
  }

  /**
   * The (method, full path) of every core route this server actually registered in
   * {@link #setupRoutes()} - everything wired through its internal {@code RoutingHandler}s, not
   * routes a plugin's {@code registerAPI} adds directly to the outer {@code PathHandler} (see
   * {@code PluginApiSpec} and {@code McpApiSpec} for those). Used by {@code OpenApiSpecGenerationIT}
   * to verify the OpenAPI specification against what the server actually registers, instead of a
   * second hand-maintained list (issue #4896).
   */
  List<RouteRecordingRoutingHandler.RouteDescriptor> getRegisteredRoutes() {
    return registeredRoutes;
  }

  /**
   * The handler serving each route {@link #getRegisteredRoutes()} lists, in registration order. Public because the sweeps that
   * ask a question of the handlers themselves live next to them, in the {@code handler} package: {@code
   * ServerRoutesIoThreadDispatchTest} holds every route to a verdict on whether it may block the Undertow IO thread, the
   * same assertion the {@code ha-raft} routes have carried since issue #7621 (issue #9849).
   */
  public Map<RouteRecordingRoutingHandler.RouteDescriptor, HttpHandler> getRegisteredRouteHandlers() {
    return registeredRouteHandlers;
  }

  /**
   * The addresses the HTTP (and HTTPS) listeners bind for the configured {@code host} (issue #8692).
   * <p>
   * Undertow binds only the FIRST address a name resolves to: for {@code localhost} that is {@code 127.0.0.1}, so a
   * port another process held on {@code [::1]} looked free, and {@code localhost:<port>} then reached either server
   * depending on the family the client's resolver tried first. A name resolving to several addresses is therefore
   * bound on each LOCAL one of them. Addresses no interface carries are left out ({@code /etc/hosts} commonly maps
   * {@code localhost} to {@code ::1} where IPv6 is disabled, and binding it would fail on every port). A literal, a
   * single-address name and an unresolvable name are passed through unchanged, so the listener behaves as before. A
   * name with exactly one LOCAL address among several is returned as that address's literal, so the listener binds
   * the address it can actually take rather than whichever one the resolver lists first.
   */
  static List<String> resolveListenHosts(final String host) {
    if (host == null || host.isEmpty())
      return Collections.singletonList(host);

    final InetAddress[] resolved;
    try {
      resolved = InetAddress.getAllByName(host);
    } catch (final UnknownHostException e) {
      return List.of(host);
    }
    if (resolved.length < 2)
      return List.of(host);

    final List<String> hosts = new ArrayList<>(resolved.length);
    for (final InetAddress address : resolved) {
      if (!isLocalAddress(address))
        continue;
      final String literal = address.getHostAddress();
      if (!hosts.contains(literal))
        hosts.add(literal);
    }
    return hosts.isEmpty() ? List.of(host) : List.copyOf(hosts);
  }

  /**
   * Why {@code port} cannot be bound on every one of {@code hosts} ({@code "<address>: <reason>"}), or {@code null} when
   * it can. Asked before Undertow starts with more than one listener, because {@code Undertow.start()} binds them in
   * order and a later one failing loses the whole attempt, moving the HTTP port on although it was free. The probe binds
   * with {@code SO_REUSEADDR}, as XNIO does, so a port it calls free is one Undertow can take; only a stranger arriving
   * between the probe and the bind can still fail the start, and that attempt's listeners are released with its worker
   * (issue #9479).
   */
  static String portConflict(final List<String> hosts, final int port) {
    for (final String host : hosts) {
      try (final ServerSocket probe = new ServerSocket()) {
        probe.setReuseAddress(true);
        probe.bind(new InetSocketAddress(InetAddress.getByName(host), port));
      } catch (final BindException e) {
        return host + ":" + port + ": " + e.getMessage();
      } catch (final IOException e) {
        // Not a bind failure: leave this address to the listener, which reports it exactly as before, and probe the rest
      }
    }
    return null;
  }

  private static boolean isLocalAddress(final InetAddress address) {
    if (address.isAnyLocalAddress())
      return true;
    try {
      return NetworkInterface.getByInetAddress(address) != null;
    } catch (final SocketException e) {
      return false;
    }
  }

  private Undertow buildUndertowServer(final ContextConfiguration configuration, final List<String> hosts, final PathHandler routes,
      int httpsPortListening) throws Exception {
    // Undertow's own entity-size ceiling stays OFF, and arcadedb.server.httpBodyContentMaxSize is enforced by
    // AbstractServerHttpHandler.readRequestBody and PostBatchHandler's CountingInputStream instead - the two
    // readers every body on this server now goes through (issue #7772).
    //
    // Setting this option to the cap looks like the obvious backstop and cannot be one, for two independent
    // reasons. First, Undertow enforces MAX_ENTITY_SIZE inside the request conduit: ChunkedStreamSourceConduit's
    // MaxEntitySizeChecker terminates the request AND CLOSES THE CONNECTION at the point the limit is crossed,
    // before the worker thread is back in any handler, so by the time anything can react the exchange reports
    // complete=true and the connection open=false and the documented JSON 413 cannot be sent at all. Second, the
    // ceiling would be frozen at the value read here while the cap it mirrors is re-read on every request: after
    // 'SET SERVER SETTING arcadedb.server.httpBodyContentMaxSize' raises the limit, a body inside the NEW cap
    // still crosses the OLD ceiling, and the caller gets a connection reset with no status rather than the answer
    // it asked for. Measured: with the cap raised from 1 KB to 8 MB at runtime, a 3 MB chunked body is cut with no
    // response while the same body sent with a Content-Length is answered normally.
    //
    // Per-exchange repair does not work either: HttpServerExchange.setMaxEntitySize is available, but
    // AbstractServerConnection.maxEntitySizeUpdated - the hook it calls - is an empty method for HTTP/1.1, and by
    // the time any handler runs the conduit has already captured the old value.
    final Undertow.Builder builder = Undertow.builder()//
        .setServerOption(UndertowOptions.ENABLE_HTTP2, true)
        .setServerOption(UndertowOptions.MAX_ENTITY_SIZE, Long.MAX_VALUE)
        .setHandler(createBodySizeLimitHandler(routes, configuration))//
        .setSocketOption(Options.READ_TIMEOUT, configuration.getValueAsInteger(GlobalConfiguration.NETWORK_SOCKET_TIMEOUT))
        // The read timeout is lifted while a statement runs (issue #9953): TCP keep-alive is what then lets the client-disconnect
        // watch see a peer that vanished without closing its connection
        .setSocketOption(Options.KEEP_ALIVE, true)
        .setIoThreads(configuration.getValueAsInteger(GlobalConfiguration.SERVER_HTTP_IO_THREADS))//
        .setWorkerThreads(configuration.getValueAsInteger(GlobalConfiguration.SERVER_HTTP_WORKER_THREADS))//
        .setServerOption(SHUTDOWN_TIMEOUT, 5000);

    for (final String host : hosts)
      builder.addHttpListener(httpPortListening, host);

    if (configuration.getValueAsBoolean(GlobalConfiguration.NETWORK_USE_SSL)) {
      final SSLContext sslContext = createSSLContext();
      for (final String host : hosts)
        builder.addHttpsListener(httpsPortListening, host, sslContext);
      builder.setServerOption(UndertowOptions.ENABLE_HTTP2, true);
    }

    return builder.build();
  }

  /**
   * The fast path of {@code arcadedb.server.httpBodyContentMaxSize}: a request that DECLARES more than the cap
   * is refused with a descriptive JSON 413 before a single body byte is read, and the setting is re-read per
   * request so a change through {@code SET SERVER SETTING} takes effect immediately.
   * <p>
   * It is not the whole enforcement and never could be. {@code HttpServerExchange.getRequestContentLength()}
   * answers {@code -1} for a body that declares no length, so the bytes actually read are bounded further down,
   * by {@code AbstractServerHttpHandler.readRequestBody} and by {@code PostBatchHandler}'s
   * {@code CountingInputStream} for the route that streams instead of buffering. The
   * {@code RequestTooBigException} they raise is mapped to the same 413 by {@code AbstractServerHttpHandler}
   * (issue #7772). This check remains because it is the cheap one: it costs a header read and refuses before a
   * single body byte is taken off the socket.
   */
  private HttpHandler createBodySizeLimitHandler(final HttpHandler next, final ContextConfiguration configuration) {
    return exchange -> {
      final long maxEntitySize = configuration.getValueAsLong(GlobalConfiguration.SERVER_HTTP_BODY_CONTENT_MAX_SIZE);
      if (maxEntitySize > 0) {
        final long contentLength = exchange.getRequestContentLength();
        if (contentLength > maxEntitySize) {
          exchange.setStatusCode(StatusCodes.REQUEST_ENTITY_TOO_LARGE);
          exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, "application/json");
          // The route is not reached, so it cannot say that its answers must not be stored
          exchange.getResponseHeaders().put(Headers.CACHE_CONTROL, "no-store");
          exchange.getResponseSender().send(
              "{\"error\":\"Request body too large\",\"detail\":\"Request body size (" + contentLength
                  + " bytes) exceeds the maximum allowed size of " + maxEntitySize
                  + " bytes. Configure 'arcadedb.server.httpBodyContentMaxSize' to increase the limit.\"}");
          return;
        }
      }
      next.handleRequest(exchange);
    };
  }

  private void handleServerStartException(final Exception e) {
    undertow = null;

    if (hasCause(e, BindException.class))
      LogManager.instance().log(this, Level.WARNING, "- HTTP Port %s not available", httpPortListening);
    else
      throw new ServerException("Error on starting HTTP Server", e);
  }

  /**
   * The HTTPS port after {@code current}, or a {@link ServerException} once {@code arcadedb.server.httpsIncomingPort}'s
   * range is exhausted: the HTTPS port moves through its own range, independently of the HTTP one (issue #9225). On
   * exhaustion it fails the whole start exactly as {@link #handleServerStartFailure(int[])} does for the HTTP range,
   * resetting {@code httpPortListening} to {@code -1} so {@link #getPort()} does not report a port nothing listens on.
   */
  private int advanceHttpsPortOrFail(final int current, final int[] httpsPortRange) {
    final int next = current + 1;
    if (next > httpsPortRange[1]) {
      httpPortListening = -1;
      final String msg = "Unable to listen to a HTTPS port in the configured port range %d - %d".formatted(httpsPortRange[0],
          httpsPortRange[1]);
      LogManager.instance().log(this, Level.SEVERE, msg);
      throw new ServerException("Error on starting HTTP Server: " + msg);
    }
    return next;
  }

  private static boolean hasCause(Throwable t, final Class<? extends Throwable> causeClass) {
    while (t != null) {
      if (causeClass.isInstance(t))
        return true;
      t = t.getCause();
    }
    return false;
  }

  private void handleServerStartFailure(final int[] httpPortRange) {
    httpPortListening = -1;
    final String msg = "Unable to listen to a HTTP port in the configured port range %d - %d".formatted(httpPortRange[0],
        httpPortRange[1]);
    LogManager.instance().log(this, Level.SEVERE, msg);
    throw new ServerException("Error on starting HTTP Server: " + msg);
  }

  private int[] extractPortRange(final Object configuredPort) {
    int portFrom;
    int portTo;

    if (configuredPort instanceof Number number) {
      portFrom = portTo = number.intValue();
    } else {
      final String[] parts = configuredPort.toString().split("-");
      if (parts.length > 2) {
        throw new IllegalArgumentException("Invalid format for http server port range");
      } else if (parts.length == 1) {
        portFrom = portTo = Integer.parseInt(parts[0]);
      } else {
        portFrom = Integer.parseInt(parts[0]);
        portTo = Integer.parseInt(parts[1]);
      }
    }

    return new int[] { portFrom, portTo };
  }

  public RequestOriginPolicy getRequestOriginPolicy() {
    return requestOriginPolicy;
  }

  public HttpSessionManager getSessionManager() {
    return sessionManager;
  }

  public HttpAuthSessionManager getAuthSessionManager() {
    return authSessionManager;
  }

  public ClusterAuthSessionResolver getClusterAuthSessionResolver() {
    return clusterAuthSessionResolver;
  }

  /**
   * The one forwarder every leader-only route shares, so the "already forwarded here" notice it can emit
   * stays logged once per server rather than once per route (issue #7380).
   */
  public LeaderCommandForwarder getLeaderCommandForwarder() {
    return leaderCommandForwarder;
  }

  public ArcadeDBServer getServer() {
    return server;
  }

  public String getListeningAddress() {
    return listeningAddress;
  }

  public int getPort() {
    return httpPortListening;
  }

  /**
   * Returns the bound HTTPS listening port when SSL is enabled, or {@code -1} when SSL is disabled
   * (no HTTPS listener) or the server has not started yet.
   */
  public int getHttpsPort() {
    return httpsPortListening;
  }

  public WebSocketInsertSessionManager getInsertSessionManager() {
    return insertSessionManager;
  }

  public WebSocketInsertProtocol getInsertProtocol() {
    return insertProtocol;
  }

  public WebSocketEventBus getWebSocketEventBus() {
    return webSocketEventBus;
  }

  public IdempotencyCache getIdempotencyCache() {
    return idempotencyCache;
  }

  private SSLContext createSSLContext() throws Exception {
    ContextConfiguration configuration = server.getConfiguration();

    String keystorePath = validateStoreProperty(configuration, NETWORK_SSL_KEYSTORE, "SSL key store path is empty");
    String keystorePassword = validateStoreProperty(configuration, NETWORK_SSL_KEYSTORE_PASSWORD,
        "SSL key store password is empty");

    String truststorePath = validateStoreProperty(configuration, NETWORK_SSL_TRUSTSTORE, "SSL trust store path is empty");
    String truststorePassword = validateStoreProperty(configuration, NETWORK_SSL_TRUSTSTORE_PASSWORD,
        "SSL trust store password is empty");

    KeyStore keyStore = configureSSLForKeystore(keystorePath, keystorePassword);

    KeyStore trustStore = configureSSLForTruststore(truststorePath, truststorePassword);

    KeyManagerFactory keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keyManagerFactory.init(keyStore, keystorePassword.toCharArray());
    KeyManager[] keyManagers = keyManagerFactory.getKeyManagers();

    TrustManagerFactory trustManagerFactory = TrustManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    trustManagerFactory.init(trustStore);
    TrustManager[] trustManagers = trustManagerFactory.getTrustManagers();

    SSLContext sslContext = SSLContext.getInstance(TlsProtocol.getLatestTlsVersion().getTlsVersion());
    sslContext.init(keyManagers, trustManagers, null);

    return sslContext;
  }

  private KeyStore configureSSLForKeystore(String keystorePath, String keystorePassword)
      throws IOException, KeyStoreException, CertificateException, NoSuchAlgorithmException {

    return SslUtils.loadKeystoreFromStream(SocketFactory.getAsStream(keystorePath), keystorePassword,
        SslUtils.getDefaultKeystoreTypeForKeystore(() -> PKCS12));
  }

  private KeyStore configureSSLForTruststore(String truststorePath, String truststorePassword)
      throws IOException, KeyStoreException, CertificateException, NoSuchAlgorithmException {

    return SslUtils.loadKeystoreFromStream(SocketFactory.getAsStream(truststorePath), truststorePassword,
        SslUtils.getDefaultKeystoreTypeForTruststore(() -> JKS));
  }

  private String validateStoreProperty(ContextConfiguration contextConfiguration, GlobalConfiguration configurationKey,
      String errorMessage) {
    String storePropertyValue = contextConfiguration.getValueAsString(configurationKey);
    if ((storePropertyValue == null) || storePropertyValue.isEmpty()) {
      throw new ServerSecurityException(errorMessage);
    }
    return storePropertyValue;
  }

  public boolean isConnected() {
    return undertow != null && listeningAddress != null;
  }
}
