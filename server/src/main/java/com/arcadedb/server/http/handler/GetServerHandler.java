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

import com.arcadedb.Constants;
import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.Profiler;
import com.arcadedb.exception.DatabaseNotAvailableException;
import com.arcadedb.index.sparsevector.LSMSparseVectorIndexMetrics;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.QueryEngineManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.HAReplicatedDatabase;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.ServerPlugin;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.monitor.DefaultServerMetrics;
import com.arcadedb.server.monitor.ServerMetrics;
import com.arcadedb.server.security.PermissionRefreshMetrics;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.server.security.ServerSecurityUser;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import io.undertow.server.HttpServerExchange;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;

public class GetServerHandler extends AbstractServerHttpHandler {
  private static final DefaultServerMetrics           profilerRateMetrics = new DefaultServerMetrics();
  private static final DefaultServerMetrics           httpRateMetrics     = new DefaultServerMetrics();
  private static final ConcurrentHashMap<String, Long>   prevProfilerCounts  = new ConcurrentHashMap<>();
  private static final ConcurrentHashMap<String, Double> prevHttpCounts      = new ConcurrentHashMap<>();

  // #5608: the three page-merge counters are rate-tracked next to concurrentModificationExceptions because the
  // signal they carry is a DERIVATIVE ("a jump in the declines with a dip in the merges"), which monotonic counters
  // cannot show - an operator would otherwise have to sample and subtract them by hand.
  private static final Set<String> RATE_TRACKED_PROFILER_METRICS = Set.of(
      "writeTx", "readTx", "txRollbacks", "queries", "concurrentModificationExceptions",
      "edgeAppendMerges", "txPageSlotMerges", "edgeListHeadMerges", "mergesDeclinedByCoverage"
  );

  public GetServerHandler(final HttpServer httpServer) {
    super(httpServer);
  }

  @Override
  public ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user, final JSONObject payload) {
    final JSONObject response = new JSONObject().put("user", user != null ? user.getName() : null)
                                                .put("version", Constants.getVersion())
                                                .put("serverName", httpServer.getServer().getServerName())
                                                .put("languages", QueryEngineManager.getInstance().getAvailableLanguages());

    final String instanceId = httpServer.getServer().getInstanceId();
    if (instanceId != null)
      response.put("instanceId", instanceId);

    final String mode = getQueryParameter(exchange, "mode", "default");

    if ("basic".equals(mode)) {
      // JUST RETURN BASIC SERVER DATA (name and version)
    } else if ("default".equals(mode)) {
      exportMetrics(response, user);
      exportSettings(response, user);
    } else if ("cluster".equals(mode)) {
      exportCluster(response, user);
      exportAdvertisedPorts(response);
    }

    Metrics.counter("http.server-info").increment();

    return new ExecutionResponse(200, response.toString());
  }

  /**
   * Emits the {@code ports} section: the client-facing listeners of the active plugins, by service name (issue #8578).
   * The remote clients call this route on every connection to learn the topology, so it is also where they learn the
   * port of a listener that is not the HTTP one, instead of assuming the protocol's default. Always written, empty
   * when no plugin listens, so a client can tell "none" from "this build does not report it".
   */
  private void exportAdvertisedPorts(final JSONObject response) {
    response.put("ports", buildAdvertisedPorts(httpServer.getServer().getPlugins()));
  }

  /**
   * The {@code ports} member: package-private so the filtering can be tested with stub plugins. A port that is null or
   * not positive is dropped, a plugin that throws is skipped, and a service name a previous plugin already took keeps
   * its first owner.
   */
  static JSONObject buildAdvertisedPorts(final Collection<ServerPlugin> plugins) {
    final JSONObject ports = new JSONObject();
    for (final ServerPlugin plugin : plugins) {
      try {
        for (final Map.Entry<String, Integer> port : plugin.getAdvertisedPorts().entrySet()) {
          if (port.getValue() == null || port.getValue() <= 0)
            continue;
          if (ports.has(port.getKey()))
            LogManager.instance().log(GetServerHandler.class, Level.WARNING,
                "Plugin '%s' advertises the service '%s', which another plugin already advertises: ignored", null,
                plugin.getName(), port.getKey());
          else
            ports.put(port.getKey(), port.getValue().intValue());
        }
      } catch (final RuntimeException e) {
        // A PLUGIN THAT CANNOT ANSWER MUST NOT FAIL THE TOPOLOGY THE CLIENT IS ASKING FOR
        LogManager.instance().log(GetServerHandler.class, Level.WARNING, "Cannot read the advertised ports of plugin '%s'", e,
            plugin.getName());
      }
    }
    return ports;
  }

  /**
   * Emits the {@code ha} section. The topology fields ({@code leaderAddress}, {@code replicaAddresses},
   * {@code network}) are server-level and stay readable by every authenticated user: the remote driver calls
   * this route on each connection, as whatever user the application uses, and routes requests from them - a
   * blanket root check here would break every non-root client. The per-database rows are a different matter
   * and are scoped to the caller.
   */
  private void exportCluster(final JSONObject response, final ServerSecurityUser user) {
    final HAServerPlugin ha = httpServer.getServer().getHA();
    if (ha != null) {
      final JSONObject haJSON = new JSONObject();
      response.put("ha", haJSON);

      haJSON.put("clusterName", ha.getClusterName());
      haJSON.put("leader", ha.getLeaderName());
      haJSON.put("electionStatus", ha.getElectionStatus().toString());
      haJSON.put("network", ha.getStats());

      final JSONArray databases = new JSONArray();

      for (final String dbName : filterAuthorizedDatabases(user, httpServer.getServer().getDatabaseNames())) {
        // Never expose reserved internal databases (e.g. the Raft control directory '.raft').
        if (ArcadeDBServer.isReservedDatabaseName(dbName))
          continue;
        final ServerDatabase db;
        try {
          // allowLoad=false: a database closed between getDatabaseNames() and here is left out of the listing, never reopened
          // by a GET - which would also end a 'close database' mark for every client (issue #10690)
          db = httpServer.getServer().getDatabase(dbName, false, false);
        } catch (final DatabaseNotAvailableException e) {
          continue;
        }
        final JSONObject databaseJSON = new JSONObject();
        databaseJSON.put("name", db.getName());
        if (db.getWrappedDatabaseInstance() instanceof HAReplicatedDatabase haDb)
          databaseJSON.put("quorum", haDb.getQuorum());
        databases.put(databaseJSON);
      }

      haJSON.put("databases", databases);

      final String leaderServer = ha.getLeaderAddress();
      final String replicaServers = ha.getReplicaAddresses();

      haJSON.put("leaderAddress", leaderServer);
      haJSON.put("replicaAddresses", replicaServers);
      haJSON.put("securityRefresh", buildSecurityRefreshJSON());

      LogManager.instance()
          .log(this, Level.FINE, "Returning configuration leaderServer=%s replicaServers=[%s]", leaderServer, replicaServers);
    }
  }

  /**
   * Whether the replicated group changes this node received have been ENFORCED here, not merely received
   * (issue #7529).
   * <p>
   * On the {@code ha} section because that is the section an operator already polls per node when checking a
   * cluster-wide change, and because the gap it reports - {@code entriesApplied} ahead of {@code sweepsCompleted}
   * - only exists on a node that receives replicated entries. It is the same reading the
   * {@code arcadedb.ha.security.*} Micrometer gauges expose, for operators who poll this route rather than scrape
   * Prometheus.
   * <p>
   * Readable by every authenticated user, like the topology fields beside it: these are counters and epoch
   * timestamps, naming no user, no group, no database and no permission.
   * <p>
   * Falls back to {@link PermissionRefreshMetrics.Snapshot#ZERO} when there is no security service to ask, the
   * same answer the gauges give, so that a request served while one is being installed or torn down reports the
   * section as zeros rather than failing the whole {@code mode=cluster} response over one of its members.
   */
  private JSONObject buildSecurityRefreshJSON() {
    final ServerSecurity security = httpServer.getServer().getSecurity();
    final PermissionRefreshMetrics.Snapshot stats = security != null
        ? security.getPermissionRefreshStats()
        : PermissionRefreshMetrics.Snapshot.ZERO;
    return new JSONObject()
        .put("entriesApplied", stats.entriesApplied())
        .put("refreshesRequested", stats.refreshesRequested())
        .put("refreshesCoalesced", stats.refreshesCoalesced())
        .put("sweepsCompleted", stats.sweepsCompleted())
        .put("sweepsFailed", stats.sweepsFailed())
        .put("databasesRefreshed", stats.databasesRefreshed())
        .put("databaseRefreshFailures", stats.databaseRefreshFailures())
        .put("lastEntryAppliedAt", stats.lastEntryAppliedAt())
        .put("lastSweepAt", stats.lastSweepAt());
  }

  private void exportMetrics(final JSONObject response, final ServerSecurityUser user) {
    final JSONObject metricsJSON = new JSONObject();
    response.put("metrics", metricsJSON);

    final JSONObject profilerJSON = Profiler.INSTANCE.toJSON();
    metricsJSON.put("profiler", profilerJSON);

    // UPDATE PROFILER RATE METRICS FOR THE 4 KEY METRICS
    for (final String metricName : RATE_TRACKED_PROFILER_METRICS) {
      if (!profilerJSON.has(metricName))
        continue;

      final JSONObject entry = profilerJSON.getJSONObject(metricName);
      final long currentCount = entry.getLong("count", 0);
      final Long prevCount = prevProfilerCounts.put(metricName, currentCount);

      if (prevCount != null) {
        final long delta = currentCount - prevCount;
        if (delta > 0)
          profilerRateMetrics.meter(metricName).hits(delta);
      }

      final ServerMetrics.Meter meter = profilerRateMetrics.meter(metricName);
      entry.put("reqPerMinLastMinute", meter.getRequestsPerSecondInLastMinute() * 60F);
      entry.put("reqPerMinSinceLastTime", meter.getRequestsPerSecondSinceLastAsked() * 60F);
    }

    // HTTP METERS WITH PROPER RATE TRACKING
    final JSONObject metersJSON = new JSONObject();
    metricsJSON.put("meters", metersJSON);

    final MeterRegistry registry = Metrics.globalRegistry;

    registry.getMeters().stream()
        .filter(meter -> meter.getId().getName().startsWith("http."))
        .forEach(meter -> {
          final String name = meter.getId().getName();
          final double currentCount = meter.measure().iterator().next().getValue();
          final Double prevCount = prevHttpCounts.put(name, currentCount);

          if (prevCount != null) {
            final long delta = Math.round(currentCount - prevCount);
            if (delta > 0)
              httpRateMetrics.meter(name).hits(delta);
          }

          final ServerMetrics.Meter rateMeter = httpRateMetrics.meter(name);
          metersJSON.put(name,
              new JSONObject().put("count", currentCount)
                  .put("reqPerMinLastMinute", rateMeter.getRequestsPerSecondInLastMinute() * 60F)
                  .put("reqPerMinSinceLastTime", rateMeter.getRequestsPerSecondSinceLastAsked() * 60F)
          );
        });

    // EXECUTOR POOL GAUGES (registered by PoolMetrics on the global Micrometer registry).
    // Grouped under metrics.executors.<pool> -> {<gauge>: value, ...} so dashboards can show
    // the QueryEngineManager pool and the SparseVectorScoringPool side by side. Each gauge is
    // current-value (gauge semantics), not rate-tracked: caller-runs fallbacks is exposed as a
    // cumulative count and downstream tools (Prometheus rate(), etc.) can derive a rate.
    metricsJSON.put("executors", buildExecutorsJSON(registry));

    // PER-INDEX SPARSE VECTOR COUNTERS. One row per logical TypeIndex aggregated across all
    // per-bucket sub-indexes; surfaced on the Studio Server tab so operators can see compaction
    // lag (memtable not draining) and segment-count growth without log-grepping. The shape is
    // {dbName: {indexName: {memtablePostings, segmentCount, totalPostings}}}.
    metricsJSON.put("sparseVectorIndexes", buildSparseVectorIndexesJSON(user));

    int serverEventsSummaryErrors = 0;
    int serverEventsSummaryWarnings = 0;
    int serverEventsSummaryInfo = 0;
    int serverEventsSummaryHints = 0;

    final JSONArray events = httpServer.getServer().getEventLog().getCurrentEvents();
    for (int i = 0; i < events.length(); i++) {
      final JSONObject event = events.getJSONObject(i);
      switch (event.getString("type")) {
      // The names of ServerEventLog.EVENT_TYPE: the most serious one is CRITICAL, there is no ERROR
      case "CRITICAL" -> serverEventsSummaryErrors++;
      case "WARNING" -> serverEventsSummaryWarnings++;
      case "INFO" -> serverEventsSummaryInfo++;
      case "HINT" -> serverEventsSummaryHints++;
      }
    }

    final JSONObject eventsJSON = new JSONObject();
    eventsJSON.put("errors", serverEventsSummaryErrors);
    eventsJSON.put("warnings", serverEventsSummaryWarnings);
    eventsJSON.put("info", serverEventsSummaryInfo);
    eventsJSON.put("hints", serverEventsSummaryHints);

    metricsJSON.put("events", eventsJSON);

  }

  private void exportSettings(final JSONObject response, final ServerSecurityUser user) {
    final ContextConfiguration srvCfg = httpServer.getServer().getConfiguration();
    final Set<String> contextKeys = srvCfg.getContextKeys();

    final List<Map<String, Object>> settings = new ArrayList<>();
    for (GlobalConfiguration cfg : GlobalConfiguration.values()) {
      if (cfg.getScope() != GlobalConfiguration.SCOPE.DATABASE) {
        // Redaction is GlobalConfiguration.publishableValue's, the single source of truth for it: isHidden()
        // masks a secret setting whole (which is what closed GHSA-46hj-24h4-j8gf for arcadedb.ha.clusterToken),
        // and arcadedb.server.defaultDatabases, whose value EMBEDS credentials without being one, keeps its
        // database and user names while its passwords are replaced. That last one is shown to the server administrator
        // only (ServerControlPlane.publishableSettingValue).
        final Map<String, Object> map = new LinkedHashMap<>();
        map.put("key", cfg.getKey());
        // The EFFECTIVE value, resolved through this server's overlay, not the process-wide enum (issue #7784).
        // ContextConfiguration.setValue writes the overlay and never touches the enum, so a setting overridden by
        // the server configuration file, by the embedding application or live by SET SERVER SETTING was rendered
        // at the enum's value - next to "overridden": true, and equal to "default", a response contradicting
        // itself on its own terms while every handler ran on the other number. Same resolution the DATABASE-scope
        // sibling in FetchFromSchemaDatabaseStep already uses; "default" stays on the enum's declared default.
        map.put("value", ServerControlPlane.publishableSettingValue(cfg, srvCfg.getValue(cfg), user));
        map.put("description", cfg.getDescription());
        map.put("overridden", contextKeys.contains(cfg.getKey()));
        map.put("default", cfg.publishableValue(cfg.getDefValue()));
        settings.add(map);
      }
    }
    response.put("settings", settings);
  }

  /**
   * Walks every open server database and emits one entry per database whose value is the
   * {@link LSMSparseVectorIndexMetrics#buildJSON} snapshot for that database. Databases without
   * any sparse-vector index produce an empty inner object - Studio hides the card when the
   * outer object is empty (no databases have any sparse indexes).
   * <p>
   * Per-database lookups are guarded so that a database being concurrently dropped (and
   * therefore throwing on {@code getDatabase(name)}) cannot fail the entire {@code /server}
   * metrics response. The skipped row is logged at {@code FINE} so the next scrape, when the
   * database is either fully back or fully gone, has a clean signal again.
   * <p>
   * <b>Cost.</b> Called on every {@code /api/v1/server} scrape; cost is O(databases * indexes)
   * with each index contributing a constant-time read of three counters
   * ({@link com.arcadedb.index.sparsevector.PaginatedSparseVectorEngine#totalPostings} etc.). At
   * Studio's default poll interval and typical deployments (a handful of databases each with a
   * handful of sparse indexes) the cost is negligible. Future caching could amortize it on
   * deployments with thousands of indexes per database; not worth the staleness budget today.
   */
  private JSONObject buildSparseVectorIndexesJSON(final ServerSecurityUser user) {
    final JSONObject byDatabase = new JSONObject();
    for (final String dbName : filterAuthorizedDatabases(user, httpServer.getServer().getDatabaseNames())) {
      try {
        // Use the {@code allowLoad=false} variant so a database that was unloaded between
        // getDatabaseNames() and getDatabase() does NOT get re-opened by the metrics scrape.
        // Forcing a load on every poll would convert {@code /server} into a database-open
        // workload at Studio's poll cadence; the metrics card legitimately has no opinion on
        // databases that are not currently in memory.
        final ServerDatabase db = httpServer.getServer().getDatabase(dbName, false, false);
        final JSONObject indexes = LSMSparseVectorIndexMetrics.buildJSON(db,
            user == null ? null : user.getDatabaseUser(db));
        if (indexes.length() > 0)
          byDatabase.put(dbName, indexes);
      } catch (final RuntimeException e) {
        LogManager.instance().log(this, Level.FINE,
            """
            Skipping sparse-vector metrics for database '%s' (likely being dropped, reopened, or \
            concurrently unloaded): %s""",
            dbName, e.getMessage());
      }
    }
    return byDatabase;
  }

  /**
   * Walks the Micrometer registry collecting every gauge whose name starts with
   * {@code arcadedb.executor.} and groups them by their {@code pool} tag into a JSON object of
   * the shape Studio's {@code studio-server.js} expects:
   * <pre>{
   *   "query":         { "pool.size": 2, "pool.active": 0, "queue.depth": 0, ... },
   *   "sparse_vector": { "pool.size": 2, "pool.active": 0, "queue.depth": 0, ... }
   * }</pre>
   * Extracted as a static helper so the JSON shape can be unit-tested without booting an HTTP
   * server.
   */
  public static JSONObject buildExecutorsJSON(final MeterRegistry registry) {
    final JSONObject executorsJSON = new JSONObject();
    registry.getMeters().stream()
        .filter(meter -> meter.getId().getName().startsWith("arcadedb.executor."))
        .forEach(meter -> {
          final String poolTag = meter.getId().getTag("pool");
          if (poolTag == null)
            return;
          // Strip the "arcadedb.executor." prefix so the JSON key is the bare gauge name.
          final String shortName = meter.getId().getName().substring("arcadedb.executor.".length());
          final double value = meter.measure().iterator().next().getValue();
          if (!executorsJSON.has(poolTag))
            executorsJSON.put(poolTag, new JSONObject());
          executorsJSON.getJSONObject(poolTag).put(shortName, value);
        });
    return executorsJSON;
  }
}
