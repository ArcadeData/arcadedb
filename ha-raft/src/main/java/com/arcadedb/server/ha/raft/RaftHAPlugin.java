/*
 * Copyright 2021-present Arcade Data Ltd (info@arcadedata.com)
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
package com.arcadedb.server.ha.raft;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.server.ha.raft.PostSecuritySeedHandler.DeclaredPeerHttpAddress;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.ServerControlPlane;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.ServerException;
import com.arcadedb.server.monitor.HAReplicationStatsProvider;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.PluginRoutes;
import com.arcadedb.server.http.handler.LeaderDial;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.utility.CodeUtils;
import com.arcadedb.utility.DedicatedThreadPool.PoolStats;

import io.undertow.util.Methods;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;

import com.arcadedb.database.DatabaseInternal;

import java.io.Closeable;
import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.logging.Level;

/**
 * ServerPlugin implementation that bootstraps the Raft-based HA subsystem.
 * Discovered via Java ServiceLoader when either {@code HA_ENABLED=true} or
 * {@code HA_SERVER_LIST} is non-blank (a configured server list implies HA intent).
 */
public class RaftHAPlugin implements HAServerPlugin, HAReplicationStatsProvider {

  private          ArcadeDBServer       server;
  private          ContextConfiguration configuration;
  // Read by concurrent HTTP worker threads (e.g. the readiness probe via getReadinessSignal) while it is
  // (re)assigned by the server startup/shutdown thread, so the reference must be published with volatile.
  private volatile RaftHAServer         raftHAServer;
  // The cluster token of the Raft server this plugin stopped, kept so the node goes on recognising its peers for the
  // rest of its shutdown (issue #9554): ArcadeDBServer stops HA before the HTTP listener, and a forward still reaching
  // the node in between must get the retryable "not the leader" answer, not 401 "Invalid cluster token". The token
  // never changes for the life of the process, so the kept value cannot go stale.
  private volatile String               stoppedClusterToken;
  // Whether that token was in force when the Raft server stopped
  private volatile boolean              stoppedClusterTokenInForce = true;

  // The threads inside awaitLeaderCommitApplied right now (issue #11739): what a test reads to know a forwarded command is
  // waiting for this node to apply it, instead of looking for the method on the stacks of every thread of the JVM
  private final AtomicInteger localWaiters = new AtomicInteger();

  // Databases already warned about single-bucket types, so the diagnostic is logged once per
  // database per plugin lifetime instead of on every (re)wrap.
  private final Set<String> warnedSingleBucketDatabases = ConcurrentHashMap.newKeySet();

  /** Serializes this node's cluster-wide creates, see {@link #createDatabaseInCluster}. */
  private final Object createDatabaseLock = new Object();

  /** The route {@link #shutdownRemoteServer} posts its {@code shutdown} command to. */
  static final String SERVER_COMMAND_ROUTE = "/api/v1/server";

  /** The one command {@link #shutdownRemoteServer} sends. */
  private static final String SHUTDOWN_COMMAND_BODY = "{\"command\":\"shutdown\"}";

  /** How often a cluster that cannot use the #7509 compare-and-set may say so. */
  private static final long SECURITY_PRECONDITION_WITHHELD_LOG_THROTTLE_MS = 5 * 60_000L;

  // Not MembershipSecuritySeeder.EMPTY_POOL_STATS: that one reports a one-slot queue, which these pools do not have.
  /** What an HA executor row reads while its owner is not running: no worker, nothing queued, no capacity reported. */
  private static final PoolStats IDLE_POOL_STATS = new PoolStats(0, 0, 0, 0, 0L, 0L, 0L);

  // When the "security changes are replicating without the concurrency check" line was last logged.
  private volatile long lastSecurityPreconditionWithheldLog;

  // Handlers registered by registerAPI() that own a background executor. A fresh RaftHAPlugin
  // instance (and thus fresh handler instances) is created by PluginManager on every server
  // start, so stopService() must close the ones THIS instance created rather than relying on any
  // static/shared state (issue #5890). Unlike raftHAServer above, plain (non-volatile) fields:
  // registerAPI() (called from the thread that invoked ArcadeDBServer.start()) and stopService()
  // (which can run on that same thread OR on the JVM shutdown-hook thread via stopFromShutdownHook())
  // are never concurrent with each other, but the reason is ArcadeDBServer.lifecycleLock - a
  // ReentrantLock wrapping startInternal()/stopInternal() - giving a happens-before edge across
  // threads, not thread confinement. Safe only as long as that lock still wraps both paths.
  private SnapshotHttpHandler       snapshotHttpHandler;
  private PostVerifyDatabaseHandler postVerifyDatabaseHandler;

  // The executor-pool rows of the executors the HA layer owns: the two security workers (issue #7856) and the
  // state machine's and RaftHAServer's other per-instance pools (issue #8856). Same lifecycle as the handlers above:
  // filled by startService(), closed and emptied by the first of stopService()'s two calls.
  private final List<Closeable> haPoolMetrics = new ArrayList<>(8);

  /**
   * Test-only: runs at the start of {@link #startService()} on the server being started, before this plugin has
   * touched anything. Lets a test hold a starting node in the window between its network listeners accepting
   * requests and its databases being wrapped for replication (issue #8270), which in-process lasts a few
   * milliseconds and in a container half a second.
   * <p>
   * JVM-wide, like the other test hooks of this module: every in-process server of a test sees it, so a test must
   * filter on the server it is handed and clear the hook in a {@code finally}. It assumes no other test starts a
   * server in the same JVM concurrently, which holds as long as this module's tests run serially.
   */
  static volatile Consumer<ArcadeDBServer> TEST_BEFORE_START_HOOK = null;

  @Override
  public void configure(final ArcadeDBServer arcadeDBServer, final ContextConfiguration configuration) {
    this.server = arcadeDBServer;
    this.configuration = configuration;
    // The HA verbose level is SCOPE.SERVER and HALog caches it in a static, so it has to be handed the server's
    // configuration here - otherwise the first log call caches whatever a -D happened to say (issue #7233).
    HALog.configure(configuration);
  }

  /**
   * Installs the Raft server this plugin delegates to, without going through {@code startService()} and a real
   * Ratis cluster.
   * <p>
   * Package-private and test-only, the same seam {@code RaftHAServer.setCapabilityProber} is. It exists so the
   * #7511 interlock can be driven through the method an operator's request actually reaches - the HTTP and gRPC
   * control planes both end at {@code replicateSecurityGroups} / {@code replicateSecurityApiTokens} - rather than
   * only through the gate helper those two call. A gate nothing calls is a gate that is not there, and only a test
   * of the caller can tell the difference.
   */
  // @VisibleForTesting
  void setRaftHAServer(final RaftHAServer raftHAServer) {
    this.raftHAServer = raftHAServer;
  }

  @Override
  public PluginInstallationPriority getInstallationPriority() {
    return PluginInstallationPriority.AFTER_HTTP_ON;
  }

  /**
   * Raft activates on classpath presence whenever high availability is requested, explicitly via
   * {@code ha.enabled} or implicitly via a non-blank {@code ha.serverList}. A deployment that configures HA
   * must not additionally have to name this plugin in {@code SERVER_PLUGINS}.
   */
  @Override
  public boolean isAutoDiscovered(final ContextConfiguration configuration) {
    return configuration.getValueAsBoolean(GlobalConfiguration.HA_ENABLED) || configuration.isHAImplicitlyEnabled();
  }

  @Override
  public void startService() {
    if (!isRaftEnabled()) {
      HALog.log(this, HALog.TRACE, "Raft HA plugin not activated (HA not enabled)");
      return;
    }

    final Consumer<ArcadeDBServer> beforeStart = TEST_BEFORE_START_HOOK;
    if (beforeStart != null)
      beforeStart.accept(server);

    validateConfiguration();

    try {
      final RaftHAServer raft = new RaftHAServer(server, configuration);
      raftHAServer = raft;

      // Register the database wrapper so the server wraps databases with RaftReplicatedDatabase.
      // A database joining HA is also the natural point to warn (once) about single-bucket types:
      // in a cluster every write lands on the leader, so a single-bucket type serializes concurrent
      // writers on one page and drives the "Concurrent modification on page ..." retry storms.
      //
      // Installed, and the already-loaded databases re-wrapped, BEFORE the Raft server starts (issue #8270). The
      // network listeners are already accepting requests, and until the wrap a database is the plain LocalDatabase
      // the server opened, refusing writes; starting Raft first kept that window open for the whole of the start -
      // half a second on a container, in which a node refused every write it could have forwarded. The wrapper
      // needs only the constructed server: a command reaching it before the start completes is forwarded once a
      // leader is known, waiting for one within the HA forward timeout exactly as it does during an election, and a
      // transaction committed on it before then fails and is rolled back - either way nothing is applied locally
      // without going through Raft.
      server.setDatabaseWrapper(db -> {
        warnIfSingleBucketTypes(db);
        // Shared client, not one built per database (review finding on PR #7650): see RaftHAServer's
        // forwardHttpClient field javadoc.
        final RaftReplicatedDatabase wrapped = new RaftReplicatedDatabase(server, db, raft, raft.getForwardHttpClient());
        // A copy found damaged by an open after the startup scan is quarantined like one the scan found (issue #11518)
        raft.recheckOpenedDatabase(db.getName(), db);
        // A database the leader opens after its leadership hook ran owes its per-record materialized views the recovery the hook
        // made for the open ones (issue #11555)
        raft.recoverMaterializedViewsOfOpenedDatabase(db.getName(), db);
        // ...and the indexes a truncate dropped and did not create again (issue #14339)
        raft.recoverPendingIndexRebuildsOfOpenedDatabase(db.getName(), db);
        return wrapped;
      });

      // Re-wrap any databases that were already loaded before this plugin started
      server.rewrapDatabases();

      // The state machine is fully wired (server + raftHAServer) inside RaftHAServer itself, both at
      // construction and on every HealthMonitor-driven Ratis restart, so no external wiring is needed
      // here (issue #4839).
      raft.start();

      // Register this plugin as the HA implementation on the server
      server.setHA(this);

      registerPoolMetrics();

      LogManager.instance().log(this, Level.INFO, "Raft HA plugin started successfully");
    } catch (final IOException e) {
      throw new RuntimeException("Failed to start Raft HA server", e);
    }
  }

  /**
   * Hands this node's leadership to a follower before the server stops any plugin (issue #15238), see
   * {@link RaftHAServer#prepareForShutdown()}. {@link #stopService()} would do it too, but only after every plugin
   * registered later than this one has been stopped, and one of them can wait 30 s for a running backup.
   */
  @Override
  public void prepareForShutdown() {
    final RaftHAServer raft = raftHAServer;
    if (raft != null)
      raft.prepareForShutdown();
  }

  @Override
  public void stopService() {
    if (raftHAServer != null) {
      final String clusterToken = raftHAServer.getClusterToken();
      if (clusterToken != null)
        stoppedClusterToken = clusterToken;
      // Never issue leaveCluster() on shutdown: the K8s auto-leave (formerly in RaftHAServer.stop())
      // silently shrank the committed Raft membership on every pod recreation and the node was never
      // re-added (issue #5275); a duplicate leave here also caused redundant reconfig work and a
      // spurious WARNING on every pod shutdown (issue #4837). Membership changes are explicit-only:
      // POST /api/v1/cluster/leave or DELETE /api/v1/cluster/peer/<id>.
      raftHAServer.stop();
      // Read once the server has stopped: it can still change while it does
      stoppedClusterTokenInForce = raftHAServer.isClusterTokenInForce();
      raftHAServer = null;
    }
    // Clear the wrapper so databases loaded during restart don't capture a stale/null raftHAServer.
    // startService() will set a fresh wrapper and call rewrapDatabases().
    if (server != null)
      server.setDatabaseWrapper(null);

    // Close the handlers' background executors. The null-guards below are not just for the case
    // where registerAPI() never ran (e.g. a discovered-but-never-wired plugin): this same
    // stopService() is invoked TWICE on every HA-enabled shutdown - once via PluginManager.stopPlugins()
    // (RaftHAPlugin is itself a discovered ServerPlugin) and once via ArcadeDBServer.stopInternal()'s
    // direct haServer.stopService() call, since startService() above did server.setHA(this), making
    // ArcadeDBServer.haServer the very same instance. The second call must be a no-op (issue #5890).
    for (final Closeable poolMetrics : haPoolMetrics)
      CodeUtils.executeIgnoringExceptions(poolMetrics::close, "Error on removing an HA executor pool's metrics", false);
    haPoolMetrics.clear();
    if (snapshotHttpHandler != null) {
      snapshotHttpHandler.close();
      snapshotHttpHandler = null;
    }
    if (postVerifyDatabaseHandler != null) {
      postVerifyDatabaseHandler.close();
      postVerifyDatabaseHandler = null;
    }
  }

  public RaftHAServer getRaftHAServer() {
    return raftHAServer;
  }

  /**
   * Logs a one-time WARNING listing the database's single-bucket types. Single-bucket types cannot
   * spread concurrent writes (round-robin and thread both reduce to bucket 0), so under HA they
   * serialize all leader-side writers onto one page. The same diagnostic is surfaced live in
   * Studio's HA panel via {@link ClusterAlerts}. Logged once per database so a restart/rewrap does
   * not spam the log.
   */
  private void warnIfSingleBucketTypes(final DatabaseInternal db) {
    try {
      if (!warnedSingleBucketDatabases.add(db.getName()))
        return;

      // THE OPERATOR'S LOG, ANSWERED TO NO CALLER: EVERY TYPE
      final List<String> singleBucketTypes = ClusterAlerts.findSingleBucketTypes(db, null);
      if (singleBucketTypes.isEmpty())
        return;

      LogManager.instance().log(this, Level.WARNING,
          "HA database '%s' has %d type(s) backed by a single bucket: %s. In a cluster all writes "
              + "execute on the leader, so these types serialize concurrent writers on the same page and cause "
              + "MVCC retries. Add buckets to an EXISTING type with 'ALTER TYPE <name> BUCKET +<name>_1' (repeat "
              + "once per extra bucket; the bucket is created if it does not exist) and then set "
              + "'ALTER TYPE <name> BucketSelectionStrategy `thread`' to remove the contention.",
          db.getName(), singleBucketTypes.size(), singleBucketTypes);
    } catch (final RuntimeException e) {
      // Diagnostic only: never let it interfere with wrapping a database for HA.
      LogManager.instance().log(this, Level.FINE, "Single-bucket type check skipped for '%s': %s",
          db.getName(), e.getMessage());
    }
  }

  @Override
  public void replicateSecurityUsers(final String usersJsonArray) {
    // Overridden alongside the two-argument form because the interface's default for THIS one is the no-op:
    // inheriting it would make the seed paths - PostAddPeerHandler, ServerControlPlane.connectCluster - stop
    // replicating altogether.
    replicateSecurityUsers(usersJsonArray, null);
  }

  @Override
  public boolean replicateSecurityUsers(final String usersJsonArray, final String expectedFingerprint) {
    if (raftHAServer == null)
      throw new TransactionException("Raft HA server not started");

    refuseWhileRemovedFromConfiguration("user list");

    final boolean applied;
    try {
      applied = RaftHAServer.requireTransactionBroker(raftHAServer)
          .replicateSecurityUsers(usersJsonArray, preconditionEveryPeerCanRead(expectedFingerprint));
    } catch (final TransactionException e) {
      throw e;
    } catch (final Exception e) {
      throw new TransactionException("Error sending security-users entry via Raft", e);
    }
    return reportSecurityOutcome("users", applied);
  }

  /**
   * {@inheritDoc}
   * <p>
   * Gated on every peer having proved it can decode a {@code SECURITY_GROUPS_ENTRY} (issue #7511). The entry type
   * is new in 26.10.1 and a peer that cannot decode it HALTS rather than skips it, so during a rolling upgrade an
   * ungated group change turned a routine admin action into a partial outage. The gate runs before the broker is
   * handed anything, so a refusal submits nothing.
   */
  @Override
  public void replicateSecurityGroups(final String groupsJson) {
    replicateSecurityGroups(groupsJson, null);
  }

  @Override
  public boolean replicateSecurityGroups(final String groupsJson, final String expectedFingerprint) {
    if (raftHAServer == null)
      throw new TransactionException("Raft HA server not started");

    refuseWhileRemovedFromConfiguration("group document");

    SecurityEntryCapabilityGate.requireEveryPeerCanDecode(server, raftHAServer, RaftLogEntryType.SECURITY_GROUPS_ENTRY,
        "group document");
    // a seed (no fingerprint) gives the whole document to a peer that holds none of it, so every privilege in it is new to that peer
    SecurityEntryCapabilityGate.requireEveryPeerCanEnforcePrivileges(raftHAServer, groupsJson,
        expectedFingerprint != null ? groupsInForce() : null, "group document");
    // No fingerprint is the seed of a joining peer: it submits the document in force, so it is compared with nothing
    SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(server, raftHAServer,
        expectedFingerprint != null ? securityDocumentInForce(true) : null, groupsJson, "group document");

    final boolean applied;
    try {
      applied = RaftHAServer.requireTransactionBroker(raftHAServer)
          .replicateSecurityGroups(groupsJson, preconditionEveryPeerCanRead(expectedFingerprint));
    } catch (final TransactionException e) {
      throw e;
    } catch (final Exception e) {
      throw new TransactionException("Error sending security-groups entry via Raft", e);
    }
    return reportSecurityOutcome("groups", applied);
  }

  /**
   * The group or the API-token document in force on this node, for {@link SecurityEntryCapabilityGate} to tell the grants a
   * change adds from the ones it carries along (issue #15977); {@code null} when this node has no security to read.
   * <p>
   * Read here and not handed down by the caller, which derived its payload from an earlier read under the
   * {@code ServerSecurity} monitor a replicated apply does not take. An apply in between is harmless either way: a grant it
   * installed is one the cluster has committed, and a grant it removed reads as added and is refused.
   */
  private String securityDocumentInForce(final boolean groups) {
    final ServerSecurity security = server != null ? server.getSecurity() : null;
    if (security == null)
      return null;
    return groups ? security.getGroupsJsonPayload() : security.getApiTokensJsonPayload();
  }

  /**
   * {@inheritDoc}
   * <p>
   * Gated the same way {@link #replicateSecurityGroups} is, and for the same reason (issue #7511). Worth being
   * explicit that this covers a REVOCATION as well as a mint: a revoked token is not revoked anywhere if the entry
   * carrying it halts the nodes that were still serving it.
   */
  @Override
  public void replicateSecurityApiTokens(final String apiTokensJson) {
    replicateSecurityApiTokens(apiTokensJson, null);
  }

  @Override
  public boolean replicateSecurityApiTokens(final String apiTokensJson, final String expectedFingerprint) {
    if (raftHAServer == null)
      throw new TransactionException("Raft HA server not started");

    refuseWhileRemovedFromConfiguration("API-token document");

    SecurityEntryCapabilityGate.requireEveryPeerCanDecode(server, raftHAServer,
        RaftLogEntryType.SECURITY_API_TOKENS_ENTRY, "API-token document");
    SecurityEntryCapabilityGate.requireEveryPeerCanEnforcePrivileges(raftHAServer, apiTokensJson,
        expectedFingerprint != null ? apiTokensInForce() : null, "API-token document");
    SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(server, raftHAServer,
        expectedFingerprint != null ? securityDocumentInForce(false) : null, apiTokensJson, "API-token document");

    final boolean applied;
    try {
      applied = RaftHAServer.requireTransactionBroker(raftHAServer)
          .replicateSecurityApiTokens(apiTokensJson, preconditionEveryPeerCanRead(expectedFingerprint));
    } catch (final TransactionException e) {
      throw e;
    } catch (final Exception e) {
      throw new TransactionException("Error sending security-api-tokens entry via Raft", e);
    }
    return reportSecurityOutcome("API-tokens", applied);
  }

  /** The group document in force on this node, which every peer has been given, or {@code null} when there is no security. */
  // @VisibleForTesting
  String groupsInForce() {
    return server != null && server.getSecurity() != null ? server.getSecurity().getGroupsJsonPayload() : null;
  }

  /** The API-token document in force on this node, which every peer has been given, or {@code null} when there is no security. */
  // @VisibleForTesting
  String apiTokensInForce() {
    return server != null && server.getSecurity() != null ? server.getSecurity().getApiTokensJsonPayload() : null;
  }

  /**
   * Refuses a security entry, retryably, while this node is no longer a member of the Raft configuration (issue #9589,
   * the security half of #9510).
   * <p>
   * A removed node's Raft client still reaches the leader, which accepts an entry from a non-member and commits it on
   * every member, while this node's own division receives nothing more. A user created, a group changed or an API token
   * revoked here was therefore in force on every node of the cluster except the one that answered the request, and the
   * caller waited out the local apply before being told so. Refused before anything is submitted - and before the
   * #7511 capability gate, whose probe round would be paid for nothing - the caller retries on a member of the cluster,
   * or here once the node has been added back.
   * <p>
   * The seed form (no fingerprint) is refused too, deliberately rather than by accident. Since issues #7531 and #7834
   * every seed runs on the LEADER's {@code MembershipSecuritySeeder}, never on the node being admitted, so this cannot
   * refuse a join; a node outside the configuration submitting one would commit documents everywhere but here, exactly
   * like an operator's change. {@code ServerSecurity.seedSecurityStateClusterWide} reports a refused document as failed
   * and retries it within its budget.
   */
  private void refuseWhileRemovedFromConfiguration(final String document) {
    final RaftHAServer raft = raftHAServer;
    if (raft != null && raft.isRemovedFromConfiguration())
      throw new NeedRetryException("Cannot replicate the security " + document + " from this server: it is not a member "
          + "of the Raft cluster's configuration any more (it left or was removed), so it receives no entries and the "
          + "change would apply on every other server but not here. Send the request to a server of the cluster, or add "
          + "this server back to it");
  }

  /**
   * The precondition to actually write, which is {@code expectedFingerprint} only while EVERY peer has advertised
   * that it can read one (issue #7509), and null otherwise.
   * <p>
   * This is the gate {@code RaftLogEntryCodec}'s own javadoc demands of any new optional section, and it is not a
   * formality here. A peer that predates the section skips it and installs the document unconditionally, so an
   * ungated precondition during a rolling upgrade would have the losing entry REFUSED on the upgraded nodes and
   * APPLIED on the older one - the security state of the cluster diverging, which is worse than the lost update
   * #7509 is about, because the same credentials then resolve differently depending on which node answers.
   * Withholding the precondition instead keeps the pre-#7509 behaviour uniformly until the last node is upgraded,
   * at which point the compare-and-set starts working on its own with no operator step.
   * <p>
   * Read per submission rather than cached, exactly as {@code RaftReplicatedDatabase.schemaDeltaEnabled} reads it:
   * a peer that stops answering stops receiving preconditions from the next mutation on, and one that finishes
   * upgrading starts receiving them without a leader restart.
   * <p>
   * <b>Asked through {@link RaftHAServer#peersMissingCapabilityNow} and not the cached
   * {@link RaftHAServer#peersMissingCapability}</b> (issue #7559). The background capability monitor used to run
   * on the LEADER only - {@code startCapabilityMonitor} was called from {@code startLagMonitor} on gaining
   * leadership and stopped on losing it - because #7219's only consumer was the leader-side schema-delta
   * decision, where the leader is the only writer. Issue #7549 has since moved it onto every node, started with
   * the server and stopped only at shutdown, so a follower's cache is normally as warm as a leader's and the
   * ask-now round below is the cold-start case rather than the ordinary one. It still has to be the ask-now
   * variant: a node whose first round has not landed yet would otherwise read an empty cache and reach the wrong
   * verdict. A security entry is not a schema delta: any node can submit one. When #7559 was written the REST
   * group and API-token routes did not forward to the leader, so they reached here on a FOLLOWER, and reading the
   * cache there named every peer as missing and dropped the precondition silently. Since issue #8109 the client
   * entry points run on the leader: the REST user, group and API-token routes and {@code POST /api/v1/server}
   * forward, the gRPC admin RPCs refuse off-leader, and openCypher {@code CREATE USER} / {@code ALTER USER} /
   * {@code DROP USER} reach {@code SecurityManager} only after {@code RaftReplicatedDatabase.command} has forwarded
   * the non-idempotent statement. A submission can still be decided off the leader - when leadership moves between
   * the forward and the submit, or from host code (a JavaScript/Java trigger or function) calling a public
   * {@code ServerSecurity} cluster-wide mutator directly on a follower (issue #8405; the {@code SecurityManager}
   * entry points refuse off-leader since issue #8370) - which is why this is still the ask-now variant and not the
   * cache.
   * <p>
   * The ask-now variant also answers the harder half (issue #7540, absorbed into #7559): the verdict has to be the
   * SAME on every node that might submit the same mutation. Two nodes disagreeing is not a lost update, it is a
   * losing entry refused where a precondition is read and applied where it is not - divergent security state.
   * <p>
   * It costs a bounded, sequential probe round, paid only when the local cache is not already a full "yes" - so
   * never on a warm leader - and only for a submission that actually carries a fingerprint, so no seed path
   * ({@code PostAddPeerHandler}, {@code ServerControlPlane.connectCluster}, {@code ServerSecurity}'s bootstrap
   * republish) pays for it at cluster formation, when peers are least likely to answer. For the two gated
   * documents the round has just been run by {@link SecurityEntryCapabilityGate}, so this call finds a warm cache
   * and dials nothing.
   * <p>
   * <b>The round has an off switch, and it is the #7511 gate's</b> (issue #8109, absorbing #7827). A peer that is
   * DOWN keeps the cached answer short of a full "yes", so every fingerprinted submission pays the round -
   * {@link PeerCapabilityRegistry#PROBE_TIMEOUT_MS} per unreachable peer, with the {@code ServerSecurity} monitor
   * held - and the next user change on the node waits behind it. {@code arcadedb.ha.securityEntryCapabilityGate=false}
   * is already what an operator sets when a node that cannot be probed is known to be fine, and it already stops the
   * gated documents' round; with it off, this decision reads the cached answer too, which the capability monitor
   * keeps current on every node (issue #7549). The direction that costs is the safe one: a cache that is not a full
   * "yes" withholds the precondition, which is the pre-#7509 behaviour, never a divergence.
   */
  // @VisibleForTesting - HaSecurityMutationRoutingIT (#7559) drives this decision on a real follower
  String preconditionEveryPeerCanRead(final String expectedFingerprint) {
    if (expectedFingerprint == null)
      return null;
    return preconditionForPeers(expectedFingerprint, SecurityEntryCapabilityGate.gateEnabled(server) ?
        raftHAServer.peersMissingCapabilityNow(PeerCapabilities.SECURITY_PRECONDITION) :
        raftHAServer.peersMissingCapability(PeerCapabilities.SECURITY_PRECONDITION));
  }

  /**
   * The decision {@link #preconditionEveryPeerCanRead} makes, separated from the peer lookup it makes it on so it
   * can be driven directly: a precondition is written only when NO peer is missing the capability.
   * Package-private for tests.
   */
  String preconditionForPeers(final String expectedFingerprint, final List<String> peersMissingTheCapability) {
    if (expectedFingerprint == null)
      return null;
    if (peersMissingTheCapability.isEmpty())
      return expectedFingerprint;

    logSecurityPreconditionWithheld(peersMissingTheCapability);
    return null;
  }

  /**
   * Reports, at most once per {@link #SECURITY_PRECONDITION_WITHHELD_LOG_THROTTLE_MS}, that the compare-and-set is
   * not engaged and WHICH peers are the reason.
   * <p>
   * Silence would put an operator back where issue #7509 found them: believing concurrent security changes are safe
   * while they are not. Throttled because a cluster left half-upgraded is a steady state, not an event.
   */
  private void logSecurityPreconditionWithheld(final List<String> peersMissingTheCapability) {
    final long now = System.currentTimeMillis();
    if (now - lastSecurityPreconditionWithheldLog < SECURITY_PRECONDITION_WITHHELD_LOG_THROTTLE_MS)
      return;
    // Racy by design: two administrators crossing the window at the same instant cost one duplicate line.
    lastSecurityPreconditionWithheldLog = now;
    LogManager.instance().log(this, Level.INFO,
        "Security changes are replicating WITHOUT the concurrency check of issue #7509: peer(s) %s have not "
            + "advertised the '%s' capability, so a precondition could not be read there. Until they are upgraded "
            + "or reachable again, two security changes made on two nodes at the same time can still lose one of "
            + "them - the pre-#7509 behaviour. Nothing has to be turned on afterwards; the check resumes by itself.",
        peersMissingTheCapability, PeerCapabilities.SECURITY_PRECONDITION);
  }

  /**
   * Logs the outcome of a security entry (issue #7509).
   * <p>
   * The catch-up wait a refused submitter needs before it retries is deliberately NOT done here: this method runs
   * with the caller's {@code ServerSecurity} monitor held, and that monitor is shared by every cluster-wide
   * security mutation on the node. {@link #awaitLocalApply()} is called instead by
   * {@code ServerSecurity.awaitSupersededChange}, outside the monitor.
   */
  private boolean reportSecurityOutcome(final String document, final boolean applied) {
    if (applied) {
      LogManager.instance().log(this, Level.INFO, "Security %s entry committed via Raft", document);
      return true;
    }

    LogManager.instance().log(this, Level.INFO,
        "Security %s entry was refused: the document changed between this node's read and the apply, so the "
            + "caller retries against the current document", document);
    return false;
  }

  /**
   * Waits, bounded by {@code arcadedb.ha.quorumTimeout}, for this node's state machine to catch up with the
   * committed log (issue #7509). Best-effort: {@code waitForLocalApply()} returns rather than failing when the
   * deadline passes. Safe to block in, because the state-machine apply thread never takes the
   * {@code ServerSecurity} monitor - and the caller does not hold it here anyway.
   */
  @Override
  public void awaitLocalApply() {
    final RaftHAServer raft = raftHAServer;
    if (raft != null)
      raft.waitForLocalApply();
  }

  @Override
  public void requireCurrentSecurityDocuments() {
    final RaftHAServer raft = raftHAServer;
    final ArcadeStateMachine stateMachine = raft != null ? raft.getStateMachine() : null;
    if (stateMachine == null)
      throw new NeedRetryException("Raft HA server not started");
    final String refusal = stateMachine.awaitSecuritySeedAllowed();
    if (refusal != null)
      throw new NeedRetryException(refusal);
  }

  /**
   * Submits the install-database entry and waits for THIS node's apply of it, which is what creates the database here, as it
   * does on every other node (issue #11848). Nothing is created before the entry commits, so an entry the cluster never
   * commits leaves no database on any node, the submitting one included, and one that commits after the wait gave up
   * creates the database everywhere through the same apply.
   * <p>
   * The name is checked first, as a local create checks it, and the check, the submit and the wait run under
   * {@link #createDatabaseLock}: the apply skips an install of a database already present, so two creates of one name on this
   * node would otherwise both pass the check and both report the database as created by them.
   * <p>
   * Holding the lock across the submit and the strict apply wait is deliberate: releasing it after the submit would let a second
   * create of the name pass the check before the first entry applied. The cost is that a create waiting on a slow quorum (up to
   * about twice {@code HA_QUORUM_TIMEOUT}) delays every other create on this node, which is acceptable for an operation this
   * rare and this far from any read or write path.
   * <p>
   * A strict wait that gives up is reported as a {@link TransactionException}, as {@code createInReplicas} and the drop report
   * theirs: the entry is already committed and creates the database everywhere when this node applies it, so a caller that sees
   * the failure checks for the database before it retries.
   * <p>
   * No leader-exclusive window ({@code ArcadeStateMachine.beginLeaderExclusive}), unlike the install of an existing database:
   * that window orders the entry after the transactions of the database the log already accepted, and a database that does not
   * exist yet has none.
   */
  @Override
  public boolean createDatabaseInCluster(final String databaseName) {
    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      throw new NeedRetryException("Database '" + databaseName + "' was not created: the Raft HA server is not available "
          + "(the server may be restarting)");
    if (raft.isRemovedFromConfiguration())
      throw new NeedRetryException("Database '" + databaseName + "' cannot be created on this server: it is not a member of the "
          + "Raft cluster's configuration any more (it left or was removed), so it receives no entries and could not apply this "
          + "one. Send the request to a server of the cluster, or add this server back to it");

    final long appliedIndex;
    synchronized (createDatabaseLock) {
      server.checkDatabaseCanBeCreated(databaseName);
      try {
        appliedIndex = RaftHAServer.requireTransactionBroker(raft).replicateInstallDatabase(databaseName, false);
        raft.waitForAppliedIndex(databaseName, appliedIndex, true);
      } catch (final TransactionException | NeedRetryException e) {
        throw e;
      } catch (final Exception e) {
        throw new TransactionException("Error creating database '" + databaseName + "' via Raft", e);
      }
    }
    LogManager.instance().log(this, Level.INFO, "Database '%s' created through the install-database entry at index %d",
        databaseName, appliedIndex);
    return true;
  }

  @Override
  public boolean awaitLeaderCommitApplied() {
    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      return true;
    localWaiters.incrementAndGet();
    try {
      // One deadline, the quorum timeout, for both phases. The leader's commit index, confirmed by a ReadIndex round: at or past
      // every entry committed before this call, whichever node leads by now. Then the lenient apply wait on what is left of the
      // deadline, which gives up at once inside a snapshot resync gap
      final long budgetMs = raft.getQuorumTimeout();
      final long startNanos = System.nanoTime();
      final long leaderCommitIndex = raft.fetchReadIndex(false, budgetMs);
      final long remainingMs = budgetMs - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
      if (remainingMs > 0)
        raft.waitForAppliedIndex(leaderCommitIndex, false, remainingMs);
      return raft.getTrustedAppliedIndex() >= leaderCommitIndex;
    } catch (final RuntimeException e) {
      // Best effort: the caller's command is done on the leader whatever happens here
      HALog.log(this, HALog.DETAILED, "Could not wait for this server to apply the leader's commit index: %s", e.getMessage());
      return false;
    } finally {
      localWaiters.decrementAndGet();
    }
  }

  /** How many threads wait in {@link #awaitLeaderCommitApplied} right now. */
  // @VisibleForTesting
  int localWaiters() {
    return localWaiters.get();
  }

  @Override
  public void holdReplicatedWritesForRestore(final String databaseName) {
    final RaftHAServer raft = raftHAServer;
    if (raft != null)
      raft.holdForRestore(databaseName);
  }

  @Override
  public void ensureReplicatedWritesHeldForRestore(final String databaseName) {
    final RaftHAServer raft = raftHAServer;
    if (raft != null)
      raft.ensureRestoreHoldStands(databaseName);
  }

  @Override
  public void releaseReplicatedWritesForRestore(final String databaseName) {
    final RaftHAServer raft = raftHAServer;
    if (raft != null)
      raft.releaseRestoreHold(databaseName);
  }

  @Override
  public void registerAPI(final HttpServer httpServer, final PluginRoutes routes) {
    // Every route is declared with its method, so any other method is answered 405 before a handler runs: these
    // operations change the cluster, and GET is the method link prefetchers, crawlers and a browser replaying the
    // operator's cached credentials send (issue #10157).
    // Always register the endpoint - it returns 503 when Raft is not yet started.
    // Note: registerAPI is called before configure()/startService() for AFTER_HTTP_ON plugins,
    // so isRaftEnabled() cannot be checked here.
    routes.get("/api/v1/cluster", new GetClusterHandler(httpServer, this));
    LogManager.instance().log(this, Level.INFO, "Raft cluster status endpoint registered at /api/v1/cluster");
    // Close a previous handler before replacing it: registerAPI() is expected to run once per plugin
    // instance (a fresh RaftHAPlugin is created on every server start), but closing defensively here
    // means a repeated call can never re-leak the executor regardless of that caller-side invariant
    // (issue #5890).
    if (snapshotHttpHandler != null)
      snapshotHttpHandler.close();
    snapshotHttpHandler = new SnapshotHttpHandler(httpServer);
    routes.prefix(Methods.GET, "/api/v1/ha/snapshot/", snapshotHttpHandler);
    LogManager.instance().log(this, Level.INFO, "Raft snapshot endpoint registered at /api/v1/ha/snapshot/{database}");
    routes.post("/api/v1/cluster/peer", new PostAddPeerHandler(httpServer, this));
    routes.prefix(Methods.DELETE, "/api/v1/cluster/peer/", new DeletePeerHandler(httpServer, this));
    routes.post("/api/v1/cluster/leader", new PostTransferLeaderHandler(httpServer, this));
    routes.post("/api/v1/cluster/stepdown", new PostStepDownHandler(httpServer, this));
    routes.post("/api/v1/cluster/leave", new PostLeaveHandler(httpServer, this));
    // Same defensive close as snapshotHttpHandler above (issue #5890).
    if (postVerifyDatabaseHandler != null)
      postVerifyDatabaseHandler.close();
    postVerifyDatabaseHandler = new PostVerifyDatabaseHandler(httpServer, this);
    routes.prefix(Methods.POST, "/api/v1/cluster/verify/", postVerifyDatabaseHandler);
    routes.prefix(Methods.POST, "/api/v1/cluster/resync/", new PostResyncDatabaseHandler(httpServer, this));
    // Issue #8641: the operator's audited override of a leader's refusal to reopen a closed copy it cannot verify.
    routes.prefix(Methods.POST, PostAcceptCopyHandler.ROUTE, new PostAcceptCopyHandler(httpServer, this));
    // Issue #9449: the operator's audited override of a quarantine a sole voter can never resync away.
    routes.prefix(Methods.POST, PostAcceptDivergedHandler.ROUTE, new PostAcceptDivergedHandler(httpServer, this));
    // Issue #9498: the same override for the node-wide stale-snapshot read floor (issue #6111).
    routes.post(PostAcceptStaleSnapshotHandler.ROUTE, new PostAcceptStaleSnapshotHandler(httpServer, this));
    // Issue #4147: pre-bootstrap state RPC, used by the bootstrap leader at first cluster
    // formation to collect each peer's (fingerprint, lastTxId) per database.
    routes.post("/api/v1/cluster/bootstrap-state", new PostBootstrapStateHandler(httpServer, this));
    // Issue #7219: peer-capability advertisement RPC, polled by the leader so it can decide for itself whether
    // an optional wire-format section is safe to write. A node predating this route answers 404, and that 404 is
    // the answer - see PostCapabilitiesHandler.
    routes.post("/api/v1/cluster/capabilities", new PostCapabilitiesHandler(httpServer, this));
    // Issues #7833/#7834: the one place a cluster security seed is asked for - by the node that admitted a peer
    // and wants the outcome to report, and by a node that came back still a member and has to be put back in
    // step. Both reach the leader's single seeder through it.
    routes.post(PostSecuritySeedHandler.ROUTE, new PostSecuritySeedHandler(httpServer, this));
    LogManager.instance().log(this, Level.INFO, "Raft cluster management endpoints registered");
  }

  /**
   * {@inheritDoc}
   * <p>
   * Delegated to {@link ClusterSecuritySeedQuery}, which runs the seed here when this node is the leader and
   * dials the leader otherwise. See {@link PostSecuritySeedHandler} for why there is exactly one seeder.
   */
  @Override
  public Optional<List<String>> seedSecurityStateForAdmission(final String admittedPeer) throws IOException {
    return Optional.of(ClusterSecuritySeedQuery.seedForAdmission(server, this, admittedPeer));
  }

  /**
   * {@link #seedSecurityStateForAdmission(String)} carrying the HTTP address a {@code connect cluster} declared for the
   * admitted peer, so the leader records it before its seed probes the peer (issue #8689). Package-private: the
   * declaration is a Raft detail, and the {@code HAServerPlugin} contract has no field for it.
   */
  // @VisibleForTesting
  Optional<List<String>> seedSecurityStateForAdmission(final String admittedPeer,
      final DeclaredPeerHttpAddress declared) throws IOException {
    return Optional.of(ClusterSecuritySeedQuery.seedForAdmission(server, this, admittedPeer, declared));
  }

  @Override
  public boolean isLeader() {
    return raftHAServer != null && raftHAServer.isLeader();
  }

  /** See {@link IdleDatabaseClose#close}. */
  @Override
  public boolean closeIdleDatabase(final String databaseName, final ServerDatabase database, final BooleanSupplier close) {
    final RaftHAServer s = raftHAServer;
    final ArcadeStateMachine sm = s != null ? s.getStateMachine() : null;
    return sm != null && sm.idleClose.close(databaseName, database, close);
  }

  @Override
  public String getForwardRefusal() {
    final RaftHAServer raft = raftHAServer;
    return raft != null ? raft.getForwardRefusal() : null;
  }

  /** Asks every peer about its copy first (issue #8605); see {@link UnverifiedClosedCopyCheck}. */
  @Override
  public String refuseToReopenUnverifiedClosedCopy(final String databaseName) {
    final RaftHAServer s = raftHAServer;
    if (s == null)
      return "the HA layer of this server has not started yet";
    return s.getUnverifiedClosedCopyCheck().check(databaseName);
  }

  /** Lifts a quarantine a sole voter can never resync away (issue #9449); see {@link #acceptDivergedDatabase(ArcadeStateMachine, boolean, String, String, String)}. */
  @Override
  public JSONObject acceptDivergedDatabase(final String databaseName, final String acceptedBy) throws IOException {
    final RaftHAServer s = raftHAServer;
    final ArcadeStateMachine sm = s != null ? s.getStateMachine() : null;
    if (sm == null)
      throw new ServerControlPlane.OperationNotAvailableException("The HA layer of this server has not started yet");
    // The name comes from a request (HTTP path, gRPC field): the server's own rule, with the check of the resolved path
    server.checkDatabaseNameIsValid(databaseName);
    // A sole voter has no peer to resync from (issue #9449); nor has a node whose every peer holds the same database
    // quarantined (issue #9553): there, accepting one copy is the way out the all-voters-quarantined alert names.
    boolean noResyncSource = s.isSoleVoter();
    if (!noResyncSource && s.isQuarantinedOnEveryVoter(databaseName)) {
      // The registry can be one poll behind: confirm with every voter now, so a copy another node has just accepted
      // cannot be overridden by a second accept here (review on PR #9567)
      final String refusal = s.refuseUnlessNoOtherVoterServesNow(databaseName);
      if (refusal != null)
        throw new ServerControlPlane.OperationNotAvailableException("Database '" + databaseName + "': every voter was "
            + "last reported holding it quarantined, but asked now, " + refusal + ". Nothing was lifted: if a voter "
            + "serves it, this node resyncs from it once it leads; otherwise retry once every voter answers");
      noResyncSource = true;
    }
    return acceptDivergedDatabase(sm, noResyncSource, server.getServerName(), databaseName, acceptedBy);
  }

  /**
   * The override of issue #9449 past the HA lookup, so it can be driven with a real state machine and a chosen voter
   * count. Package-private for tests.
   * <p>
   * Refused unless no peer can serve a resync: on a sole voter, or where every voter reports the same database
   * quarantined (issue #9553), which the caller decides and passes as {@code noResyncSource}. Anywhere else the quarantine
   * is lifted by the targeted resync from a peer (or, on a leader, by the hand-off that lets one), and lifting it by hand
   * would leave this copy silently different from every other server's, since nothing replays the entry the quarantine
   * skipped. Where every voter holds it quarantined there is no good copy for this one to differ from: the operator picks
   * the one to keep, and the others resync from it once it leads.
   * <p>
   * The voter count is read before the lift, not atomically with it: a peer added to the configuration in between would
   * see the lift go through on a node that has just gained someone to resync from. The window is one operator request
   * wide and the joining peer installs its copy FROM this node anyway, so it inherits the same state rather than
   * diverging from it; a membership change cannot be held off from inside the state machine's file lock.
   */
  static JSONObject acceptDivergedDatabase(final ArcadeStateMachine sm, final boolean noResyncSource, final String localServer,
      final String databaseName, final String acceptedBy) throws IOException {
    // The server's own rule (issue #15643): a database it serves can be quarantined, so its quarantine can be lifted
    if (!ArcadeDBServer.isDatabaseNameWellFormed(databaseName))
      throw new IllegalArgumentException("Invalid database name '" + databaseName + "'");

    if (sm.quarantineCause(databaseName) == null && sm.getDatabaseAppliedFloor(databaseName) < 0)
      throw new ServerControlPlane.NotFoundException(notQuarantined(databaseName));

    if (!noResyncSource)
      throw new ServerControlPlane.OperationNotAvailableException("Database '" + databaseName + "' is quarantined on this "
          + "node, but this node is not the only voter of its cluster and not every voter reports it quarantined, so the "
          + "quarantine is lifted by a resync from a peer (POST /api/v1/cluster/resync/" + databaseName + " on this node, "
          + "or a leadership transfer when this node is the leader). Accepting the copy by hand is only allowed where no "
          + "peer can serve a resync - on a sole voter, or when every voter holds the database quarantined: anywhere else "
          + "it would leave this copy silently different from the other servers'");

    final ArcadeStateMachine.DivergedAcceptance acceptance = sm.acceptDivergedDatabase(databaseName, acceptedBy);
    if (acceptance == null)
      // Lifted between the check above and here, by a resync or a drop
      throw new ServerControlPlane.NotFoundException(notQuarantined(databaseName));

    final JSONObject result = new JSONObject()
        .put("result", "Database '" + databaseName + "': the quarantine is lifted and this node's copy is accepted as it "
            + "is. The entry the quarantine skipped is not replayed; check the database (CHECK DATABASE) and restore it "
            + "from a backup if it is damaged")
        .put("database", databaseName)
        .put("localServer", localServer)
        .put("appliedIndex", acceptance.appliedIndex());
    if (acceptance.cause() != null)
      result.put("divergenceCause", acceptance.cause().name());
    if (acceptance.readFloor() >= 0)
      result.put("readFloor", acceptance.readFloor());
    return result;
  }

  private static String notQuarantined(final String databaseName) {
    return "Database '" + databaseName + "' is not quarantined on this server and carries no read floor: there is "
        + "nothing to accept";
  }

  /**
   * Lifts the node-wide stale-snapshot read floor a sole voter can never resync away (issue #9498); see
   * {@link #acceptStaleSnapshot(ArcadeStateMachine, boolean, String, String)}.
   */
  @Override
  public JSONObject acceptStaleSnapshot(final String acceptedBy) throws IOException {
    final RaftHAServer s = raftHAServer;
    final ArcadeStateMachine sm = s != null ? s.getStateMachine() : null;
    if (sm == null)
      throw new ServerControlPlane.OperationNotAvailableException("The HA layer of this server has not started yet");
    return acceptStaleSnapshot(sm, s.isSoleVoter(), server.getServerName(), acceptedBy);
  }

  /**
   * The override of issue #9498 past the HA lookup, so it can be driven with a real state machine and a chosen voter
   * count. Package-private for tests.
   * <p>
   * Refused unless this node is the sole voter of its cluster. With a peer, the floor is lifted by a full resync from it:
   * a follower retries on every health tick, and a leader hands the leadership to a peer that holds the entries first
   * (issue #8529). Accepting the gap by hand there would leave this node's databases silently short of entries every
   * other server applied. The voter count is read before the lift, not atomically with it, for the reason
   * {@link #acceptDivergedDatabase(ArcadeStateMachine, boolean, String, String, String)} gives.
   */
  static JSONObject acceptStaleSnapshot(final ArcadeStateMachine sm, final boolean soleVoter, final String localServer,
      final String acceptedBy) throws IOException {
    if (sm.getStaleSnapshotAppliedFloor() < 0)
      throw new ServerControlPlane.NotFoundException(noStaleSnapshotFloor());

    if (!soleVoter)
      throw new ServerControlPlane.OperationNotAvailableException("This node holds a stale-snapshot read floor, but it "
          + "is not the only voter of its cluster, so the floor is lifted by a resync from a peer: a follower retries it "
          + "on every health tick, and a leader hands the leadership to a peer first (POST /api/v1/cluster/leader to move "
          + "it by hand). Accepting the gap by hand is only allowed where no peer can serve a resync, on a sole voter: "
          + "anywhere else it would leave this node's databases silently short of entries the other servers applied");

    final ArcadeStateMachine.StaleSnapshotAcceptance acceptance;
    try {
      acceptance = sm.acceptStaleSnapshotFloor(acceptedBy);
    } catch (final IllegalStateException e) {
      throw new ServerControlPlane.OperationNotAvailableException("Nothing was lifted: " + e.getMessage());
    }
    if (acceptance == null)
      // Filled between the check above and here, by a resync
      throw new ServerControlPlane.NotFoundException(noStaleSnapshotFloor());

    return new JSONObject()
        .put("result", "The stale-snapshot read floor is lifted and this node's databases are accepted as they are. The "
            + "entries between the floor and the snapshot marker are not replayed; check the databases (CHECK DATABASE) "
            + "and restore any damaged one from a backup")
        .put("localServer", localServer)
        .put("readFloor", acceptance.readFloor())
        .put("snapshotIndex", acceptance.snapshotIndex())
        .put("appliedIndex", acceptance.acceptedIndex());
  }

  private static String noStaleSnapshotFloor() {
    return "This server holds no stale-snapshot read floor: there is nothing to accept";
  }

  /** Someone wants the database now: the next health tick re-verifies the copy (issue #8606). */
  @Override
  public void onUnverifiedClosedCopyRefused(final String databaseName) {
    final RaftHAServer s = raftHAServer;
    final ArcadeStateMachine sm = s != null ? s.getStateMachine() : null;
    if (sm != null)
      sm.restartUnverifiedClosedCopyReverification();
  }

  /**
   * Publishes the executors the HA layer owns as executor rows, so they reach {@code /api/v1/metrics} and Studio's
   * "Executor Pools" card. Each pool publishes the extra gauges that match how it handles saturation:
   * <ul>
   * <li>{@code security_seed}, {@code security_catch_up} (state machine, issue #7856): one slot, a refusal is covered
   * by the queued task - {@code tasks.coalesced};</li>
   * <li>{@code snapshot_install} (state machine): abort, the refusal becomes a failed future Ratis retries -
   * {@code tasks.rejected};</li>
   * <li>{@code sm_lifecycle} (state machine): unbounded queue, never refuses running work - queue depth is the
   * signal;</li>
   * <li>{@code pending_index_rebuild} (state machine, issue #14339): unbounded queue, an open whose run is already queued queues
   * nothing - queue depth and {@code tasks.coalesced};</li>
   * <li>{@code database_deleter} (state machine): the submitter, the Raft apply thread, deletes the directory itself
   * when the queue is full - {@code tasks.caller_run_fallbacks};</li>
   * <li>{@code channel_recovery} (RaftHAServer): abort, each submitter logs what its drop means -
   * {@code tasks.rejected}, plus {@code tasks.coalesced} for the #8491 hand-offs a health tick did not queue because
   * one was already queued or running;</li>
   * <li>{@code self_dial_probe} (RaftHAServer, issue #10299): abort, a dropped probe releases its slot and the next
   * refused request queues it again - {@code tasks.rejected};</li>
   * <li>{@code stalled_resync} (RaftHAServer): caller-runs on the lag-monitor thread -
   * {@code tasks.caller_run_fallbacks}.</li>
   * </ul>
   * Every supplier resolves the pool through {@link #raftHAServer} on every scrape rather than capturing it (issue
   * #8856): an in-place Ratis restart builds a new state machine, and with it new executors and new counters, so a
   * state machine pool's cumulative counts restart from zero then, which a Prometheus {@code rate()} reads as a
   * counter reset. Between a stop and the next start, or before Ratis is up, a row reads as an idle pool rather than
   * throwing.
   */
  private void registerPoolMetrics() {
    haPoolMetrics.add(server.registerExecutorPoolMetrics("security_seed",
        "MembershipSecuritySeeder leader-side cluster security seed worker", () -> {
          final ArcadeStateMachine sm = liveStateMachine();
          return sm != null ? sm.getMembershipSecuritySeeder().getPoolStats() : MembershipSecuritySeeder.EMPTY_POOL_STATS;
        }, () -> {
          final ArcadeStateMachine sm = liveStateMachine();
          return sm != null ? sm.getMembershipSecuritySeeder().getCoalescedSeeds() : 0L;
        }));
    haPoolMetrics.add(server.registerExecutorPoolMetrics("security_catch_up",
        "SecurityCatchUp rejoining-node security catch-up worker", () -> {
          final ArcadeStateMachine sm = liveStateMachine();
          return sm != null ? sm.getSecurityCatchUp().getPoolStats() : MembershipSecuritySeeder.EMPTY_POOL_STATS;
        }, () -> {
          final ArcadeStateMachine sm = liveStateMachine();
          return sm != null ? sm.getSecurityCatchUp().getCoalescedRequests() : 0L;
        }));

    haPoolMetrics.add(server.registerExecutorPoolMetrics("snapshot_install",
        "ArcadeStateMachine leader-initiated snapshot install worker", () -> {
          final ArcadeStateMachine sm = liveStateMachine();
          return sm != null ? sm.getSnapshotInstallPoolStats() : IDLE_POOL_STATS;
        }, null, () -> {
          final ArcadeStateMachine sm = liveStateMachine();
          return sm != null ? sm.getSnapshotInstallRejections() : 0L;
        }));
    haPoolMetrics.add(server.registerExecutorPoolMetrics("sm_lifecycle",
        "ArcadeStateMachine lifecycle worker (leader-facing downloads, bootstrap retries, re-verifications)", () -> {
          final ArcadeStateMachine sm = liveStateMachine();
          return sm != null ? sm.getLifecyclePoolStats() : IDLE_POOL_STATS;
        }, null, null));
    haPoolMetrics.add(server.registerExecutorPoolMetrics("pending_index_rebuild",
        "PendingIndexRebuildRecovery leader-side creation of the indexes a truncate dropped", () -> {
          final ArcadeStateMachine sm = liveStateMachine();
          return sm != null ? sm.getPendingIndexRebuildPoolStats() : IDLE_POOL_STATS;
        }, () -> {
          final ArcadeStateMachine sm = liveStateMachine();
          return sm != null ? sm.getPendingIndexRebuildCoalescedRequests() : 0L;
        }, null));
    haPoolMetrics.add(server.registerExecutorPoolMetrics("database_deleter",
        "DeferredDatabaseDeleter dropped-database directory deletion worker", () -> {
          final ArcadeStateMachine sm = liveStateMachine();
          return sm != null ? sm.getDatabaseDeleterPoolStats() : IDLE_POOL_STATS;
        }, null, null));

    haPoolMetrics.add(server.registerExecutorPoolMetrics("channel_recovery",
        "RaftHAServer replication-channel recovery and leadership hand-off worker", () -> {
          final RaftHAServer s = raftHAServer;
          return s != null ? s.getChannelRecoveryPoolStats() : IDLE_POOL_STATS;
        }, () -> {
          final RaftHAServer s = raftHAServer;
          return s != null ? s.getReplacingHandOffsCoalesced() : 0L;
        }, () -> {
          final RaftHAServer s = raftHAServer;
          return s != null ? s.getChannelRecoveryRejections() : 0L;
        }));
    haPoolMetrics.add(server.registerExecutorPoolMetrics("self_dial_probe",
        "RaftHAServer self-dial probe worker", () -> {
          final RaftHAServer s = raftHAServer;
          return s != null ? s.getSelfDialProbePoolStats() : IDLE_POOL_STATS;
        }, null, () -> {
          final RaftHAServer s = raftHAServer;
          return s != null ? s.getSelfDialProbeRejections() : 0L;
        }));
    haPoolMetrics.add(server.registerExecutorPoolMetrics("stalled_resync",
        "RaftHAServer leader-driven stalled-replica resync worker", () -> {
          final RaftHAServer s = raftHAServer;
          return s != null ? s.getStalledResyncPoolStats() : IDLE_POOL_STATS;
        }, null, null));
  }

  private ArcadeStateMachine liveStateMachine() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getStateMachine() : null;
  }

  @Override
  public HAReplicationStats getHAReplicationStats() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getReplicationStats() : new HAReplicationStats(false, -1, -1, 0);
  }

  @Override
  public List<FollowerSample> getFollowerSamples() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getFollowerSamples() : List.of();
  }

  @Override
  public InPlaceRestartStats getInPlaceRestartStats() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getInPlaceRestartStats() : InPlaceRestartStats.NONE;
  }

  @Override
  public SchemaFullLoadStats getSchemaFullLoadStats() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getSchemaFullLoadStats() : SchemaFullLoadStats.NONE;
  }

  @Override
  public PendingPhase2Stats getPendingPhase2Stats() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getPendingPhase2Stats() : new PendingPhase2Stats(0, 0);
  }

  @Override
  public List<SchemaInstalmentSample> getSchemaInstalmentSamples() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getSchemaInstalmentSamples() : List.of();
  }

  @Override
  public List<UnreferencedFilesSample> getUnreferencedFilesSamples() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getUnreferencedFilesSamples() : List.of();
  }

  @Override
  public String getLeaderName() {
    return raftHAServer != null ? raftHAServer.getLeaderName() : null;
  }

  @Override
  public String getLeaderPeerId() {
    final RaftHAServer s = raftHAServer;
    if (s == null)
      return null;
    final RaftPeerId leaderId = s.getLeaderId();
    return leaderId != null ? leaderId.toString() : null;
  }

  @Override
  public String getLocalPeerId() {
    final RaftHAServer s = raftHAServer;
    if (s == null)
      return null;
    final RaftPeerId localId = s.getLocalPeerId();
    return localId != null ? localId.toString() : null;
  }

  @Override
  public HAServerPlugin.ELECTION_STATUS getElectionStatus() {
    if (raftHAServer == null)
      return ELECTION_STATUS.DONE;
    return raftHAServer.getLeaderId() != null ? ELECTION_STATUS.DONE : ELECTION_STATUS.VOTING_FOR_ME;
  }

  @Override
  public HAServerPlugin.READINESS_SIGNAL getReadinessSignal(final long maxLagEntries) {
    final RaftHAServer s = raftHAServer;
    // Raft not started yet means this node has not joined the consensus group, so it is not ready.
    final boolean ready = s != null && s.isReadyForTraffic(maxLagEntries);
    return ready ? READINESS_SIGNAL.READY : READINESS_SIGNAL.NOT_READY;
  }

  @Override
  public boolean isCrashLoopEscalated() {
    final RaftHAServer s = raftHAServer;
    return s != null && s.isCrashLoopEscalated();
  }

  @Override
  public boolean isCrashLoopRestartPending() {
    final RaftHAServer s = raftHAServer;
    return s != null && s.isCrashLoopRestartPending();
  }

  @Override
  public String getRaftLogFailure() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getRaftLogFailure() : null;
  }

  @Override
  public String getBootstrapWindowReason() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getBootstrapWindowReason() : null;
  }

  @Override
  public boolean hasJoinedClusterAtRuntime() {
    final RaftHAServer s = raftHAServer;
    return s != null && s.hasJoinedClusterAtRuntime();
  }

  /**
   * All three documents when the Raft server is not readable: the gate asks this only after
   * {@link #hasJoinedClusterAtRuntime()} said yes, and a Raft server that went away between the two reads is no
   * evidence that anything converged (issue #8317). The gate's own bounded window still applies.
   */
  @Override
  public List<String> securityDocumentsNotInstalledSinceRuntimeJoin() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.securityDocumentsNotInstalledSinceRuntimeJoin() : RuntimeJoinDetector.allSecurityDocumentNames();
  }

  /**
   * {@code -1} when the Raft server is not readable: no join is known this tick, and the gate only ever counts a
   * join index that moves forward, so this reading cannot restart its bound (issue #8414).
   */
  @Override
  public long getRuntimeJoinIndex() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getRuntimeJoinIndex() : -1L;
  }

  /**
   * Empty when the Raft server is not readable: unlike an armed node's documents, this hold is only ever opened by an
   * install the server records, and a reading that cannot see one is no evidence of it (issue #8432).
   */
  @Override
  public List<String> securityDocumentsNotConfirmedSinceSnapshotInstall() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.securityDocumentsNotConfirmedSinceSnapshotInstall() : List.of();
  }

  /** {@code -1} when the Raft server is not readable, which the gate reads as "no install": nothing held or reset. */
  @Override
  public long getLastSnapshotInstallIndex() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getLastSnapshotInstallIndex() : -1L;
  }

  @Override
  public String getCriticalHaltReason() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getCriticalHaltReason() : null;
  }

  @Override
  public String getReplicationFailureReason() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getReplicationFailureReason() : null;
  }

  @Override
  public String getClusterToken() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.getClusterToken() : stoppedClusterToken;
  }

  @Override
  public boolean isClusterTokenInForce() {
    final RaftHAServer s = raftHAServer;
    return s != null ? s.isClusterTokenInForce() : stoppedClusterTokenInForce;
  }

  @Override
  public void onClusterTokenRefused(final String caller) {
    final RaftHAServer s = raftHAServer;
    if (s != null)
      s.reportClusterTokenRefusal(caller);
  }

  @Override
  public String getClusterName() {
    return raftHAServer != null ? raftHAServer.getClusterName() : null;
  }

  @Override
  public HAServerPlugin.PeerAuthSession lookupAuthSession(final String issuerServerName, final String token)
      throws IOException {
    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      throw new IOException("Raft HA is not started");
    final RaftPeerId issuer = raft.resolvePeerIdByServerName(issuerServerName);
    // Not a member, or this node itself (which does not hold the token, or it would not be asking): definitive.
    if (issuer == null || issuer.equals(raft.getLocalPeerId()))
      return null;
    return PeerAuthSessionQuery.validate(raft, issuer, token, authSessionRpcTimeoutMs());
  }

  @Override
  public boolean revokeAuthSession(final String token) {
    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      // Nobody was asked
      return false;
    return PeerAuthSessionQuery.revokeEverywhere(raft, token, authSessionRpcTimeoutMs());
  }

  @Override
  public String authSessionIssuerKey(final String issuerServerName) {
    final RaftHAServer raft = raftHAServer;
    final RaftPeerId issuer = raft != null ? raft.resolvePeerIdByServerName(issuerServerName) : null;
    return issuer != null ? issuer.toString() : issuerServerName;
  }

  /**
   * Budget for one authentication-session RPC to a peer: the leader proxy's connect timeout, because the RPC is
   * one small request on a LAN and the caller is a client waiting on a 401-or-200 decision.
   */
  private long authSessionRpcTimeoutMs() {
    return server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_PROXY_CONNECT_TIMEOUT);
  }

  @Override
  public Map<String, Object> getStats() {
    return raftHAServer != null ? raftHAServer.getStats() : Collections.emptyMap();
  }

  @Override
  public int getConfiguredServers() {
    return raftHAServer != null ? raftHAServer.getConfiguredServers() : 1;
  }

  @Override
  public String getLeaderAddress() {
    return raftHAServer != null ? raftHAServer.getLeaderHttpAddress() : null;
  }

  @Override
  public String getLeaderForRefusal() {
    return raftHAServer != null ? raftHAServer.getLeaderForRefusal() : null;
  }

  /**
   * The HTTPS endpoint a forward to the leader should prefer, or {@code null} when the plain-HTTP one is what
   * there is (issue #7508). The policy - SSL on, an HTTPS endpoint that resolves, and not this node's own - lives
   * in {@link RaftHAServer#getLeaderHttpsAddress()}, next to the resolver it reads.
   */
  @Override
  public String getLeaderHttpsAddress() {
    return raftHAServer != null ? raftHAServer.getLeaderHttpsAddress() : null;
  }

  /**
   * The HTTPS client a forward to {@link #getLeaderHttpsAddress()} is sent on: this node's truststore, so the
   * leader's certificate is validated against the cluster's trust anchors and not against this node's own key
   * material - the same context {@code SnapshotInstaller}, the capability probe and the bootstrap-state query
   * already use (issue #4470).
   */
  @Override
  public HttpClient getPeerHttpsClient() throws IOException {
    return raftHAServer != null ? raftHAServer.getForwardHttpsClient() : null;
  }

  @Override
  public List<ClusterPeer> getClusterPeers() {
    if (raftHAServer == null)
      return List.of();
    final List<ClusterPeer> peers = new ArrayList<>();
    for (final RaftPeer peer : raftHAServer.knownPeers()) {
      if (peer.getId().equals(raftHAServer.getLocalPeerId()))
        continue;
      // The guard that every other peer-to-peer dial in the cluster goes through (issues #6191, #6202, #6221): an address that
      // is shared with another peer or is this node's own is refused, never dialled.
      final PeerDialAddress dial = PeerDialAddress.resolve(raftHAServer, peer.getId(), "peer");
      final String display = raftHAServer.getPeerDisplayName(peer.getId());
      final int paren = display.indexOf(" (");
      final String name = paren > 0 ? display.substring(0, paren) : display;
      peers.add(new ClusterPeer(peer.getId().toString(), name, dial.httpAddress(), dial.httpsAddress(), dial.refusal()));
    }
    return peers;
  }

  @Override
  public String getReplicaAddresses() {
    return raftHAServer != null ? raftHAServer.getReplicaAddresses() : "";
  }

  @Override
  public boolean isOwnHttpAddress(final String address) {
    return raftHAServer != null && raftHAServer.isOwnHttpAddress(address);
  }

  @Override
  public RoutingTable getRoutingTable(final ROUTING_PROTOCOL protocol) {
    return raftHAServer != null ? raftHAServer.getRoutingTable(protocol) : null;
  }

  /**
   * Where a remote shutdown is dialled: the peer's HTTPS endpoint when SSL is enabled and
   * {@link PeerDialAddress} resolved one, its plain-HTTP endpoint otherwise.
   * <p>
   * This dial relays the cluster token in the {@code X-ArcadeDB-Cluster-Token} header (issue #7837; it used to
   * be an unauthenticatable {@code Authorization: Bearer}), and until issue #7563 it
   * was hardcoded to {@code http://} - so on a cluster with {@code arcadedb.ssl.enabled} set it was one of
   * the two peer-to-peer dials still putting that token on the wire in clear text. The rule here is the one
   * every sibling applies ({@code LeaderDial}, {@code SnapshotInstaller}, {@link PeerCapabilityQuery},
   * {@link LeaderDatabaseQuery}, {@link PeerAuthSessionQuery}, {@link BootstrapElection}): prefer the HTTPS
   * endpoint when one resolves, fall back to the plain listener - which is always bound - when none does,
   * because refusing there would break every SSL cluster that omitted the optional 5th field of
   * {@code arcadedb.ha.serverList}.
   * <p>
   * Package-private and pure for unit testing.
   */
  static String shutdownUrl(final PeerDialAddress dial, final boolean useSSL) {
    return useSSL && dial.httpsAddress() != null
        ? "https://" + dial.httpsAddress() + SERVER_COMMAND_ROUTE
        : "http://" + dial.httpAddress() + SERVER_COMMAND_ROUTE;
  }

  /**
   * Shuts a peer down over the cluster's own transport.
   * <p>
   * The address now comes from {@link PeerDialAddress#resolve}, not from {@code getHttpAddresses()} directly:
   * this was the last peer-to-peer dial resolving an address by hand, so it was also the last one missing the
   * two guards every other one inherits - an address that identifies two peers at once, and an address that is
   * this node's own (issues #6191, #6202, #7563). Shutting down the wrong node, or oneself, on an operator
   * command naming another, is the failure those guards exist to prevent.
   * <p>
   * The name is matched against every peer rather than against the first that answers to it. {@code contains}
   * is what an operator's shorthand needs - a peer is named {@code host_raftPort}, and nobody types that - but
   * it makes {@code arcadedb-1} a match for {@code arcadedb-10} as well, and stopping at the first of the two
   * would shut down whichever the group happened to list first. Two matches is a refusal, not a coin toss
   * (CodeRabbit on PR #7838).
   * <p>
   * A name that resolves to THIS node stops this node. {@link PeerDialAddress} refuses a self-dial, and rightly
   * - posting the command to our own listener would come straight back here - but the refusal is the wrong
   * answer to give an operator who asked for a shutdown and would get an error with the node still up. The
   * request is simply the local one spelled with a name, so it is answered by the local path
   * {@code ServerControlPlane.shutdownServer("")} takes.
   */
  @Override
  public void shutdownRemoteServer(final String serverName) {
    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      throw new RuntimeException("Raft HA server not started");

    final RaftPeerId targetPeer = resolveShutdownTarget(raft, serverName);
    if (targetPeer.equals(raft.getLocalPeerId())) {
      shutdownThisNode(serverName);
      return;
    }

    final PeerDialAddress dial = PeerDialAddress.resolve(raft, targetPeer, "peer");
    if (dial.refused())
      throw new ServerException("Refusing to shut down server '" + serverName + "': " + dial.refusal());

    final boolean useSSL = configuration.getValueAsBoolean(GlobalConfiguration.NETWORK_USE_SSL);
    final String url = shutdownUrl(dial, useSSL);
    // Same fallback as every sibling dial, and said out loud by PeerRequest for the same reason: the command carries
    // the cluster token, so an operator who set arcadedb.ssl.enabled should not have to guess (issue #7546).
    final HttpRequest request = shutdownRequest(url, useSSL, raft.getClusterToken());

    // One client per call, closed with the request: a remote shutdown is an operator action, not a hot path,
    // and a cached client would outlive the peer it was built to reach. The connect timeout is the same one
    // every other forward is bounded by; the response deadline is deliberately left off, matching the
    // HttpURLConnection this replaced, because a node answering slowly while it shuts down is not a failure.
    try (final HttpClient client = newShutdownClient(url.startsWith("https://"))) {
      final int status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
      if (status < 200 || status >= 300)
        // Raised, not logged (issue #7837). The operator asked for a node to stop; an answer that is not a
        // success means it did not, and the previous WARNING left `shutdown <server>` reporting success on a
        // node that is still serving traffic - the exact shape of the credential bug this method had.
        throw new ServerException("Shutdown of remote server '" + serverName + "' at " + url + " answered HTTP "
            + status + "; the server was NOT stopped");
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new ServerException("Interrupted while shutting down remote server '" + serverName + "'", e);
    } catch (final IOException e) {
      throw new RuntimeException("Failed to shutdown remote server '" + serverName + "'", e);
    }
  }

  /**
   * The shutdown POST, with the credential a peer actually authenticates (issue #7837).
   * <p>
   * This used to present the cluster token as {@code Authorization: Bearer}, which
   * {@code AbstractServerHttpHandler} authenticates in exactly two forms - an API token ({@code at-} prefix) and
   * a session token ({@code AU-} prefix, resolved through the session manager). A cluster token is neither, so on
   * a cluster that requires authentication the POST was answered 401, the peer stayed up, and the only trace was
   * a WARNING: an operator's {@code shutdown &lt;server&gt;} reported success and did nothing.
   * <p>
   * The credential the peer does authenticate is the {@code X-ArcadeDB-Cluster-Token} +
   * {@code X-ArcadeDB-Forwarded-User} pair every other peer-to-peer dial in this module sends, attached by
   * {@link PeerRequest} so this site cannot spell it differently from the others. The forwarded user is
   * {@code root} because {@code PostServerCommandHandler.execute} answers {@code shutdown} only to a root
   * principal.
   * <p>
   * Package-private and pure so the headers can be asserted without a live peer to stop: the method that sends
   * this request ends in the target node's exit.
   */
  // @VisibleForTesting
  static HttpRequest shutdownRequest(final String url, final boolean sslEnabled, final String clusterToken) {
    return PeerRequest.newRequest(url, sslEnabled, RaftHAPlugin.class, "sending it the shutdown command", clusterToken)
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(SHUTDOWN_COMMAND_BODY, StandardCharsets.UTF_8))
        .build();
  }

  /**
   * The one peer {@code serverName} names, or a {@link ServerException} saying why it names none or several.
   * <p>
   * Separated from the dial so the naming rules are testable without a live cluster to shut down, which the
   * self-naming case in particular cannot be: the branch it selects ends in {@code System.exit}.
   *
   * <p>
   * <b>Reads {@code getRaftGroup().getPeers()} directly</b>, rather than through one of the reconciled-membership
   * accessors this module steers "which peers exist" questions toward, and that is the right source here
   * (code review on PR #7854). Those accessors answer "who counts as a replica" - who to replicate to, who to
   * wait for a quorum from - and filter accordingly. This question is different: an operator typed a name, and
   * the only useful answer is the peer that name DECLARES, including one that a configuration change has not
   * finished committing.
   *
   * @throws ServerException when no peer matches, or when more than one does
   */
  // @VisibleForTesting
  static RaftPeerId resolveShutdownTarget(final RaftHAServer raft, final String serverName) {
    if (serverName == null || serverName.isEmpty())
      throw new ServerException("Cannot shut down a server without naming it");

    final List<RaftPeerId> matches = new ArrayList<>();
    for (final var peer : raft.getRaftGroup().getPeers()) {
      final String httpAddr = raft.getHttpAddresses().get(peer.getId());
      if (httpAddr != null && (namesPeer(peer.getId().toString(), serverName) || namesPeer(httpAddr, serverName)))
        matches.add(peer.getId());
    }
    if (matches.isEmpty())
      throw new ServerException("Cannot find server '" + serverName + "' in the cluster");
    if (matches.size() > 1)
      throw new ServerException("Server name '" + serverName + "' matches " + matches.size() + " peers " + matches
          + "; name one of them exactly");
    return matches.getFirst();
  }

  /**
   * Whether {@code candidate} - a peer id ({@code host_raftPort}) or a declared address ({@code host:port}) -
   * is the thing an operator named when they typed {@code serverName}.
   * <p>
   * The name has to be a <b>whole name</b>, not any substring. A plain {@code contains} was the previous rule
   * and it shuts down the wrong node: in a cluster of {@code arcadedb-10} and {@code arcadedb-2},
   * {@code shutdown arcadedb-1} is a substring of exactly ONE peer, so the ambiguity guard sees nothing to
   * refuse and stops {@code arcadedb-10} (code review on PR #7854). The ambiguity guard only ever covered
   * the case where the mistake happens to hit two peers at once; this covers the case where it hits one.
   * <p>
   * "Whole name" means the candidate either IS the name, or continues past it with a character that ends a
   * name rather than extends one: {@code .} between DNS labels, {@code _} before a peer id's Raft port,
   * {@code :} before an address's port. So {@code arcadedb-1} still names {@code arcadedb-1_2435},
   * {@code arcadedb-1:2481} and the Kubernetes {@code arcadedb-1.arcadedb.ns.svc.cluster.local} - the
   * shorthand an operator actually types - and no longer names {@code arcadedb-10} anything.
   * <p>
   * {@code -} is deliberately NOT a boundary: it is an ordinary character inside a DNS label, and treating it
   * as one would make {@code arcadedb} name every pod of a StatefulSet. That would be refused as ambiguous
   * rather than acted on, so it is safe either way - but "no such server" is the clearer answer to a name that
   * is not a server's name.
   */
  // @VisibleForTesting
  static boolean namesPeer(final String candidate, final String serverName) {
    if (candidate == null || !candidate.startsWith(serverName))
      return false;
    if (candidate.length() == serverName.length())
      return true;

    final char next = candidate.charAt(serverName.length());
    return next == '.' || next == '_' || next == ':';
  }

  /**
   * Stops this node, for the case where the peer an operator named IS this node. Delegated to
   * {@code ServerControlPlane.shutdownServer("")} rather than restated here, so a local stop keeps scheduling
   * itself a second out the one way it always has - the caller's own response still has to be written before
   * the JVM exits.
   */
  private void shutdownThisNode(final String serverName) {
    LogManager.instance().log(this, Level.INFO,
        "Shutdown of server '%s' names this node; stopping locally instead of dialling our own listener", serverName);
    try {
      // The empty name selects the local branch, which schedules the stop and returns; the catch is here
      // because shutdownServer declares IOException for the REMOTE branch, not because this call can take it.
      new ServerControlPlane(server).shutdownServer("");
    } catch (final IOException e) {
      throw new ServerException("Failed to shut down this server, named '" + serverName + "'", e);
    }
  }

  /** The client the shutdown POST is sent on; the HTTPS one validates the peer against this node's truststore. */
  private HttpClient newShutdownClient(final boolean https) throws IOException {
    final HttpClient.Builder builder = HttpClient.newBuilder()
        .connectTimeout(Duration.ofMillis(Math.max(
            configuration.getValueAsLong(GlobalConfiguration.HA_PROXY_CONNECT_TIMEOUT),
            LeaderDial.MIN_FORWARD_TIMEOUT_MS)));
    if (https)
      builder.sslContext(SnapshotInstaller.buildSSLContext(server));
    return builder.build();
  }

  @Override
  public void disconnectCluster() {
    if (raftHAServer != null)
      raftHAServer.stop();
  }

  /**
   * Joins the server named by {@code serverAddress} to this cluster (issue #7401).
   * <p>
   * The whole of it is {@code RaftClusterManager.addPeer} with the peer derived from one
   * {@code arcadedb.ha.serverList} entry, which is what makes the verb a thin alias for
   * {@code POST /api/v1/cluster/peer} rather than a second way to grow a cluster: the membership change
   * is the same atomic compare-and-set change, issued by the same {@code RaftClusterManager}, with the same
   * retry and the same idempotence when the peer is already a member.
   * <p>
   * It carries one thing that route cannot: the leader-election <b>priority</b>, which the object form
   * and the four-field positional form of a server-list entry can declare and the add-peer payload has
   * no field for. That is why the parsed {@link org.apache.ratis.protocol.RaftPeer} is handed over
   * whole rather than as an id and an address.
   * <p>
   * Not leader-routed, matching the add-peer route and {@code PostServerCommandHandler}, which forwards
   * neither half of the cluster pair: the Ratis client underneath {@code addPeer} sends the
   * configuration change to the leader itself.
   * <p>
   * The membership change alone: a residual security-seed failure is reported by
   * {@link #connectClusterAndReportSeed}, which is what {@code ServerControlPlane.connectCluster} and an embedder
   * that needs the outcome call (issue #8077).
   */
  @Override
  public void connectCluster(final String serverAddress) {
    final RaftHAServer raft = raftHAServer;
    if (raft == null)
      throw new ServerException("Raft HA server not started");

    final RaftPeerAddressResolver.JoinTarget target = parseJoinTarget(serverAddress);

    // The peer goes in whole, not as an id and an address: it also carries the leader-election
    // priority the entry may have declared, and rebuilding it from parts is how that gets lost.
    // A declared HTTP port goes in with it, so it is in place before the commit starts the security seed whose
    // capability probe dials it (issue #8330).
    raft.addPeer(target.peer(), target.name(), target.httpAddress());
  }

  /**
   * {@inheritDoc}
   * <p>
   * The join first, the seed report second, exactly as {@link #addPeerAndReportSeed} does it (issue #8077): the
   * seed is asked of the leader, which already seeds every membership change of its own accord (issues #7531 and
   * #7834), and nothing raised while asking can turn the committed join back into a failed one. Never an empty
   * {@code Optional}, so {@code ServerControlPlane.connectCluster} reports this result and does not ask again.
   */
  @Override
  public Optional<List<String>> connectClusterAndReportSeed(final String serverAddress) {
    connectCluster(serverAddress);
    // The declared HTTP port goes to the leader with the seed request (issue #8689): connectCluster wrote it into THIS
    // node's map only, and when this node is a follower the leader's seed would otherwise probe a derived address.
    final RaftPeerAddressResolver.JoinTarget target = declaredJoinTarget(serverAddress);
    return Optional.of(target != null
        ? seedReportForAdmission(serverAddress,
            new DeclaredPeerHttpAddress(target.peer().getId().toString(), target.httpAddress()))
        : seedReportForAdmission(serverAddress));
  }

  /** Parses a {@code connect cluster} argument with this node's Raft port and Kubernetes DNS suffix as defaults. */
  private RaftPeerAddressResolver.JoinTarget parseJoinTarget(final String serverAddress) {
    return RaftPeerAddressResolver.parseJoinTarget(serverAddress,
        configuration.getValueAsInteger(GlobalConfiguration.HA_RAFT_PORT),
        configuration.getValueAsBoolean(GlobalConfiguration.HA_K8S)
            ? configuration.getValueAsString(GlobalConfiguration.HA_K8S_DNS_SUFFIX)
            : "");
  }

  /**
   * The join target of a {@code connect cluster} that has already succeeded, when it declared an HTTP port; otherwise
   * {@code null}. Never throws: the join is committed by now, and nothing here may turn it into a failure - an
   * argument the join accepted parses again, and anything else simply sends no declaration.
   */
  private RaftPeerAddressResolver.JoinTarget declaredJoinTarget(final String serverAddress) {
    if (configuration == null)
      return null;
    try {
      final RaftPeerAddressResolver.JoinTarget target = parseJoinTarget(serverAddress);
      return target.httpAddress() != null ? target : null;
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.FINE,
          "'%s' joined, but could not be parsed again to send its declared HTTP port to the leader: %s", serverAddress,
          e.getMessage());
      return null;
    }
  }

  @Override
  public void addPeer(final String peerId, final String address) {
    addPeer(peerId, address, null);
  }

  /**
   * {@inheritDoc}
   * <p>
   * Kept {@code void}, and therefore reporting a residual seed failure only to the log. A caller that has to act
   * on one - which an embedding application does, since nothing else is watching this server's log - calls
   * {@link #addPeerAndReportSeed} instead (issue #7820).
   * <p>
   * <b>Timing change in 26.10.1, for an embedder upgrading.</b> This used to return as soon as the membership
   * change committed. It now also waits for the leader to report the security seed, which is what gives the
   * admission the same outcome the two operator-facing paths have reported since issues #7521 and #7532. The
   * wait is bounded - {@code ClusterSecuritySeedQuery} gives the request
   * {@code arcadedb.ha.securitySeedRetryTimeout} plus a fixed margin as its deadline and re-resolves the leader
   * at most a fixed number of times - but its worst case is seconds rather than the previous near-immediate
   * return, so an embedder calling this from a latency-sensitive thread should know that before upgrading.
   */
  @Override
  public void addPeer(final String peerId, final String address, final String name) {
    final List<String> failedSeeds = addPeerAndReportSeed(peerId, address, name);
    if (!failedSeeds.isEmpty())
      LogManager.instance().log(this, Level.SEVERE,
          "Peer '%s' was added but these security documents could not be seeded to it: %s. It is a cluster member "
              + "serving requests against its own copy of them; re-issue the admission to retry the seed", peerId,
          String.join(", ", failedSeeds));
  }

  /**
   * {@inheritDoc}
   * <p>
   * The membership change first, the seed report second, and nothing in between that can turn a committed
   * membership change back into a failed one.
   * <p>
   * The seed itself is the leader's, not this node's (issues #7531 and #7834): the leader seeds every
   * configuration change that brings in a peer, so the embedded API's DELIVERY has been covered since #7531 and
   * what this adds is the REPORT the two operator-facing paths already had. Asking rather than seeding is what
   * keeps the cluster on one seeder - two, under two different {@code ServerSecurity} monitors in two JVMs, is
   * how a revocation committing mid-seed got resurrected by whichever submit landed second.
   */
  @Override
  public List<String> addPeerAndReportSeed(final String peerId, final String address, final String name) {
    admitPeer(peerId, address, name);
    return seedReportForAdmission(peerId);
  }

  /**
   * The membership change alone, without the seed report {@link #addPeerAndReportSeed} adds to it.
   * <p>
   * Its own method so a test can drive the admission sequence without a live Ratis cluster, the same seam
   * {@link #setRaftHAServer} is. Package-private for that reason; production reaches it only through the two
   * {@code addPeer} entry points above.
   */
  // @VisibleForTesting
  void admitPeer(final String peerId, final String address, final String name) {
    if (raftHAServer == null)
      throw new RuntimeException("Raft HA server not started");
    raftHAServer.addPeer(peerId, address, name);
  }

  /**
   * What the cluster security seed left uncommitted after {@code admittedPeer} became a member, as
   * {@code PostAddPeerHandler} and {@code ServerControlPlane.connectCluster} report it.
   * <p>
   * <b>Never throws.</b> By the time this runs the peer is a committed member, so nothing here may reach the
   * caller as a failed admission - it would retry a join that already happened. A seed whose outcome is UNKNOWN
   * is reported as all three documents failing rather than as none: "re-issue the admission" is the action that
   * repairs it either way, and an empty list would read as "joined, everything seeded" from a path where
   * possibly nothing was.
   * <p>
   * The catch is wider than the {@code IOException | IllegalStateException} pair {@code PostAddPeerHandler}
   * names, for the reason {@code ServerControlPlane.connectCluster} gives for its own width: those two are what
   * the seed request is <i>known</i> to raise, while the rule here is that nothing raised while seeding may
   * escape. The handler has an HTTP layer behind it that turns an escape into a 500, which at least is not a
   * clean 200; an embedded caller has nothing, and would read the exception as a join that did not happen.
   * <p>
   * {@code IOException | RuntimeException} rather than {@code Exception}, because that pair is already
   * exhaustive: {@link #seedSecurityStateForAdmission} declares {@code IOException} as its only checked
   * exception, so nothing else checked can arrive here. An {@link Error} is deliberately left to propagate -
   * the membership change is committed either way, and a JVM in that state must not be told it merely failed
   * to seed three documents.
   */
  private List<String> seedReportForAdmission(final String admittedPeer) {
    return seedReportForAdmission(admittedPeer, null);
  }

  /**
   * {@link #seedReportForAdmission(String)} for a {@code connect cluster} that declared the admitted peer's HTTP
   * address, which is sent to the leader with the request (issue #8689). Same contract: never throws.
   */
  private List<String> seedReportForAdmission(final String admittedPeer, final DeclaredPeerHttpAddress declared) {
    try {
      // The orElseGet is the interface's contract for an HA implementation with no leader-side seeder. It is
      // unreachable from here - this IS the Raft implementation, whose override never answers empty - but
      // stating it keeps all three admission call sites written the same way.
      return (declared != null
          ? seedSecurityStateForAdmission(admittedPeer, declared)
          : seedSecurityStateForAdmission(admittedPeer))
          .orElseGet(() -> server.getSecurity().seedSecurityStateClusterWide(
              configuration.getValueAsLong(GlobalConfiguration.HA_SECURITY_SEED_RETRY_TIMEOUT)));
    } catch (final IOException | RuntimeException e) {
      // The two named cases: an IOException is the leader being unreachable, an IllegalStateException is the seed
      // not having run or its outcome not having been readable, which is what the local path raises on the leader.
      // Any other unchecked failure lands here too, which is the point - see this method's javadoc.
      LogManager.instance().log(this, Level.SEVERE,
          "Peer '%s' was added but the leader could not be asked to seed the security documents: %s. It is a "
              + "cluster member serving requests against its own copy of them; re-issue the admission to retry "
              + "the seed", e, admittedPeer, e.getMessage());
      return ALL_SEEDED_SECURITY_DOCUMENTS;
    }
  }

  @Override
  public void removePeer(final String peerId) {
    removePeer(peerId, false);
  }

  @Override
  public void removePeer(final String peerId, final boolean force) {
    if (raftHAServer == null)
      throw new RuntimeException("Raft HA server not started");
    raftHAServer.removePeer(peerId, force);
  }

  @Override
  public void transferLeadership(final String targetPeerId, final long timeoutMs) {
    if (raftHAServer == null)
      throw new RuntimeException("Raft HA server not started");
    raftHAServer.transferLeadership(targetPeerId, timeoutMs);
  }

  @Override
  public void stepDown() {
    if (raftHAServer == null)
      throw new RuntimeException("Raft HA server not started");
    raftHAServer.stepDown();
  }

  @Override
  public void leaveCluster() {
    leaveCluster(false);
  }

  @Override
  public void leaveCluster(final boolean force) {
    if (raftHAServer == null)
      throw new RuntimeException("Raft HA server not started");
    raftHAServer.leaveCluster(force);
  }

  private boolean isRaftEnabled() {
    return configuration != null
        && (configuration.getValueAsBoolean(GlobalConfiguration.HA_ENABLED)
            || configuration.isHAImplicitlyEnabled());
  }

  private void validateConfiguration() {
    final String serverList = configuration.getValueAsString(GlobalConfiguration.HA_SERVER_LIST);
    if (serverList == null || serverList.isBlank())
      throw new RuntimeException("HA_SERVER_LIST must be configured for Raft HA");

    // Validate quorum early - will throw ConfigurationException for invalid values
    final Quorum quorum = Quorum.parse(configuration.getValueAsString(GlobalConfiguration.HA_QUORUM));

    final int serverCount = serverList.split(",").length;
    if (quorum == Quorum.ALL && serverCount > 3)
      LogManager.instance().log(this, Level.WARNING,
          "HA_QUORUM=ALL with %d nodes: every node must acknowledge writes. A single slow node will throttle the cluster.",
          serverCount);
  }
}
