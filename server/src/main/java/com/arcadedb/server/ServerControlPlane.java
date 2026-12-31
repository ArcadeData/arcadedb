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
package com.arcadedb.server;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.MaintenanceCoordinator;
import com.arcadedb.engine.MaintenanceCoordinator.Operation;
import com.arcadedb.engine.OperationProgress;
import com.arcadedb.engine.OperationProgressRegistry;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.DatabaseNotFoundException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.DatabaseOperationInProgressException;
import com.arcadedb.exception.TransactionCommittedRemotelyException;
import com.arcadedb.exception.TransactionOutcomeUnknownException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.schema.ExternalBucketFiles;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.backup.AutoBackupConfig;
import com.arcadedb.server.backup.AutoBackupSchedulerPlugin;
import com.arcadedb.server.backup.BackupCoordinator;
import com.arcadedb.server.backup.BackupRetentionManager;
import com.arcadedb.server.http.HttpAuthSession;
import com.arcadedb.server.http.HttpAuthSessionManager;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.HttpSession;
import com.arcadedb.server.http.HttpSessionManager;
import com.arcadedb.server.monitor.ServerQueryProfiler;
import com.arcadedb.server.security.ApiTokenConfiguration;
import com.arcadedb.server.security.SecurityDefinitionCheck;
import com.arcadedb.server.security.SecurityGroupsNotMergeableException;
import com.arcadedb.server.security.SecurityImportIncompleteException;
import com.arcadedb.server.security.SecurityImportMode;
import com.arcadedb.server.security.SecurityImportResult;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.security.ServerSecurityUser;
import com.arcadedb.server.security.UserNameCheck;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.IPAddressBlocklist;
import com.arcadedb.utility.SafeHttpFetcher;
import com.arcadedb.utility.SystemVariableResolver;

import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.zip.ZipException;

/**
 * The server's control plane: the administrative operations that do not depend on the transport
 * that asked for them.
 * <p>
 * Every method here used to be a private method of
 * {@code com.arcadedb.server.http.handler.PostServerCommandHandler}, reachable only by parsing a
 * {@code POST /server} command string. It moved so that gRPC's {@code ArcadeDbAdminService} runs
 * the same code rather than a second implementation of the same semantics (issue #7304): the two
 * protocols differ in how a caller names an operation and how a failure is reported, not in what
 * the operation does.
 * <p>
 * What stays behind in the HTTP handler is what is genuinely HTTP: parsing the command string,
 * forwarding a write to the leader, and mapping a result to a status code. The three operations
 * that report progress while they run - restore backup, restore database, import database - live
 * here too since issue #7308; the transport supplies a {@link ProgressListener} and decides whether
 * an event becomes an SSE frame or a message on a server-streaming RPC.
 * <p>
 * <b>This class performs no authorization, and no leader routing.</b> Each transport supplies both:
 * HTTP through {@code AbstractServerHttpHandler.checkRootUser} and
 * {@code PostServerCommandHandler.forwardToLeaderIfReplica}, gRPC through
 * {@code ArcadeDbGrpcAdminService}'s {@code requireServerAdmin} and {@code requireLeader}. Adding a
 * caller means adding both gates.
 * <p>
 * <b>It also emits no metrics.</b> The {@code http.*} counters these operations carried stayed with
 * the HTTP handler, because they count HTTP requests; folding gRPC admin traffic into them would
 * have been invisible in a dashboard. gRPC counts its admin calls per method in
 * {@code GrpcMetricsInterceptor}.
 */
public class ServerControlPlane {
  /** The security documents in the order every source of the convergence signal names them (issue #8317). */
  private static final List<String> SECURITY_DOCUMENT_ORDER = List.of("users", "groups", "API tokens");
  private static final IPAddressBlocklist RESERVED_ADDRESSES = IPAddressBlocklist.defaultReservedRanges();
  /** How long a terminate waits for the statement to end when the caller does not say (issue #9680). */
  public static final  long               DEFAULT_TERMINATE_WAIT_MS = 5_000L;
  /** The longest a terminate waits, whatever the caller asks: the wait holds a request thread, and a client that needs longer polls "list queries". */
  public static final  long               MAX_TERMINATE_WAIT_MS     = 10_000L;
  /** How long {@code open database} waits for a close, a drop or a restore of the same database to end before it is refused (#15060). */
  private static final long               OPEN_WAIT_MS              = 3_000L;

  private final ArcadeDBServer server;

  /**
   * The security-convergence window used when the server does not own one (a stub server in a unit test); a real
   * server shares one {@link SecurityConvergenceGate} between every control plane, see {@link #gate()}.
   */
  private final SecurityConvergenceGate ownGate = new SecurityConvergenceGate();

  public ServerControlPlane(final ArcadeDBServer server) {
    this.server = server;
  }

  // ---------------------------------------------------------------------------------------------
  // Server lifecycle
  // ---------------------------------------------------------------------------------------------

  /**
   * Stops this server (empty {@code serverName}) or asks HA to stop a named peer. The local branch
   * schedules the stop a second out so the caller's own response can still be written before the
   * JVM exits.
   */
  public void shutdownServer(final String serverName) throws IOException {

    if (serverName.isEmpty()) {
      // SHUTDOWN CURRENT SERVER
      new Timer().schedule(new TimerTask() {
        @Override
        public void run() {
          server.stop();
          System.exit(0);
        }
      }, 1000);
    } else {
      requireHA().shutdownRemoteServer(serverName);
    }
  }

  public JSONObject getServerEvents(final String fileName) {

    final JSONArray events = fileName.isEmpty() ?
        server.getEventLog().getCurrentEvents() :
        server.getEventLog().getEvents(fileName);
    final JSONArray files = server.getEventLog().getFiles();

    return new JSONObject().put("events", events).put("files", files);
  }

  public void disconnectCluster() {

    requireHA().disconnectCluster();
  }

  /**
   * The {@code connect cluster} command, shared by the HTTP verb and the gRPC {@code ConnectCluster}
   * RPC: joins the server named by {@code serverAddress} to this node's cluster (issue #7401, which
   * decided to implement the verb rather than retire it; #7400 had already made both transports reach
   * this one method).
   * <p>
   * {@code serverAddress} is <b>one entry of {@code arcadedb.ha.serverList}</b> - {@code host},
   * {@code host:raftPort}, the longer positional forms, the {@code host:&#123;raft:..,http:..&#125;}
   * object form, any of them optionally prefixed {@code name@}. The HA implementation parses it with
   * the parser the configured server list goes through, so the peer id the joined server receives is
   * the one it derives for itself from the same address, and an operator writes here what they would
   * have written in the configuration.
   * <p>
   * Equivalent to {@code POST /api/v1/cluster/peer} and deliberately so: the same atomic Raft
   * membership change, and the same seed of the three security documents afterwards, because
   * {@code server-users.jsonl}, {@code server-groups.json} and {@code server-api-tokens.json} all live
   * outside the database directory and a snapshot install carries none of them.
   * <p>
   * <b>It now shares with that route how a failed seed is reported</b> (issue #7532, absorbing #7550). It used
   * to return {@code void} and report a residual seed failure only as a SEVERE log line, while
   * {@code POST /api/v1/cluster/peer} answered 503 for the identical condition - so the same failure was a hard
   * failure through one verb and invisible to automation through the other. The residual failure now comes back
   * as the {@link ConnectClusterResult} below, and each transport gives it the status the add-peer route gives
   * it: HTTP 503 from {@code PostServerCommandHandler}, gRPC {@code UNAVAILABLE} from
   * {@code ArcadeDbGrpcAdminService}.
   * <p>
   * <b>Reported, not thrown</b>, because the older contract this had to be reconciled with is the stronger one:
   * {@code ConnectClusterTest.Outcomes#aFailingUsersSeedDoesNotFailTheJoin} pins that the join
   * does not fail on a seed, and it must not - by the time the seed runs the peer is a committed member, and a
   * caller that retried a failed join would be retrying something that already happened. A return value says
   * "the join happened AND part of the follow-up did not" without ever saying the join failed, which an
   * exception out of this method could not. The transports, which answer a single request rather than a
   * two-part one, then choose the status - exactly as the add-peer route does, whose 503 also accompanies a
   * {@code result} field saying the peer was added.
   * <p>
   * <b>Note the direction.</b> The address names the server being <em>added</em>; the cluster that
   * grows is the one this server belongs to. That is the opposite of the pre-Raft implementation this
   * verb had in 2023 ({@code HAServer.connectToLeader}), where the local node dialled the address and
   * joined whatever cluster answered. Under Raft that reading is not a small change and is not safe to
   * offer as one: a node that is already running has a Raft log of its own, and inserting it into
   * another group whose log it does not share is the split-brain the leader-side membership change
   * exists to prevent. The Kubernetes auto-join does self-insert, and does it from {@code start()} and
   * only while this node knows no leader of its own - see {@code KubernetesAutoJoin}'s retry
   * continuation condition.
   * <p>
   * Issue #7515 asked whether the other direction should be offered too, as an explicitly destructive "reset
   * this node and bootstrap it against {@code <address>}". <b>It is not, and the reason is not the local log
   * but the credentials.</b> A Raft membership change may only be issued by the leader of the cluster being
   * joined, so a self-join has to authenticate as an administrator of a cluster this node is not a member of
   * and holds no credentials for. Neither this verb nor the gRPC RPC has a field for them, and giving them one
   * would put another cluster's root credentials in a server command. The operation the operator wants already
   * exists and is already authenticated: run this same verb on a server that is ALREADY a member of the target
   * cluster, naming the node that is joining. {@code RaftHAServer} therefore refuses an add that names its own
   * node with {@code SelfJoinNotSupportedException}, which says exactly that, instead of accepting it as the
   * no-op it used to be.
   * <p>
   * That also explains the asymmetry with {@code disconnect cluster}, which does act on the local node: leaving
   * is a statement this node's own cluster already trusts it to make, and joining is not.
   * <p>
   * Every refusal names the address, so an operator with several join attempts in flight can tell
   * which one failed:
   * <ul>
   *   <li>a blank address is an {@link IllegalArgumentException} - HTTP 400, gRPC
   *       {@code INVALID_ARGUMENT} - because the command cannot act without one;</li>
   *   <li>an address that resolves to this node's own Raft peer id is the same, as
   *       {@code SelfJoinNotSupportedException} (issue #7515): it is the shape the "make THIS node join"
   *       mistake takes, and it used to be answered 200 while doing nothing;</li>
   *   <li>HA not enabled at all, and an HA implementation that cannot change membership at runtime,
   *       are both {@link OperationNotAvailableException} - HTTP 400 (issue #12904), gRPC
   *       {@code FAILED_PRECONDITION} - a precondition of this server, not a fault of the request.</li>
   * </ul>
   * <b>Not leader-routed</b>, matching {@code POST /api/v1/cluster/peer} and matching
   * {@code PostServerCommandHandler}, which forwards neither half of the cluster pair: the Raft client
   * underneath the membership change sends it to the leader itself.
   */
  public ConnectClusterResult connectCluster(final String serverAddress) {

    if (serverAddress == null || serverAddress.isBlank())
      throw new IllegalArgumentException(
          "Connect cluster requires the address of the server to join, as [name@]host[:raftPort[:httpPort]]");

    // Not requireHA(), because that refusal would not name the address, and the address is the only
    // part of this command a caller can get wrong on the way in - the property #7400's tests pin from
    // both transports.
    final HAServerPlugin ha = server.getHA();
    if (ha == null)
      throw new OperationNotAvailableException("Cannot connect '" + serverAddress
          + "' to the cluster: ArcadeDB is not running with High Availability module enabled. Please add this setting at startup: -Darcadedb.ha.enabled=true");

    // The plugin's own seed report, when it has one (issue #8077): the Raft implementation runs the join and asks the
    // leader for the seed itself, so its embedded API reports what this verb reports, and this verb consumes that
    // report instead of asking a second time - one seed request per connect cluster, as issue #7834 requires.
    final Optional<List<String>> pluginReport;
    try {
      pluginReport = ha.connectClusterAndReportSeed(serverAddress);
    } catch (final UnsupportedOperationException e) {
      // What this is for is HAServerPlugin.connectCluster's default - an HA implementation with no
      // runtime membership - which is a precondition of this server and must not reach gRPC as
      // INTERNAL through the unchecked-exception path. The arm cannot tell that apart from an
      // UnsupportedOperationException raised deeper in a working implementation, so it relays the
      // message rather than asserting which one it caught: what it changes is the status, and a
      // request that cannot succeed by being retried is a precondition failure either way.
      throw new OperationNotAvailableException(
          "Cannot connect '" + serverAddress + "' to the cluster: " + e.getMessage());
    }

    // Seed the newly joined peer with the current security documents, exactly as PostAddPeerHandler does
    // after its own addPeer: server-users.jsonl, server-groups.json and server-api-tokens.json all live
    // under <server-root>/config/, outside the database directory, so snapshot install covers none of them
    // and the new peer would run with a stale user set, a stale group document and a stale token store until
    // the next cluster-wide change of each kind.
    //
    // On Raft the request below is never issued: RaftHAPlugin.connectClusterAndReportSeed has already asked the
    // leader, and pluginReport is that answer (issue #8077). What follows covers an implementation that leaves
    // the seed to this verb.
    //
    // ASKED OF THE LEADER rather than run here (issue #7834). This verb does not require the local node to be
    // the leader - only the membership change underneath it is routed there - while the leader already seeds
    // every membership change of its own accord (issue #7531). Two seeders meant two JVMs, each holding only
    // its own ServerSecurity monitor, and that monitor is precisely what stops a revocation committing mid-seed
    // from being undone by the whole document a seed carries (issue #7373). One seeder, on the leader, is the
    // fix; the seed there still reads each document under that monitor and still retries within a bounded
    // budget. It stays UNCONDITIONAL - see ServerSecurity.seedSecurityStateClusterWide for why a precondition
    // would refuse the very peer a seed is sent to repair.
    //
    // Still best-effort in the sense that matters to the caller: the peer is already a committed member and a
    // seed failure does not - and must not - fail the join, or the caller would retry a join that already
    // happened. What it is not is silent.
    //
    // The catch is the contract, not defensiveness: NOTHING raised while seeding may escape and be read as a
    // failed join, because by this point the peer is a committed member. That now includes the IOException the
    // request itself can raise when the leader cannot be reached.
    try {
      // An implementation that reported no seed of its own (the HAServerPlugin default, so never Raft) gets the seed
      // this verb always ran for it. Within that, an empty Optional means it has no leader-side seeder either, and
      // the local seed is then what it has always been.
      final List<String> failedSeeds;
      if (pluginReport.isPresent())
        failedSeeds = pluginReport.get();
      else
        failedSeeds = ha.seedSecurityStateForAdmission(serverAddress)
            .orElseGet(() -> server.getSecurity().seedSecurityStateClusterWide(
                server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_SECURITY_SEED_RETRY_TIMEOUT)));
      if (!failedSeeds.isEmpty())
        LogManager.instance().log(this, Level.SEVERE,
            "Connect cluster joined '%s' but these security documents could not be seeded to it: %s. That peer is a "
                + "cluster member serving requests against its own copy of them; reissue the change, or re-run "
                + "connect cluster, before treating it as consistent", serverAddress, String.join(", ", failedSeeds));
      return new ConnectClusterResult(serverAddress, failedSeeds);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.SEVERE,
          "Connect cluster joined '%s' but the security seed could not be run at all: %s. That peer is a cluster "
              + "member serving requests against its own security documents", e, serverAddress, e.getMessage());
      // The seed did not run, so no document is known to have landed: report all three rather than none. An
      // empty list here would be the silence this issue exists to remove, and it would be a lie of exactly the
      // useful kind - the caller would read "joined, everything seeded" from a path where nothing was seeded.
      return new ConnectClusterResult(serverAddress, HAServerPlugin.ALL_SEEDED_SECURITY_DOCUMENTS);
    }
  }

  /**
   * What {@code connect cluster} reports back: the address that was joined, and the security documents that
   * could NOT be seeded to it afterwards (issue #7532, absorbing #7550).
   * <p>
   * The join itself always succeeded when this is returned - a join that failed leaves by an exception instead -
   * so a caller must not read a non-empty {@link #failedSeeds()} as "the peer is not a member". It is a member,
   * and it is enforcing its own copy of the named documents until the change is reissued or the verb re-run,
   * which is idempotent on the membership change.
   *
   * @param serverAddress the address as it was given to the verb
   * @param failedSeeds   the document names, in the order {@code seedSecurityStateClusterWide} reports them;
   *                      empty for a clean join
   */
  public record ConnectClusterResult(String serverAddress, List<String> failedSeeds) {
    public ConnectClusterResult {
      failedSeeds = List.copyOf(failedSeeds);
    }

    /** Whether the join left at least one security document unseeded on the new peer. */
    public boolean hasFailedSeeds() {
      return !failedSeeds.isEmpty();
    }

    /**
     * The one-line summary both transports report, worded as {@code PostAddPeerHandler.addPeerResponse} words
     * the identical condition so an operator reading two verbs' output reads one sentence.
     */
    public String errorMessage() {
      return "Server '" + serverAddress + "' joined the cluster, but these security documents could NOT be seeded "
          + "to it: " + String.join(", ", failedSeeds);
    }

    /** The remediation half, kept apart from {@link #errorMessage()} because Studio renders the two differently. */
    public String detailMessage() {
      return "The new peer keeps its own copy of them - which for a node re-added after time out of the cluster "
          + "can still hold a user dropped since, a group narrowed since or a token revoked since - until the next "
          + "cluster-wide change of that kind. Re-run 'connect cluster' for the same address to reissue the seed "
          + "(the membership change is idempotent), or reissue the change, before treating the peer as consistent. "
          + "Raise arcadedb.ha.securitySeedRetryTimeout if the cluster routinely needs longer to reach a quorum.";
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Probes
  // ---------------------------------------------------------------------------------------------

  /**
   * Liveness. Reaching a request handler at all proves the process is live, so this deliberately
   * does not consult server status: a node still warming up must not be killed.
   * <p>
   * The one exception is a crash-loop that the HA layer has just escalated and given up on (issue #7622): the
   * automatic remedies in this process are exhausted, so liveness fails and Kubernetes performs the one process
   * restart the SEVERE alert calls for, rather than an operator having to notice it and do it by hand.
   * <p>
   * Only ONE restart (issue #7736): {@link HAServerPlugin#isCrashLoopRestartPending()} is {@code true} only for an
   * escalation recorded in this lifetime. A restarted process that inherits the record and still crash-loops stays
   * live - out of the Service through readiness, but alive and inspectable - because another restart cannot cure a
   * cause served by the leader, and failing liveness on it again was a perpetual {@code CrashLoopBackOff}.
   */
  public boolean isLive() {
    final HAServerPlugin ha = server != null ? server.getHA() : null;
    return ha == null || !ha.isCrashLoopRestartPending();
  }

  /**
   * Readiness, as {@code GET /ready} computes it: {@code null} when the node is ready to serve, and
   * otherwise the reason it is not. Returning the reason rather than a boolean keeps the HTTP body
   * and the gRPC status description identical.
   */
  public String notReadyReason() {
    final String hold = notReadyReasonBeforeSecurityGate();
    if (hold != null)
      return hold;

    if (isHAReadinessRequired()) {
      // Consensus readiness says nothing about the three security documents, which do not travel in the Raft
      // snapshot and reach a new peer only through the admission seed (issue #7532).
      final HAServerPlugin ha = server.getHA();
      if (ha != null)
        return securityConvergenceStatus(ha).reason();
    }

    return null;
  }

  private boolean isHAReadinessRequired() {
    return server.getConfiguration().getValueAsBoolean(GlobalConfiguration.SERVER_READINESS_REQUIRES_HA)
        && server.getConfiguration().getValueAsBoolean(GlobalConfiguration.HA_ENABLED);
  }

  /**
   * Every readiness check that comes before the security-convergence gate, in the order they are answered. Split out so
   * the status document evaluates the gate only where the probe would reach it (issue #8555): the gate is not a pure
   * read, it opens its window on first sight, and a status poll during catch-up must not start the clock of a node that
   * {@code /api/v1/ready} still holds for another reason.
   */
  private String notReadyReasonBeforeSecurityGate() {
    if (server.getStatus() != ArcadeDBServer.STATUS.ONLINE)
      return "Server not started yet";

    // Checked BEFORE - and outside - the readinessRequiresHA gate below, because it answers a different question
    // (issue #7118). That gate is opt-in and about a node that is BEHIND: still joining, still replaying, which a
    // deployment can reasonably choose to serve from. A wedged replication-log writer is not that. Ratis rejects
    // every append after it, so the node cannot catch up and cannot become caught up, and everything it serves is
    // frozen at the moment the writer failed. Gating this on an opt-in switch would leave the default deployment
    // - the one the issue describes, a 3-node cluster behind a Service - routing a third of its reads to a
    // replica that silently stopped moving.
    final String logFailure = haRaftLogFailure();
    if (logFailure != null)
      return "Replication log writer has failed on this node: " + logFailure;

    // Its own branch, and outside the gate, for the same reason and one more (issue #7872). The halt used to be
    // reported through the generic getReadinessSignal() branch below, so an operator was told the node "has not
    // caught up" when it had stopped applying permanently and would never catch up - the one wording that points
    // at waiting, which is the one thing that cannot work here. And because it was reported only through that
    // branch, it was reported only when readinessRequiresHA was on; with the gate off the node answered 204 with
    // a dead state machine, which is a worse variant of the same gap rather than a deployment choice.
    final String criticalHalt = haCriticalHalt();
    if (criticalHalt != null)
      return "Replication state machine has halted after a critical error on this node " + criticalHalt
          + ". It applies no further entries and does not recover in place: restart this node.";

    // Issue #12552: the same kind of stop, which the HA layer may still clear by itself (a restart that succeeds, a stuck
    // close that ends). Outside the readinessRequiresHA gate for the reason the halt is: the node is not behind.
    final String replicationFailure = haReplicationFailure();
    if (replicationFailure != null)
      return "Replication has stopped on this node and is not being recovered: " + replicationFailure;

    // Issue #12552: a client listener thread that died (an OutOfMemoryError is enough) leaves its port closed or
    // accepting connections nobody answers, while the rest of the server stays up.
    final String listenerFailure = listenerFailure();
    if (listenerFailure != null)
      return listenerFailure;

    // Checked here for the same reason and on the same terms as the log failure above (issue #7519): the
    // readinessRequiresHA gate below is about a node that is BEHIND the cluster, and this node is not behind -
    // its database directory is being replaced under it from the cluster's bootstrap baseline, or it is
    // knowingly holding a copy that baseline did not adopt. Either way what it would serve is not the cluster's
    // data, on any protocol, and only the tail of the first case (the file swap) is deflected today, and only
    // on HTTP. Placed AFTER the log failure because a wedged log writer is the more fundamental report: a node
    // in both states cannot finish the bootstrap install either.
    final String bootstrapWindow = haBootstrapWindow();
    if (bootstrapWindow != null)
      return bootstrapWindow;

    if (server.getConfiguration().getValueAsBoolean(GlobalConfiguration.SERVER_READINESS_REQUIRES_HA)
        && server.getConfiguration().getValueAsBoolean(GlobalConfiguration.HA_ENABLED)) {
      final HAServerPlugin ha = server.getHA();
      if (ha == null || ha.getElectionStatus() != HAServerPlugin.ELECTION_STATUS.DONE)
        return "Node has not yet joined the Raft group";

      final long maxLag = Math.max(0L, server.getConfiguration().getValueAsLong(GlobalConfiguration.SERVER_READINESS_HA_MAX_LAG));
      if (ha.getReadinessSignal(maxLag) == HAServerPlugin.READINESS_SIGNAL.NOT_READY)
        return "Node is not yet in the Raft configuration or has not caught up";
    }

    return null;
  }

  /**
   * The issue #7532 readiness gate: what it sees on this node. {@link SecurityConvergenceStatus#reason()} is why this
   * node is not ready to enforce the cluster's security documents, and {@code null} when it is - or when the bounded
   * convergence window has expired and the node is reporting READY anyway. The rest of the status is what
   * {@code GET /api/v1/cluster} publishes (issue #8555).
   * <p>
   * <b>The gap it closes.</b> {@link HAServerPlugin#getReadinessSignal(long)} asks whether this node has a
   * leader, is in the configuration and has replayed the committed log. None of that covers
   * {@code server-users.jsonl}, {@code server-groups.json} or {@code server-api-tokens.json}: they live outside
   * the database directory, no snapshot install carries them, and the only thing that puts the cluster's copy on
   * a new peer is the seed the admission verbs run <em>after</em> the membership change commits. So there is a
   * window in which a peer is a member, is caught up, answers READY, and is serving requests against the
   * credentials, groups and API tokens in its own config directory. Issue #7521's bounded retry shortens the
   * failure case; it cannot close the window, because the window opens before the seed's first attempt.
   * <p>
   * <b>Why it is armed only on a runtime join (issue #7819).</b> "This node has never installed a replicated
   * copy" is the only form of the question a node can answer by itself, and it is also true of every node of a
   * cluster that has simply never replicated a security document - nobody has run a {@code create user} since the
   * cluster was built. Gating on it alone would hold every such deployment's readiness for the whole window at
   * every start, for a condition that is not a fault, which is why issue #7532 had to ship it off by default. The
   * event that tells the two apart is {@link HAServerPlugin#hasJoinedClusterAtRuntime()}: this node was added to
   * the Raft configuration by a change it applied, having not been in it before. A statically configured member,
   * restarted or not, never is; a peer admitted by {@code addPeer}, {@code connect cluster} or a
   * {@code KubernetesAutoJoin} self-join always is. So the gate is armed only there, and the window can default
   * on. Being armed also proves the cluster has another peer the documents can come from - it was added to a
   * configuration that did not contain it - so no separate single-node test is needed, and none is made: the
   * static peer count {@code getConfiguredServers()} reads is the node's own declared
   * {@code arcadedb.ha.serverList}, not the live configuration, and a joiner's declared list is whatever its
   * operator wrote rather than the cluster it was added to.
   * <p>
   * <b>What counts as converged on a joiner (issue #8317).</b> Not a recorded replicated fingerprint alone: a node
   * removed from the cluster and re-added with its config volume retained holds one for every document, from its
   * previous membership, and would be released on the first probe while enforcing a user dropped, a group
   * narrowed or a token revoked while it was out. So on an armed node a document also has to have been installed
   * from an entry committed after the configuration change that (last) added it -
   * {@link HAServerPlugin#securityDocumentsNotInstalledSinceRuntimeJoin()} - which is the admission seed or a
   * later change to that document.
   * <p>
   * <b>Why it is bounded.</b> A joiner that is never seeded - the leader-side seed dropped, the retry budget
   * exhausted - must not stall a rolling restart or a scale-up forever. So the wait is
   * {@code arcadedb.ha.securityConvergenceReadinessTimeout}, and when it expires the node reports READY with a
   * single SEVERE line naming the documents - the explicit, logged decision, rather than a silent deadlock or a
   * silent pass. {@code 0} still disables the gate entirely.
   * <p>
   * <b>The bound is per join (issue #8414).</b> The window is cleared by convergence and by the join index moving
   * forward ({@link HAServerPlugin#getRuntimeJoinIndex()}): a re-add, or a snapshot install that moves the join
   * boundary (issue #8353), is a new join with a window and a give-up decision of its own. Nothing else clears it,
   * and a disarmed reading does not even look at it, so a Raft server that is briefly unreadable cannot restart
   * the bound.
   * <p>
   * <b>A static member caught up by snapshot install is held too, without being armed (issue #8432).</b> Removed
   * while down, re-added and caught up past the leader's compaction point, it never observes the re-add, so the
   * runtime-join event above never happens for it, while no snapshot carries the security documents. On an unarmed
   * node that installed a snapshot from the leader ({@link HAServerPlugin#getLastSnapshotInstallIndex()}) and has not
   * had its documents confirmed since - in this process or, through the hold marker, a previous one (issue #8465) -
   * the gate waits for {@link HAServerPlugin#securityDocumentsNotConfirmedSinceSnapshotInstall()}: the leader-confirmed
   * match the install asks for, or the seed a mismatch triggers. The fingerprints are not consulted there, and the
   * same bounded window applies, keyed by the install index the way an armed node's is keyed by its join index.
   * <p>
   * <b>A leader is not held (issue #8465).</b> Every piece of evidence that releases the gate comes from a leader
   * that is not this node: the seed it submits, a later change it replicates, or the match it answers to
   * {@code SecurityCatchUp}, which asks nobody while this node leads. A node that wins an election while still
   * unconfirmed - right after its install, or right after a restart that restored its hold - would therefore wait
   * out the whole window for evidence that cannot arrive, and then report a give-up whose advice does not apply. It
   * is also not protected by the hold: the followers forward their writes to it whatever its readiness says. So a
   * leader reports READY with one WARNING per join or install naming the unconfirmed documents, the window is
   * restarted rather than spent, and the hold itself is left in place: when this node steps down, the catch-up asks
   * the new leader and the gate holds it, with a full window, until that answer arrives.
   */
  private SecurityConvergenceStatus securityConvergenceStatus(final HAServerPlugin ha) {
    final SecurityConvergenceGate gate = gate();
    final long window = server.getConfiguration()
        .getValueAsLong(GlobalConfiguration.HA_SECURITY_CONVERGENCE_READINESS_TIMEOUT);
    if (window <= 0)
      return SecurityConvergenceStatus.NOT_CONVERGING;

    final List<String> unconverged;
    final long joinIndex;
    final boolean armed;
    final boolean leading;
    try {
      // Not a runtime joiner: a member of a cluster that has never replicated a security document, which is not a
      // fault (issue #7819). Not gated, and decided BEFORE anything is read or reset (issue #8414, #8388): a node
      // that reads false here because its Raft state was unreadable this tick - RaftHAPlugin answers false while
      // raftHAServer is null - keeps the deadline it already opened. Deciding the convergence reset first would
      // let such a reading clear it on a re-added node, whose fingerprints from its previous membership make the
      // disarmed union empty.
      if (!ha.hasJoinedClusterAtRuntime()) {
        // Issue #8432: a static member removed while down, re-added and caught up by a snapshot install past the
        // leader's compaction point is never armed, yet it may hold documents the cluster has since changed. Every
        // such install holds it until they are confirmed. Read FIRST, and nothing is held or reset
        // without one: an unreadable Raft server reports none, so the #8414 rule above holds here too. The
        // fingerprints are not consulted - a cluster that never replicated a security document has none anywhere,
        // which is exactly what #7819 must not hold - only the installs and matches recorded since the install.
        final long installIndex = ha.getLastSnapshotInstallIndex();
        if (installIndex <= 0)
          return SecurityConvergenceStatus.NOT_CONVERGING;
        unconverged = ha.securityDocumentsNotConfirmedSinceSnapshotInstall();
        joinIndex = installIndex;
        armed = false;
      } else {
        final ServerSecurity security = server.getSecurity();
        final List<String> neverInstalled = security == null ? List.of() : security.unconvergedClusterSecurityDocuments();
        // A recorded fingerprint says the cluster installed a document here at SOME point, which a node re-added
        // with its config volume retained satisfies from its previous membership (issue #8317). On a runtime joiner
        // the document must also have been installed after the change that (last) added it.
        unconverged = unionInDocumentOrder(neverInstalled, ha.securityDocumentsNotInstalledSinceRuntimeJoin());
        joinIndex = ha.getRuntimeJoinIndex();
        armed = true;
      }
      leading = !unconverged.isEmpty() && ha.isLeader();
    } catch (final Exception e) {
      // Same reasoning as haRaftLogFailure(): a probe that propagates is answered with a 500 the orchestrator
      // reads as "unknown" rather than as an answer. A signal that cannot be read is treated as absent.
      LogManager.instance().log(this, Level.WARNING,
          "Cannot read the security-convergence signal for the readiness probe", e);
      return SecurityConvergenceStatus.NOT_CONVERGING;
    }

    // A later join is a fresh window (issue #8414, #8382): a node whose first window expired unconverged and that
    // the operator then re-added - as the give-up line tells them to - must be held again, and report its own
    // give-up, rather than inherit a window the previous join already spent. Only a join index that moves FORWARD
    // counts, so a reading that reports none cannot restart the bound.
    // Shared by the HTTP and gRPC surfaces (issue #8446), so the transition is made once, under the gate's monitor
    // (double-checked: the lock is taken only when the join moves), and the new index is published LAST: a probe that
    // reads it is guaranteed to see the cleared window, so no window it then opens is zeroed behind its back.
    if (joinIndex > gate.joinIndex)
      synchronized (gate) {
        if (joinIndex > gate.joinIndex) {
          gate.windowOpenedAt = 0L;
          gate.giveUpLogged = false;
          gate.joinIndex = joinIndex;
        }
      }

    if (unconverged.isEmpty()) {
      // Converged on an armed reading, or on an unarmed one that reports an install (issue #8432): forget the
      // window. A disarmed reading without an install never gets here (see above), and that is not a detail -
      // resetting on it would restart the bound on every blip of the Raft server, and a node whose HA layer is
      // flapping would never reach the give-up branch at all. The bound has to be a bound.
      // Not under the gate's monitor (issue #8446): this runs on every converged probe of both surfaces. A reading
      // that converges at the instant another surface's reading expires the window can clear the give-up flag that
      // one just set, so a flapping signal may log the give-up twice; a duplicate log line is the whole cost.
      gate.windowOpenedAt = 0L;
      gate.giveUpLogged = false;
      return new SecurityConvergenceStatus(false, List.of(), armed, joinIndex, 0L, false, false, null);
    }

    if (leading) {
      // Nobody can confirm a leader's documents (issue #8465): time spent leading is not time spent waiting, so the
      // window restarts, and a step-down is held for a full one while its catch-up asks the new leader. A window that
      // already gave up stays given up: its give-up is the bound's final answer for this join, and restarting it would
      // pull a node that has been READY for hours out of the Service because it once led an election.
      if (!gate.giveUpLogged)
        gate.windowOpenedAt = 0L;
      if (gate.claimLeaderLog(joinIndex))
        LogManager.instance().log(this, Level.WARNING,
            "This node leads the cluster while its security documents are still unconfirmed since %s: %s. Nobody can "
                + "confirm them while it leads, so readiness is not held for them; its security catch-up asks the next "
                + "leader it observes, and readiness is held again until that answer arrives. Reissue the change if "
                + "this node may hold a user dropped, a group narrowed or a token revoked while it was away",
            armed ? "it was added to the cluster" : "its snapshot install at index " + joinIndex,
            String.join(", ", unconverged));
      return new SecurityConvergenceStatus(false, unconverged, armed, joinIndex, gate.windowOpenedAt, gate.giveUpLogged, true,
          null);
    }

    final long now = System.currentTimeMillis();
    if (gate.windowOpenedAt == 0L)
      gate.windowOpenedAt = now;

    if (now - gate.windowOpenedAt < window)
      return new SecurityConvergenceStatus(true, unconverged, armed, joinIndex, gate.windowOpenedAt, false, false,
          "Cluster security documents have not reached this node yet: " + String.join(", ", unconverged)
              + ". It is a cluster member enforcing its own copy of them");

    if (gate.claimGiveUp(unconverged, armed)) {
      if (!armed)
        // A static member (issue #8465): it was never admitted, so 'connect cluster' is not its remedy. What asks the
        // leader again is its own catch-up - on the next leader change, or once per start - or an admission route.
        LogManager.instance().log(this, Level.SEVERE,
            "Reporting READY after waiting %dms for the leader to confirm this node's security documents, which it "
                + "has not done since the snapshot install at index %d: %s. No snapshot carries them, so this node may "
                + "be enforcing a user dropped, a group narrowed or a token revoked while it was away. Restart this "
                + "node or re-POST it to /api/v1/cluster/peer on any other member to ask again, or reissue the change. "
                + "Readiness is not held any longer because a node the leader never answers must not stall a rolling "
                + "restart; raise arcadedb.ha.securityConvergenceReadinessTimeout to wait longer", window, joinIndex,
            String.join(", ", unconverged));
      else
        LogManager.instance().log(this, Level.SEVERE,
            "Reporting READY after waiting %dms for the cluster's security documents, which never reached this node: "
                + "%s. This node is a cluster member enforcing its own copy of them - a user dropped since, a group "
                + "narrowed since or a token revoked since is still good here. Re-run 'connect cluster' or re-POST "
                + "/api/v1/cluster/peer for this node to reissue the seed, or reissue the change. Readiness is not "
                + "held any longer because a node that is never seeded must not stall a rolling restart; raise "
                + "arcadedb.ha.securityConvergenceReadinessTimeout to wait longer", window, String.join(", ", unconverged));
    }
    return new SecurityConvergenceStatus(false, unconverged, armed, joinIndex, gate.windowOpenedAt, true, false, null);
  }

  /**
   * What the security-convergence gate sees on this node right now, for {@code GET /api/v1/cluster} (issue #8555). It
   * evaluates the same window the readiness probe does and on the same shared state, so the status document and
   * {@code /api/v1/ready} cannot disagree, and it is {@link SecurityConvergenceStatus#NOT_CONVERGING} where the gate
   * does not apply: no HA layer, readiness that does not depend on it, or a node the probe still holds for an earlier
   * reason - the gate is only evaluated where the probe would reach it, because evaluating it opens its window. It is
   * therefore not a pure read: on a node the probe would reach the gate for, a poll opens the window and can emit the
   * one-shot give-up line, exactly as a probe would.
   */
  public SecurityConvergenceStatus getSecurityConvergenceStatus() {
    if (!isHAReadinessRequired())
      return SecurityConvergenceStatus.NOT_CONVERGING;
    if (notReadyReasonBeforeSecurityGate() != null) {
      // A window that already gave up stays reported while the node is briefly held for another reason, so the critical
      // alert does not flap with replication lag. Read from what the give-up recorded, never by evaluating the gate: an
      // evaluation can reset the window on a moved join index and open a fresh one, which is a clock the readiness
      // probe has not reached.
      final SecurityConvergenceGate gate = gate();
      if (gate.giveUpLogged)
        return new SecurityConvergenceStatus(false, gate.gaveUpDocuments, gate.gaveUpArmed, gate.joinIndex, gate.windowOpenedAt,
            true, false, null);
      return SecurityConvergenceStatus.NOT_CONVERGING;
    }
    final HAServerPlugin ha = server.getHA();
    return ha == null ? SecurityConvergenceStatus.NOT_CONVERGING : securityConvergenceStatus(ha);
  }

  /** The server's own convergence window, or this instance's when the server has none (a stub in a unit test). */
  SecurityConvergenceGate gate() {
    final SecurityConvergenceGate shared = server.getSecurityConvergenceGate();
    return shared != null ? shared : ownGate;
  }

  /** The documents named by either list, in the order users, groups, API tokens both of them report. */
  private static List<String> unionInDocumentOrder(final List<String> a, final List<String> b) {
    if (b == null || b.isEmpty())
      return a;
    if (a.isEmpty())
      return b;
    final List<String> union = new ArrayList<>(3);
    for (final String document : SECURITY_DOCUMENT_ORDER)
      if (a.contains(document) || b.contains(document))
        union.add(document);
    return union;
  }

  /**
   * The HA layer's persistent log-write failure, or {@code null} when there is none to report - including when
   * there is no HA layer at all. Reads {@link HAServerPlugin#getRaftLogFailure()}, the signal issue #7037 built
   * for the {@code HealthMonitor}'s in-place restart and issue #7118 gave its second consumer.
   * <p>
   * Defensive against a plugin that throws: readiness is a probe, and a probe that propagates an exception is
   * answered with a 500 the orchestrator reads as "unknown" rather than as the NOT READY the failing node
   * deserves. A signal that cannot be read is treated as absent, leaving the gates below to decide.
   * <p>
   * Consulted without first testing {@code HA_ENABLED}, and that is what the null check here stands in for: a
   * server with HA disabled registers no plugin, so {@link ArcadeDBServer#getHA()} is {@code null} and this is
   * already the whole answer. Reading the setting as well would only add a second way to say the same thing, and
   * a worse one - the plugin's presence is the fact, the setting is the intent that produced it.
   */
  private String haRaftLogFailure() {
    final HAServerPlugin ha = server.getHA();
    if (ha == null)
      return null;
    try {
      return ha.getRaftLogFailure();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot read the HA log-failure signal for the readiness probe", e);
      return null;
    }
  }

  /**
   * The HA layer's first-formation bootstrap reason for not serving clients, or {@code null} when there is none -
   * including when there is no HA layer at all (issue #7519). Reads
   * {@link HAServerPlugin#getBootstrapWindowReason()}; see it for what the window is and why it is not behind
   * {@code arcadedb.server.readinessRequiresHA}.
   * <p>
   * Defensive against a plugin that throws, on the same terms as {@link #haRaftLogFailure()}: a probe that
   * propagates is answered with a 500 the orchestrator reads as "unknown" rather than as an answer, so a signal
   * that cannot be read is treated as absent and the remaining gates decide.
   */
  private String haBootstrapWindow() {
    final HAServerPlugin ha = server.getHA();
    if (ha == null)
      return null;
    try {
      return ha.getBootstrapWindowReason();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING,
          "Cannot read the HA bootstrap-window signal for the readiness probe", e);
      return null;
    }
  }

  /**
   * The HA layer's critical-halt description, or {@code null} when there is none to report - including when there
   * is no HA layer at all (issue #7872). Reads {@link HAServerPlugin#getCriticalHaltReason()}.
   * <p>
   * Same shape and same defensiveness as {@link #haRaftLogFailure()} above, deliberately: both answer "has this
   * node's replication stopped for good", both are consulted outside the {@code readinessRequiresHA} gate, and a
   * probe that propagated an exception would be answered with a 500 the orchestrator reads as "unknown" rather
   * than as the NOT READY the failing node deserves.
   */
  private String haCriticalHalt() {
    final HAServerPlugin ha = server.getHA();
    if (ha == null)
      return null;
    try {
      return ha.getCriticalHaltReason();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot read the HA critical-halt signal for the readiness probe", e);
      return null;
    }
  }

  /**
   * The HA layer's description of a replication that stopped and is not being recovered, or {@code null} (issue #12552).
   * Reads {@link HAServerPlugin#getReplicationFailureReason()}, with the defensiveness of {@link #haCriticalHalt()}.
   */
  private String haReplicationFailure() {
    final HAServerPlugin ha = server.getHA();
    if (ha == null)
      return null;
    try {
      return ha.getReplicationFailureReason();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot read the HA replication-failure signal for the readiness probe",
          e);
      return null;
    }
  }

  /**
   * The first client listener thread found dead, the HTTP server's or a plugin's, or {@code null} (issue #12552). A
   * plugin that throws is skipped: a signal that cannot be read is treated as absent, as for the HA signals above.
   */
  private String listenerFailure() {
    final HttpServer http = server.getHttpServer();
    if (http != null) {
      final String failure = listenerFailureOf(http);
      if (failure != null)
        return failure;
    }
    final Collection<ServerPlugin> plugins;
    try {
      plugins = server.getPlugins();
    } catch (final RuntimeException e) {
      // No plugin manager (a server that was never started): no plugin listener to report
      return null;
    }
    for (final ServerPlugin plugin : plugins) {
      final String failure = listenerFailureOf(plugin);
      if (failure != null)
        return failure;
    }
    return null;
  }

  private String listenerFailureOf(final ServerPlugin plugin) {
    try {
      return plugin.getListenerFailure();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Cannot read the listener state of '%s' for the readiness probe", e,
          plugin.getName());
      return null;
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Discovery
  // ---------------------------------------------------------------------------------------------

  /**
   * The databases {@code user} is allowed to see, in the server's own order. A null user - a server
   * with security disabled - sees all of them.
   * <p>
   * Listing is the one control-plane read that is not root-only on either transport, so the answer
   * has to be narrowed to the caller instead: over HTTP, {@code list databases} and
   * {@code GET /api/v1/databases} both filter here, and the gRPC {@code ListDatabases} does too
   * since issue #7304. {@code ExistsDatabase} deliberately does not - it tests one name the caller
   * already knows, and {@code GetExistsDatabaseHandler} says the same of its HTTP counterpart.
   */
  public static Set<String> filterAuthorizedDatabases(final ServerSecurityUser user, final Collection<String> databaseNames) {
    final Set<String> authorized = new LinkedHashSet<>(databaseNames.size());
    for (final String databaseName : databaseNames)
      if (user == null || user.canAccessToDatabase(databaseName))
        authorized.add(databaseName);
    return authorized;
  }

  /**
   * The value of a server setting as {@code user} may read it: {@link GlobalConfiguration#publishableValue} for the server
   * administrator, and for everyone else the same with {@code arcadedb.server.defaultDatabases} masked whole, as it names
   * databases, their users and groups and the sources they are loaded from. A {@code null} user is not the administrator.
   */
  public static Object publishableSettingValue(final GlobalConfiguration setting, final Object value,
      final ServerSecurityUser user) {
    if (setting == GlobalConfiguration.SERVER_DEFAULT_DATABASES && value != null && !value.toString().isEmpty()
        && (user == null || !ServerSecurityUser.isServerAdministrator(user.getName())))
      return "*****";
    return setting.publishableValue(value);
  }

  /**
   * The databases {@code user} is allowed to see on this server.
   */
  public Set<String> listAuthorizedDatabases(final ServerSecurityUser user) {
    // Open or not (issue #11068): the next request opens one closed for idleness or not opened at startup
    return filterAuthorizedDatabases(user, server.getAvailableDatabaseNames());
  }

  /**
   * The long-running maintenance operations (CHECK DATABASE, REBUILD INDEX, COMPACT INDEX, backup,
   * import) this server is running for {@code databaseName}, oldest first. Reads only the lock-free
   * {@link OperationProgressRegistry} snapshot - no database access, no transaction - so it is safe to
   * poll at any frequency and cannot interfere with the operation being watched.
   * <p>
   * The registry is keyed by database name, which is why a missing name is refused rather than answered
   * with an empty list: "nothing is running" would be a lie told to a caller that named nothing. HTTP
   * maps the refusal to 400 and gRPC to {@code INVALID_ARGUMENT}.
   * <p>
   * Deliberately process-local, as the registry is: each node reports what it is doing, which is what an
   * operator polling that node wants to see.
   * <p>
   * A step names the type or index it works on and counts its records, so a {@code user} who may not read every type of the
   * database gets the entries without that step detail ({@link OperationProgress#withoutStepDetail()}). The same when the
   * database is not open, as its types cannot be asked then. Whether the caller may access the database at all is the
   * caller's to check first.
   */
  public List<OperationProgress> getProgress(final String databaseName, final ServerSecurityUser user) {
    if (databaseName == null || databaseName.isEmpty())
      throw new IllegalArgumentException("Database parameter is null");

    final List<OperationProgress> operations = OperationProgressRegistry.instance().getOperations(databaseName);
    if (operations.isEmpty() || readsEveryType(databaseName, user))
      return operations;

    final List<OperationProgress> redacted = new ArrayList<>(operations.size());
    for (final OperationProgress operation : operations)
      redacted.add(operation.withoutStepDetail());
    return redacted;
  }

  /** Never opens a database, nor waits for the lock an open takes: a poll must stay free of both. */
  private boolean readsEveryType(final String databaseName, final ServerSecurityUser user) {
    if (user == null)
      return false;
    if (ServerSecurityUser.isServerAdministrator(user.getName()))
      return true;

    final ServerDatabase database = server.getRegisteredDatabase(databaseName);
    if (database == null || !database.isOpen())
      return false;
    try {
      return SecurityHelper.canReadEveryType(database, user.getDatabaseUser(database));
    } catch (final RuntimeException e) {
      // closed or dropped under this poll
      LogManager.instance().log(this, Level.FINE, "Cannot resolve the types of database '%s': %s", null, databaseName,
          e.getMessage());
      return false;
    }
  }

  /**
   * The server's open HTTP authentication sessions, the administrative view {@code GET /api/v1/sessions}
   * gives root and, since issue #7310, the gRPC {@code ListSessions} gives it too.
   * <p>
   * Empty on a server running without the HTTP listener: {@link ArcadeDBServer#getHttpServer()} is then
   * null - the state {@code GrpcServerPlugin} already handles when it wires the gRPC auth interceptor -
   * and a server with no HTTP listener genuinely has no HTTP sessions. That is an answer, not a failure,
   * so a gRPC-only operator gets an empty list rather than an error it cannot act on.
   */
  public List<HttpAuthSession> listHttpSessions() {
    final HttpServer httpServer = server.getHttpServer();
    if (httpServer == null)
      return List.of();

    final HttpAuthSessionManager sessionManager = httpServer.getAuthSessionManager();
    return sessionManager == null ? List.of() : sessionManager.getActiveSessions();
  }

  // ---------------------------------------------------------------------------------------------
  // Running statements and transaction sessions (issue #9680)
  // ---------------------------------------------------------------------------------------------

  /**
   * The statements this server is running that {@code user} may see: every one for the server administrator, the user's
   * own for anybody else. Optionally only those against {@code database} or carrying {@code tag}.
   * <p>
   * A statement leaves the list only once the server has stopped working on it - its rollback and cleanup included - so
   * a statement missing from it is a statement that is over.
   */
  public JSONArray listQueries(final ServerSecurityUser user, final String database, final String tag) {
    final JSONArray result = new JSONArray();
    for (final RunningQuery query : server.getRunningQueries().getRunning())
      if (isVisible(user, query) && (database == null || database.equals(query.getDatabase()))
          && (tag == null || tag.equals(query.getTag())))
        result.put(query.toJSON().put("server", server.getServerName()));
    return result;
  }

  /**
   * Terminates a running statement and waits up to {@code waitMs} for it to end. The answer says what happened:
   * <ul>
   * <li>{@code terminated}: the statement stopped and what it wrote was rolled back;</li>
   * <li>{@code completed}: it ended on its own before it noticed the request - a write it committed stands;</li>
   * <li>{@code terminating}: it was asked to stop and has not reached a check yet; poll {@code list queries};</li>
   * <li>{@code not found}: no such statement is running, or it is not one {@code user} may see - not told apart, so
   * the existence of another user's statement is not given away.</li>
   * </ul>
   * A statement that ran in a transaction session also answers the session's {@code sessionId} and whether it is still
   * open ({@code sessionOpen}): a terminated command ends its session, a terminated read leaves it to its client (issue
   * #9798), and a caller waiting for the session to go must then end it with {@code terminate transaction} (issue #9953).
   * With {@code terminating}, {@code sessionOpen} is only the state when the answer was built: a command still stopping
   * ends its session as it stops.
   */
  public JSONObject terminateQuery(final ServerSecurityUser user, final String id, final long waitMs) {
    RunningQuery query = user != null ? server.getRunningQueries().get(id) : null;
    if (query == null && user != null)
      // A statement another node forwarded here is found by the id it has there too: that node's terminate reaches the
      // work through it (issue #9689)
      query = server.getRunningQueries().getForwardedFrom(id);
    if (query == null || !isVisible(user, query))
      return new JSONObject().put("id", id).put("status", "not found");

    query.terminate(user.getName());
    return terminationStatus(query, System.currentTimeMillis() + boundedWait(waitMs));
  }

  /** Terminates every running statement carrying {@code tag} that {@code user} may see, then waits for them together. */
  public JSONArray terminateQueriesByTag(final ServerSecurityUser user, final String tag, final long waitMs) {
    if (user == null || tag == null)
      return new JSONArray();
    final List<RunningQuery> matching = new ArrayList<>();
    for (final RunningQuery query : server.getRunningQueries().getRunning())
      if (tag.equals(query.getTag()) && isVisible(user, query)) {
        query.terminate(user.getName());
        matching.add(query);
      }

    final long deadline = System.currentTimeMillis() + boundedWait(waitMs);
    final JSONArray result = new JSONArray();
    for (final RunningQuery query : matching)
      result.put(terminationStatus(query, deadline));
    return result;
  }

  /** The open HTTP transaction sessions {@code user} may see, with the statements running in each. */
  public JSONArray listTransactions(final ServerSecurityUser user) {
    final JSONArray result = new JSONArray();
    final HttpServer httpServer = server.getHttpServer();
    if (httpServer == null)
      return result;

    // The running statements grouped by session once, rather than scanned again for every session
    final Map<String, JSONArray> queriesBySession = new HashMap<>();
    for (final RunningQuery query : server.getRunningQueries().getRunning())
      if (query.getSessionId() != null)
        queriesBySession.computeIfAbsent(query.getSessionId(), k -> new JSONArray()).put(query.getId());

    for (final HttpSession session : httpServer.getSessionManager().getSessions()) {
      final String owner = session.user != null ? session.user.getName() : null;
      if (!isVisible(user, owner))
        continue;
      final JSONArray queries = queriesBySession.getOrDefault(session.id, new JSONArray());
      final JSONObject json = new JSONObject()//
          .put("id", session.id)//
          .put("user", owner)//
          .put("database", session.transaction != null && session.transaction.getDatabase() != null ?
              session.transaction.getDatabase().getName() : null)//
          .put("idleMs", session.elapsedFromLastUpdate())//
          .put("busy", session.isBusy())//
          .put("runningQueries", queries)//
          .put("server", server.getServerName());
      if (session.getTag() != null)
        json.put("tag", session.getTag());
      result.put(json);
    }
    return result;
  }

  /**
   * Ends an HTTP transaction session: terminates the statements running in it, rolls its transaction back and removes
   * it, so a later request naming it is told it does not exist. Answers {@code terminated}, {@code terminating} when a
   * statement running in it has not stopped within {@code waitMs} (the session is rolled back and removed as soon as it
   * does) or the session is still held past that by work in it, which then rolls it back as it ends, or {@code not found}.
   * The whole call is bounded by {@code waitMs}, capped at {@link #MAX_TERMINATE_WAIT_MS} (issue #9774).
   */
  public JSONObject terminateTransaction(final ServerSecurityUser user, final String sessionId, final long waitMs) {
    final HttpServer httpServer = server.getHttpServer();
    final HttpSession session = httpServer != null ? findSession(httpServer.getSessionManager(), sessionId) : null;
    if (session == null || !isVisible(user, session.user != null ? session.user.getName() : null))
      return new JSONObject().put("id", sessionId).put("status", "not found");

    // A statement running in the session ends the session on its way out once it is terminated (DatabaseAbstractHandler),
    // so the session is left to it rather than rolled back under its feet: cancel() would wait for it anyway
    // Every statement of the session is asked to stop before any of them is waited for, as by tag
    final List<RunningQuery> inSession = new ArrayList<>();
    for (final RunningQuery query : server.getRunningQueries().getRunning())
      if (sessionId.equals(query.getSessionId())) {
        query.terminate(user.getName());
        inSession.add(query);
      }
    final long deadline = System.currentTimeMillis() + boundedWait(waitMs);
    for (final RunningQuery query : inSession)
      if (!awaitEnd(query, deadline))
        return new JSONObject().put("id", sessionId).put("status", "terminating");

    // Idle, or what ran in it is over: end it here. Removed first, so no new request can resolve it meanwhile. The wait for
    // the session lock shares the deadline (issue #9774): work the registry does not list can still hold it, and this runs on
    // a request thread the cap exists to protect. Past the deadline the rollback is left to that work, which performs it as
    // it lets go of the session, and the answer says the session is still terminating
    if (httpServer.getSessionManager().removeSession(sessionId) != null
        && !session.cancel(Math.max(0, deadline - System.currentTimeMillis())))
      return new JSONObject().put("id", sessionId).put("status", "terminating");
    return new JSONObject().put("id", sessionId).put("status", "terminated");
  }

  private static HttpSession findSession(final HttpSessionManager sessionManager, final String sessionId) {
    if (sessionId == null)
      return null;
    for (final HttpSession session : sessionManager.getSessions())
      if (session.id.equals(sessionId))
        return session;
    return null;
  }

  private JSONObject terminationStatus(final RunningQuery query, final long deadline) {
    final String status;
    if (!awaitEnd(query, deadline))
      status = "terminating";
    else
      status = query.getOutcome() == RunningQuery.Outcome.TERMINATED ? "terminated" : "completed";
    final JSONObject result = new JSONObject().put("id", query.getId()).put("status", status);
    final String sessionId = query.getSessionId();
    if (sessionId != null) {
      // Whether the session outlived its statement, so a caller waiting for it to go knows to end it (issue #9953)
      final HttpServer httpServer = server.getHttpServer();
      result.put("sessionId", sessionId)
          .put("sessionOpen", httpServer != null && findSession(httpServer.getSessionManager(), sessionId) != null);
    }
    return result;
  }

  private static boolean awaitEnd(final RunningQuery query, final long deadline) {
    final long remaining = deadline - System.currentTimeMillis();
    if (remaining <= 0)
      // The shared deadline is spent: what has ended has ended, the rest is still terminating
      return query.isEnded();
    try {
      return query.awaitEnd(remaining);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return query.isEnded();
    }
  }

  private static long boundedWait(final long waitMs) {
    return waitMs < 0 ? DEFAULT_TERMINATE_WAIT_MS : Math.min(waitMs, MAX_TERMINATE_WAIT_MS);
  }

  /**
   * Whether {@code user} may see and stop the work of {@code owner}: the server administrator any, others their own.
   * <p>
   * A {@code null} user sees nothing, unlike in {@link #filterAuthorizedDatabases}: every HTTP request reaches the server
   * commands authenticated, so a {@code null} here can only be a caller that forgot to pass one, and stopping somebody's
   * work is the one place where failing closed is the safe answer to that.
   */
  private boolean isVisible(final ServerSecurityUser user, final RunningQuery query) {
    return user != null && server.getRunningQueries().isVisible(user.getName(), query);
  }

  private boolean isVisible(final ServerSecurityUser user, final String owner) {
    return user != null && server.getRunningQueries().isVisible(user.getName(), owner);
  }

  // ---------------------------------------------------------------------------------------------
  // Database lifecycle
  // ---------------------------------------------------------------------------------------------

  /**
   * Creates {@code databaseName} on the whole cluster.
   * <p>
   * With high availability active the database is created by the replicated log alone
   * ({@link HAServerPlugin#createDatabaseInCluster}): the install-database entry first, and the database on every node,
   * this one included, when the entry is applied. Creating it here first and replicating it second left the database on
   * this node only whenever the entry never committed (issue #11848): the cluster reported itself converged while this node
   * served reads of a database the others did not have.
   * <p>
   * Lives here rather than in a transport because a create that skips the replication is a cluster
   * that disagrees about which databases exist, with no error reported to the caller. gRPC's
   * {@code CreateDatabase} called {@code server.createDatabase} alone until issue #7389, so the same
   * operation replicated over HTTP and did not over gRPC.
   *
   * @return the created database, so a caller that has more to do with it - the {@code graph} variant
   * of the gRPC RPC, which initialises the default {@code V} and {@code E} types - does not have to
   * look it up again
   */
  public ServerDatabase createDatabase(final String databaseName) {
    requireDatabaseName(databaseName);
    // Refused before anything is submitted to the cluster: a database no HTTP request can address is created nowhere (issue #14612)
    server.checkNewDatabaseNameIsValid(databaseName);

    final HAServerPlugin ha = server.getHA();
    if (ha != null && ha.createDatabaseInCluster(databaseName)) {
      final ServerDatabase created = server.getRegisteredDatabase(databaseName);
      if (created == null)
        throw new DatabaseOperationException("Database '" + databaseName + "' was created through the replicated log, "
            + "but this server has not registered it: its apply failed here or a drop of it followed");
      return created;
    }

    final ServerDatabase database = server.createDatabase(databaseName, ComponentFile.MODE.READ_WRITE);

    // The window of a starting server whose HA plugin already wraps the databases but is not registered as the server's HA
    // implementation yet: the database is replicated the way an embedder's registered database is
    if (database.getWrappedDatabaseInstance() instanceof HAReplicatedDatabase haDb)
      haDb.createInReplicas();

    return database;
  }

  /**
   * Drops {@code databaseName} on the whole cluster.
   * <p>
   * On a replicated database the drop is Raft-first: the entry is submitted and the state machine
   * apply performs the actual delete on every peer, this one included, once it commits. Deleting the
   * files here instead - which is what {@code getEmbedded().drop()} does, unwrapping past the Raft
   * wrapper - takes the database out from under the cluster and leaves it on every follower
   * (issue #7389).
   *
   * <p>
   * Takes the per-database maintenance slot as {@link Operation#DROP} before touching the directory (issue #7641):
   * without it a {@code drop database} was admitted while a {@code trigger backup}, a {@code restore database} or
   * an {@code import database} of the same database was running, and the drop deleted the directory out from under
   * whichever of those was reading or writing it. {@link Operation#DROP} conflicts with everything, the same as
   * {@link Operation#RESTORE}, because a drop destroys the directory unconditionally and with no replacement.
   * <p>
   * The existence check runs AFTER the slot is taken, not before (review of PR #7649): {@code beginExclusive}
   * refuses an ACTIVE conflict but does not wait, so a check made first can still go stale before the slot is
   * granted - a second {@code drop database} of the same name could pass the pre-check while the first drop is
   * running, then acquire the slot right after that first call has already deleted and deregistered the database,
   * and reach {@link ArcadeDBServer#getDatabase} for a name that no longer exists instead of the documented
   * {@link IllegalArgumentException}. Checking under the slot is the same ordering {@link #restoreDatabase} and
   * {@link #restoreBackup} already use for their own existence checks, for the same reason.
   *
   * @throws IllegalArgumentException     when no database by that name is registered on this server
   * @throws OperationInProgressException when a backup, restore, import or export of the same database is running
   */
  public void dropDatabase(final String databaseName) {
    requireDatabaseName(databaseName);

    beginExclusive(databaseName, Operation.DROP);
    try {
      // Open or not (issue #11068): one closed for idleness, or not opened at startup, is opened to be dropped. Held or not (issue
      // #11310): one a 'close database' closed exists, and is opened to be dropped the same way; a restore and a drop in progress
      // hold the maintenance slot taken above, which refused this drop with the reason. Never "does not exist" for one on disk
      if (!server.isDatabaseOfServer(databaseName))
        throw new IllegalArgumentException("Database '" + databaseName + "' does not exist");

      dropOpenedOrUnreadable(databaseName);
    } finally {
      server.getBackupCoordinator().end(databaseName, Operation.DROP);
    }
  }

  /**
   * Drops {@code databaseName}: opened first when it is not open, except a database whose own files cannot be parsed (an empty
   * configuration.json, say), which cannot be opened and has its directory deleted instead - without HA, where there is no
   * replicated log to tell. The same for what an earlier drop that could not delete every file left: see
   * {@link #isLeftOverOfAFailedDrop}.
   * <p>
   * With HA nothing changes: the drop of a replicated database is an entry of the replicated log, submitted through the opened
   * database, and deleting this node's directory behind the cluster's back would leave the database on the other nodes. An
   * unreadable copy on an HA node still fails here with the error of the open.
   */
  private void dropOpenedOrUnreadable(final String databaseName) {
    final ServerDatabase database;
    try {
      database = server.getDatabaseForOperator(databaseName);
    } catch (final RuntimeException e) {
      final JSONException unreadable = ArcadeDBServer.unreadableFilesCause(e);
      if (unreadable != null && server.getHA() == null && !server.isHARequested()) {
        LogManager.instance().log(this, Level.WARNING, "Dropping database '%s', which cannot be opened: its files cannot be read (%s)",
            null, databaseName, unreadable.getMessage());
        server.dropUnreadableDatabase(databaseName);
        return;
      }
      if (e instanceof DatabaseNotFoundException && isLeftOverOfAFailedDrop(databaseName)) {
        LogManager.instance().log(this, Level.WARNING,
            "Dropping what is left of database '%s': its directory holds no database anymore, as a drop that could not delete "
                + "every file leaves it", null, databaseName);
        server.dropUnreadableDatabase(databaseName);
        return;
      }
      throw e;
    }
    dropDatabaseClusterWide(database, databaseName);
  }

  /**
   * Whether {@code databaseName} is what a drop that could not delete every file left: a name the server still registers, whose
   * directory holds no database anymore. The schema went with the files the drop did delete, so there is nothing to open, and
   * the open refuses the directory instead of creating an empty database in it, which is how the retry of such a drop went
   * through before (issue #14365). The retry deletes what is left instead.
   * <p>
   * Only a registered name: a directory of the database directory that never was a database is not the server's to delete. And
   * only without HA, as for a database that cannot be read.
   */
  private boolean isLeftOverOfAFailedDrop(final String databaseName) {
    return server.getHA() == null && !server.isHARequested() && server.existsDatabase(databaseName) && !ArcadeDBServer.holdsDatabase(
        new File(databaseDirectory(databaseName)));
  }

  /**
   * The HA-aware half of {@link #dropDatabase}, without the name and existence checks, for the
   * callers that have already resolved the database - {@link #dropDatabase} itself and the drop a
   * restore performs on the database it is about to replace.
   */
  private void dropDatabaseClusterWide(final ServerDatabase database, final String databaseName) {
    if (database.getWrappedDatabaseInstance() instanceof HAReplicatedDatabase haDb)
      haDb.dropInReplicas();
    else
      // Non-HA: there is no cluster to tell, so delete the files here. The name is held until they are gone, so a request
      // cannot open the directory while it is being deleted (issue #10388). A replicated database does the equivalent on every
      // peer: the apply closes, deregisters and renames the directory aside under the registry lock.
      server.dropLocalDatabase(database.getEmbedded(), databaseName);
  }

  /**
   * Opens {@code databaseName}, or does nothing when it is open.
   * <p>
   * A database that is not open is opened under the maintenance slot of its name (issue #15060). {@link #closeDatabase} closes
   * the instance outside the registry lock, and must: the close waits for every operation running through the instance, with no
   * bound, and the Raft apply thread takes that lock. So an open that ran while the close was unwinding found the registered
   * instance closed, opened the directory a second time and was refused by the engine with "Found active instance of database
   * ... already in use", an HTTP 500. Under the slot the open waits for a close, a drop or a restore in progress to end, up to
   * {@link #OPEN_WAIT_MS}, and only then is refused with the {@link OperationInProgressException} those answer (409 over HTTP).
   * <p>
   * Only those three hold it up. {@link Operation#OPEN} runs beside a backup, an import, an export and another open of the same
   * database, which work through the instance and may be about to open it themselves, and the slot is the one of this database,
   * so the open of another is never delayed.
   * <p>
   * A database that is open returns before the slot is asked for. One that a close is about to close is still open at that
   * point: the open is answered first and the close closes it next, an order the caller of the two cannot tell from the other.
   *
   * @throws OperationInProgressException when a close, a drop or a restore of the same database is still running after the wait
   */
  public void openDatabase(final String databaseName) {
    requireDatabaseName(databaseName);

    if (isRegisteredAndOpen(databaseName))
      return;

    final BackupCoordinator coordinator = server.getBackupCoordinator();
    final Operation running = coordinator.begin(databaseName, Operation.OPEN, OPEN_WAIT_MS);
    if (running != null) {
      // Opened meanwhile by the operation that holds the slot: a restore opens the target it is about to replace
      if (isRegisteredAndOpen(databaseName))
        return;
      throw new OperationInProgressException(refusal(Operation.OPEN, databaseName, running));
    }
    try {
      server.getDatabaseForOperator(databaseName);
    } finally {
      coordinator.end(databaseName, Operation.OPEN);
    }
  }

  private boolean isRegisteredAndOpen(final String databaseName) {
    final ServerDatabase registered = server.getRegisteredDatabase(databaseName);
    return registered != null && registered.isOpen();
  }

  /**
   * Closes the open instance of {@code databaseName} and deregisters it from this server. The files stay where they
   * are; {@code open database} reopens them. An HTTP request does not (issue #10234): a database is closed on purpose, for a
   * restore of its files or a cold backup, and stays closed until it is opened again.
   * <p>
   * Takes the per-database maintenance slot as {@link Operation#CLOSE} first (issue #7469). Closing the instance is
   * not a delete, but a backup, an export and an import all read or write THROUGH that instance, and closing it out
   * from under one is the same silent failure a {@code drop database} used to be before #7641: the archive is half
   * written and the operation that was writing it loses its database. {@link Operation#CLOSE} therefore conflicts
   * with everything, the same as {@link Operation#DROP}.
   * <p>
   * As in {@link #dropDatabase}, the resolution runs AFTER the slot is taken rather than before, so a second close
   * cannot pass a stale check while the first one is still deregistering.
   *
   * @throws OperationInProgressException when a backup, restore, import, export, drop or close of the same database
   *                                      is running
   */
  public void closeDatabase(final String databaseName) {
    requireDatabaseName(databaseName);

    beginExclusive(databaseName, Operation.CLOSE);
    try {
      final ServerDatabase database = server.getDatabaseForOperator(databaseName);
      // CLOSED ON PURPOSE: AN HTTP REQUEST DOES NOT REOPEN IT, 'open database' DOES (#10234). MARKED BEFORE THE CLOSE, SO NO
      // REQUEST REOPENS IT WHILE IT CLOSES, AND DEREGISTERED TOGETHER WITH ITS MARK, SO NONE DOES BETWEEN THE TWO
      server.markClosedByCommand(database.getName());
      boolean closed = false;
      try {
        database.getEmbedded().close();
        closed = true;
      } finally {
        // WHATEVER THE CLOSE THREW, AN ERROR INCLUDED: THE DATABASE IS STILL REGISTERED, AND NOT CLOSED ON PURPOSE
        if (!closed)
          server.unmarkClosedByCommand(database.getName());
      }

      // THE INSTANCE CLOSED HERE, NOT WHATEVER IS REGISTERED NOW: AN OPERATOR STEP THAT MET THE FILES RELEASED HAS OPENED THEM AGAIN
      // ALREADY, AND DEREGISTERING ITS INSTANCE LEFT IT OPEN, HOLDING THE FILES, AND SERVED BY NOBODY (#15060)
      server.removeClosedDatabase(database.getName(), database);
    } finally {
      server.getBackupCoordinator().end(databaseName, Operation.CLOSE);
    }
  }

  public void alignDatabase(final String databaseName) {
    requireDatabaseName(databaseName);

    final Database database = server.getDatabaseForOperator(databaseName);


    try (final var rs = database.command("sql", "align database")) {
      // align database is fire-and-forget here; close releases the ResultSet's plan state.
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Settings
  // ---------------------------------------------------------------------------------------------

  public void setDatabaseSetting(final String databaseName, final String key, final String value) throws IOException {
    requireDatabaseName(databaseName);

    final DatabaseInternal database = server.getDatabaseForOperator(databaseName);
    // Under Raft HA the save replicates the configuration and can be refused or fail to commit: the setting must not
    // then stay in force on this node alone (issue #9763), so the value it replaced is put back. Only that setting, so
    // a change to another one that lands meanwhile is kept. The value replaced is captured and the new one stored in one
    // step for the apply of a replicated change, so a change to the same setting another node committed cannot land in
    // between and be undone with a value it replaced (issue #9919).
    final String storedKey = storedKey(key);
    final LocalDatabase local = database.getEmbedded() instanceof LocalDatabase l ? l : null;
    // A setting saved into a database that refuses writes is lost like any other write: a restore replacing it discards the
    // configuration.json the swap deletes (issue #10689), and one saved before the HA plugin wrapped it is never replicated (#8270)
    if (local != null)
      local.checkWritesAccepted();
    final LocalDatabase.SettingChange change;
    final GlobalConfiguration setting = GlobalConfiguration.findByKey(storedKey);
    // The rule ALTER DATABASE applies: a server or JVM setting belongs to the whole process, and a password stored this way
    // ended up in the database's configuration.json (issue #15541). A key nothing declares is still stored as given
    if (setting != null)
      setting.checkSettablePerDatabase(storedKey);
    // A directory the engine creates files in is held to the rule ALTER DATABASE applies, before anything is stored
    if (setting != null && setting.isStorageDirectory())
      setting.checkDatabaseStorageDirectory(
          SystemVariableResolver.INSTANCE.resolveSystemVariables(FileUtils.getStringContent(value.trim()), ""),
          database.getDatabasePath());
    if (local != null && (setting == GlobalConfiguration.DATE_IMPLEMENTATION
        || setting == GlobalConfiguration.DATE_TIME_IMPLEMENTATION))
      change = changeDateImplementation(database, local, setting, value);
    else if (local != null)
      change = local.changeSetting(storedKey, () -> applySetting(database.getConfiguration(), key, value));
    else {
      applySetting(database.getConfiguration(), key, value);
      change = null;
    }
    try {
      // This setting only, with the value this change set, never another statement's change still on its way to the
      // replication (issue #9959) nor the value another statement stored on this very setting meanwhile (issue #10108)
      if (change != null)
        database.saveConfiguration(change);
      else
        database.saveConfiguration(storedKey);
    } catch (final TransactionCommittedRemotelyException e) {
      // Committed cluster-wide: every node, this one included, installs the change, so there is nothing to undo
      throw e;
    } catch (final TransactionOutcomeUnknownException e) {
      // Handed to the replication, which may still commit it or never (issue #9904): settle on what this node's
      // configuration.json holds rather than racing this node's own apply of the change with the previous value
      if (local != null)
        local.restoreSettingFromSavedConfiguration(storedKey);
      throw e;
    } catch (final IOException | RuntimeException e) {
      // A definite failure: the change did not and will not commit, so the previous value is the right one, unless
      // another writer changed the setting since (issue #9919)
      if (local != null)
        local.undoSettingChange(change);
      throw e;
    }
  }

  /**
   * Stores a new {@code arcadedb.dateImplementation} or {@code arcadedb.dateTimeImplementation} after the check
   * {@code ALTER DATABASE} runs on the same setting (issue #9976), so this path cannot bypass it (issue #9949): a REGEXP
   * on a DATE or DATETIME property that would match no value of the new class refuses the change before anything is
   * stored. Checked and stored under the write lock, taken before the apply lock {@code changeSetting} takes, never after.
   */
  private static LocalDatabase.SettingChange changeDateImplementation(final DatabaseInternal database,
      final LocalDatabase local, final GlobalConfiguration setting, final String value) {
    // A Class-typed setting coerces to a Class or throws, so the value is refused here before any lock is taken
    final Class<?> implementation = (Class<?>) coerceSetting(setting, value);
    final String described = "'" + setting.getKey() + "' to '" + GlobalConfiguration.externalizeValue(implementation) + "'";
    return database.executeInWriteLock(() -> {
      DocumentValidator.requireDateImplementationChangeSatisfiable(database, setting, implementation, described);
      // the class already coerced is what applySetting() would store: no second parse that could disagree with the check
      return local.changeSetting(setting.getKey(), () -> database.getConfiguration().setValue(setting, implementation));
    });
  }

  /**
   * Stores one server setting the operator sets while the server runs. A declared setting is parsed first and then
   * offered to the plugins, any of which can refuse a value its running state cannot honour, before anything is
   * stored (issue #9749: a Gremlin Server channelizer that cannot conceal engine error text refuses a switch to
   * production mode).
   */
  public void setServerSetting(final String key, final String value) {
    final String name = FileUtils.getStringContent(key.trim());
    final GlobalConfiguration setting = GlobalConfiguration.findByKey(name);
    if (setting == null) {
      applySetting(server.getConfiguration(), key, value);
      server.markOperatorSetting(name);
      return;
    }

    server.storeOperatorSetting(setting, coerceSetting(setting, value));
  }

  /**
   * Stores one {@code <key> <value>} pair of a "set ... setting" command into {@code configuration}.
   * <p>
   * Issue #6875: both callers used to hand the raw tokens to {@link ContextConfiguration#setValue(String, Object)},
   * which is a plain map put. Three things went wrong there and are fixed here:
   * <ul>
   * <li>the value kept the separating space that {@code substring(firstSpace)} left on it, so every value was
   * stored with a leading blank;</li>
   * <li>the tokens kept the backticks and quotes the documented command syntax uses
   * ({@code SET SERVER SETTING `arcadedb.foo` 10}), so a quoted key was stored under a name nothing reads - a
   * silent no-op answered with a 200;</li>
   * <li>nothing checked the value against the setting's declared type, so an unparseable one was accepted here and
   * threw later, inside whichever component read the setting next.</li>
   * </ul>
   * A key that names no declared setting is still stored verbatim, as it always has been: it carries no type to
   * validate against, and rejecting it would change behaviour this endpoint has long allowed. The {@code
   * set_server_setting} MCP tool is stricter on that point only - for a DECLARED setting the two now accept and
   * refuse exactly the same values, both through {@link GlobalConfiguration#coerceFromAdminCommand(Object)}.
   * <p>
   * Issue #7124: that conversion is the STRICT one. A typo in a {@code Boolean} value used to reach
   * {@code Boolean.parseBoolean} and read as {@code false}, so {@code ... requireAuthentication ture} was answered
   * with a 200 and quietly published the metrics endpoint unauthenticated. Every other type already refused what it
   * could not read; a boolean now does too, with the same 400.
   * <p>
   * The HTTP command is still tokenized on the first space(s) BEFORE the quotes are stripped, so quoting does not
   * make a space part of a token: a database name or a setting key containing one would split wrong. That is
   * unchanged here and harmless for what the grammar can address - every {@link GlobalConfiguration} key is a dotted
   * identifier - and only the trailing {@code <value>}, which is whatever remains after the last split, can hold a
   * quoted space. gRPC callers pass key and value as separate fields and are not subject to that tokenization at
   * all, but they go through the same stripping and coercion so a declared setting accepts and refuses the same
   * values on both transports.
   */
  /** The key {@link #applySetting} stores {@code rawKey} under: the declared one for a known setting. */
  private static String storedKey(final String rawKey) {
    final String key = FileUtils.getStringContent(rawKey.trim());
    final GlobalConfiguration setting = GlobalConfiguration.findByKey(key);
    return setting != null ? setting.getKey() : key;
  }

  public static void applySetting(final ContextConfiguration configuration, final String rawKey, final String rawValue) {
    final String key = FileUtils.getStringContent(rawKey.trim());
    final String value = FileUtils.getStringContent(rawValue.trim());

    final GlobalConfiguration setting = GlobalConfiguration.findByKey(key);
    if (setting == null) {
      configuration.setValue(key, value);
      return;
    }

    // setValue also runs the side effect of a declared SCOPE.SERVER setting, so one whose effect is not a value
    // somebody later reads - arcadedb.server.logFormat swapping the console formatter - takes effect here too
    // rather than being stored and ignored (issue #7121).
    configuration.setValue(setting.getKey(), coerceSetting(setting, rawValue));
  }

  /**
   * The value of a "set ... setting" command parsed to {@code setting}'s type: the quotes stripped, an empty value
   * refused for any type but {@code String}, the rest through {@link GlobalConfiguration#coerceFromAdminCommand(Object)}.
   */
  private static Object coerceSetting(final GlobalConfiguration setting, final String rawValue) {
    final String value = FileUtils.getStringContent(rawValue.trim());
    if (value.isEmpty() && setting.getType() != String.class)
      throw new IllegalArgumentException(
          "'value' must not be empty for setting '" + setting.getKey() + "' of type " + setting.getType().getSimpleName());
    return setting.coerceFromAdminCommand(value);
  }

  // ---------------------------------------------------------------------------------------------
  // Security
  // ---------------------------------------------------------------------------------------------

  /**
   * The users known to this server, without their password hashes - the projection
   * {@code GET /api/v1/server/users} returns.
   */
  public JSONArray listUsers() {
    final ServerSecurity security = server.getSecurity();
    final JSONArray usersArray = new JSONArray();

    for (final JSONObject userJson : security.usersToJSON()) {
      final JSONObject userInfo = new JSONObject();
      userInfo.put("name", userJson.getString("name"));
      // Never expose password hashes
      if (userJson.has("databases"))
        userInfo.put("databases", userJson.getJSONObject("databases"));
      else
        userInfo.put("databases", new JSONObject());
      usersArray.put(userInfo);
    }

    return usersArray;
  }

  /**
   * Creates a user from the same JSON document the HTTP {@code create user} command takes:
   * {@code name}, {@code password} and an optional {@code databases} map. The document is copied
   * before the password is replaced by its hash, so a caller's object is not mutated.
   */
  public void createUser(final JSONObject user) {
    if (!user.has("name"))
      throw new IllegalArgumentException("User name is null");

    final JSONObject json = new JSONObject(user.toString());

    final String name = json.getString("name");
    // A body without a password is refused by the validation below, like any other password a user cannot be created with
    final String userPassword = json.getString("password", null);

    // The same validation both routes that create a user apply, so they cannot drift apart (issue #14075).
    validateNewUser(name, userPassword);

    json.put("password", server.getSecurity().encodePassword(userPassword));


    // The HA-vs-local decision, and the read-compute-submit serialisation it needs, live in ServerSecurity
    // so the REST /api/v1/server/users handlers replicate through exactly the same path (issue #6808).
    server.getSecurity().createUserClusterWide(json);
  }

  /**
   * The name and the password a new user must have, checked the same way by the two routes that create a user: the REST route
   * ({@code POST /api/v1/server/users}) and the {@code create user} server command ({@code POST /api/v1/server}).
   * <p>
   * They are one operation with two spellings, so they must answer the same thing for the same request: a name shorter than the
   * policy allows, a name in the reserved {@code apitoken:} namespace, a name the whitespace rules refuse - all of them were
   * accepted by one route and refused by the other, and the one that accepted them created a user the server itself refuses to
   * create (issue #14075).
   * <p>
   * Every refusal is an {@link IllegalArgumentException}, so every protocol answers it as the caller's mistake and not as a
   * server fault.
   *
   * @throws IllegalArgumentException when the name or the password is not one a user can be created with
   */
  public void validateNewUser(final String name, final String password) {
    if (name == null || name.isBlank())
      throw new IllegalArgumentException("User name is required");

    // The whitespace rules, the control characters and the reserved 'apitoken:' prefix: one place, so every route that
    // stores a user name refuses the same ones.
    final String nameProblem = UserNameCheck.storedNameProblem(name);
    if (nameProblem != null)
      throw new IllegalArgumentException("The user name " + nameProblem);

    // Not left to the policy below, which is pluggable: a user is never created without a password, whatever the
    // validator in force accepts.
    if (password == null || password.isEmpty())
      throw new IllegalArgumentException("User password is required");

    try {
      // The server's own credentials policy - the length of the name and of the password among it - is a pluggable validator,
      // so it is asked here and not re-implemented.
      server.getSecurity().getCredentialsValidator().validateCredentials(name, password);
    } catch (final ServerSecurityException e) {
      // A credential the shared policy refuses is a malformed request, not a permission the caller lacks: the caller can fix
      // it and send it again. 400, like every other malformed body, and the same answer on both routes.
      throw new IllegalArgumentException(e.getMessage(), e);
    }
  }

  public void dropUser(final String userName) {
    if (userName.isEmpty())
      throw new IllegalArgumentException("User name was missing");


    if (!server.getSecurity().dropUserClusterWide(userName))
      throw new IllegalArgumentException("User '" + userName + "' not found on server");
  }

  /**
   * Applies a partial update to an existing user, the operation {@code PUT /server/users} performs.
   * <p>
   * {@code newPassword} and {@code newDatabases} are independent and each may be null, meaning "leave
   * this part of the user alone". That is the distinction the HTTP body draws by omitting a key, and
   * it matters: an update that always rewrote both would let a password change silently drop the
   * user's grants. A non-null-but-empty {@code newDatabases} does clear them - that is a caller
   * saying so, not a caller staying silent.
   * <p>
   * The update is composed onto a <b>copy</b> of the stored user, so a failure part way through
   * leaves the live object untouched, and is applied through
   * {@link ServerSecurity#updateUserClusterWide} so an HA cluster converges on it (issue #6808).
   *
   * @throws NotFoundException        when no user by that name exists
   * @throws IllegalArgumentException when the new password violates the length policy
   */
  public void updateUser(final String userName, final String newPassword, final JSONObject newDatabases) {
    if (userName == null || userName.isBlank())
      throw new IllegalArgumentException("User name was missing");

    final ServerSecurity security = server.getSecurity();

    final ServerSecurityUser existingUser = security.getUser(userName);
    if (existingUser == null)
      throw new NotFoundException("User '" + userName + "' not found");

    final JSONObject updatedConfig = existingUser.toJSON().copy();

    if (newPassword != null) {
      validatePasswordLength(newPassword);
      updatedConfig.put("password", security.encodePassword(newPassword));
    }

    if (newDatabases != null) {
      // Before anything is stored or replicated, and only on what the caller sent: a group list holding anything but names
      // failed every request of the user that reached a database (issue #14594). The stored half is not checked here, so a
      // password change of a user whose stored grants predate the check still goes through
      final String problem = SecurityDefinitionCheck.userDatabasesProblem(newDatabases);
      if (problem != null)
        throw new IllegalArgumentException(problem);
      updatedConfig.put("databases", newDatabases);
    }

    security.updateUserClusterWide(updatedConfig);
  }

  /**
   * The password policy {@code PUT /server/users} has always applied to an update. It is deliberately
   * NOT {@code CredentialsValidator}, which {@link #createUser} uses: the validator also checks the
   * password against the user name, and this method is reached with the name of a user that already
   * exists, so routing an update through it would start refusing passwords that creation accepted.
   * Changing that is a policy decision, not a refactor, so the bound stays where it was.
   */
  private static void validatePasswordLength(final String password) {
    if (password.length() < 8)
      throw new IllegalArgumentException("User password must be at least 8 characters");
    if (password.length() > 256)
      throw new IllegalArgumentException("User password cannot be longer than 256 characters");
  }

  // ---------------------------------------------------------------------------------------------
  // Security: groups
  // ---------------------------------------------------------------------------------------------

  /**
   * The whole group document, as {@code GET /server/groups} returns it. It carries no secret: a group
   * is a set of permissions, and the users holding it are named in the user documents, not here.
   */
  public JSONObject listGroups() {
    // A copy: groupsToJSON() shares the repository's live document, which the defaults below must not touch
    final JSONObject document = new JSONObject(server.getSecurity().groupsToJSON().toString());

    // A group written by hand (or seeded by an older release) may omit resultSetLimit/readTimeout, which the server reads as
    // -1. The listing is a contract (GroupDefinition requires all four members), so report the effective value, as saveGroup does
    final JSONObject databases = document.getJSONObject("databases");
    for (final String database : databases.keySet()) {
      final JSONObject groups = databases.getJSONObject(database).getJSONObject("groups");
      for (final String name : groups.keySet()) {
        final JSONObject group = groups.getJSONObject(name);
        group.put("resultSetLimit", group.getLong("resultSetLimit", -1L));
        group.put("readTimeout", group.getLong("readTimeout", -1L));
        if (!group.has("access"))
          group.put("access", new JSONArray());
        if (!group.has("types"))
          group.put("types", new JSONObject());
      }
    }
    return document;
  }

  /**
   * Creates or replaces one group and refreshes the permissions of every open database it applies to.
   * <p>
   * The refresh is the half that is easy to leave out and impossible to notice from the response: the
   * group document on disk is the durable state, but each open {@code DatabaseInternal} caches the
   * permissions derived from it, so without {@link ServerSecurity#updateSchema} a saved group takes
   * effect only for databases opened afterwards. It lives here rather than in the HTTP handler for
   * exactly that reason - a second transport calling only {@code saveGroup} would have written the
   * file and changed nothing.
   *
   * @param groupConfig the group definition, replacing any existing one of the same name. Missing
   *                    keys are defaulted the way the HTTP body defaults them.
   */
  public void saveGroup(final String database, final String name, final JSONObject groupConfig) {
    if (database == null || database.isBlank())
      throw new IllegalArgumentException("Database name is required");
    if (name == null || name.isBlank())
      throw new IllegalArgumentException("Group name is required");

    // Before anything is saved or replicated: a group the permission evaluator cannot read is not stored. An access name the
    // engine does not know (issue #14077) or a type entry without a readable access list (issue #14594) was stored as it was
    // written, listed back as a valid group, and only failed when it was used, by every request of every member of the group
    final String problem = SecurityDefinitionCheck.groupProblem(groupConfig);
    if (problem != null)
      throw new IllegalArgumentException(problem);

    final JSONObject normalized = new JSONObject();
    normalized.put("resultSetLimit", groupConfig.getLong("resultSetLimit", -1L));
    normalized.put("readTimeout", groupConfig.getLong("readTimeout", -1L));
    normalized.put("access", groupConfig.has("access") ? groupConfig.getJSONArray("access") : new JSONArray());
    normalized.put("types", groupConfig.has("types") ? groupConfig.getJSONObject("types") : new JSONObject());

    server.getSecurity().saveGroupClusterWide(database, name, normalized);
    refreshPermissionsOf(database);
  }

  /**
   * Drops a group and refreshes the permissions of every open database it applied to.
   *
   * @throws IllegalArgumentException when asked for the {@code admin} group of the default
   *                                  {@code "*"} database, which every deployment relies on
   * @throws NotFoundException        when no such group exists on that database
   */
  public void deleteGroup(final String database, final String name) {
    if (database == null || database.isBlank())
      throw new IllegalArgumentException("Database parameter is required");
    if (name == null || name.isBlank())
      throw new IllegalArgumentException("Group name parameter is required");

    if ("admin".equals(name) && "*".equals(database))
      throw new IllegalArgumentException("Cannot delete the admin group from the default (*) database");

    if (!server.getSecurity().deleteGroupClusterWide(database, name))
      throw new NotFoundException("Group '" + name + "' not found in database '" + database + "'");

    refreshPermissionsOf(database);
  }

  /**
   * Re-derives the cached permissions of every open database the group change applies to - all of
   * them when the change was made against {@code "*"}.
   */
  private void refreshPermissionsOf(final String database) {
    final ServerSecurity security = server.getSecurity();
    for (final String databaseName : server.getDatabaseNames()) {
      if ("*".equals(database) || databaseName.equals(database))
        security.updateSchema((DatabaseInternal) server.getDatabaseForOperator(databaseName));
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Security: API tokens
  // ---------------------------------------------------------------------------------------------

  /**
   * The issued tokens, in the projection {@code GET /server/api-tokens} returns: each token's
   * metadata, its SHA-256 hash - the handle needed to revoke it - and its last four characters.
   * <p>
   * The projection is explicit, field by field, rather than a copy of the stored document with the
   * secret removed. The stored document happens to hold no plaintext today, but a listing built by
   * subtraction is one added field away from disclosing one, and this list is the thing an operator
   * reads.
   * <p>
   * {@code expired} is derived here rather than stored, and it is not decoration (review of PR #7941).
   * Since issue #7601 an expired token is refused at every read but left in the document until the next token
   * change retires it - a cluster that mints and revokes nothing keeps it indefinitely - so a listing that
   * showed only a past {@code expiresAt} would put a dead token in the same shape as a live one and leave the
   * reader to do the date arithmetic. Saying it outright is what keeps "this token still works" answerable from
   * the list an operator actually reads.
   */
  public JSONArray listApiTokens() {
    final JSONArray result = new JSONArray();
    final long now = System.currentTimeMillis();
    for (final JSONObject token : server.getSecurity().getApiTokenConfiguration().listTokens()) {
      final JSONObject entry = new JSONObject();
      final long expiresAt = token.getLong("expiresAt", 0);
      entry.put("name", token.getString("name"));
      entry.put("database", token.getString("database"));
      entry.put("expiresAt", expiresAt);
      entry.put("expired", ApiTokenConfiguration.isExpired(token, now));
      entry.put("createdAt", token.getLong("createdAt", 0));
      entry.put("permissions", token.getJSONObject("permissions"));
      entry.put("tokenHash", token.getString("tokenHash"));
      entry.put("tokenSuffix", token.getString("tokenSuffix", ""));
      result.put(entry);
    }
    return result;
  }

  /**
   * Mints an API token and returns it <b>including the plaintext token under {@code "token"}</b>. The
   * server keeps only the hash, so this is the one and only time that value exists outside the
   * caller's hands.
   * <p>
   * <b>This method performs no transport check.</b> It cannot: it does not know how the caller
   * arrived. Deciding whether the answer may be written back is the transport's job. gRPC does it,
   * through {@code GrpcTransportSecurityInterceptor}: the mint is refused unless the call arrived
   * over TLS, from a loopback peer, or through a reverse proxy listed in
   * {@code arcadedb.server.apiTokenTrustedProxies} that reports https (issue #7821). HTTP applies the
   * same rule in {@code PostApiTokenHandler} while
   * {@code arcadedb.server.apiTokenRequireSecureTransport} is on, which it is by default since 27.1.1
   * (issues #7372, #7823). An operator who sets it to false gets the route's earlier behaviour: an
   * unprotected mint is allowed and logged at WARNING.
   *
   * A blank {@code database} means {@code "*"}, every database. That is what an omitted key has always
   * meant over HTTP; it now also covers an explicitly empty one, which previously stored a token scoped
   * to the database named "" - a scope no database can match, so the token could never have been used.
   * gRPC needs the same normalization for a different reason: an unset proto3 string is "" and cannot
   * be told from an omitted one.
   *
   * @throws IllegalArgumentException when the name is missing or the permission document is malformed
   * @throws AlreadyExistsException   when a token of that name has already been issued
   */
  public JSONObject createApiToken(final String name, final String database, final long expiresAt,
      final JSONObject permissions) {
    if (name == null || name.isBlank())
      throw new IllegalArgumentException("Token name is required");

    final JSONObject effectivePermissions = permissions != null ? permissions : new JSONObject();

    final String validationError = SecurityDefinitionCheck.tokenPermissionsProblem(effectivePermissions);
    if (validationError != null)
      throw new IllegalArgumentException(validationError);

    final String effectiveDatabase = database == null || database.isBlank() ? "*" : database;

    try {
      return server.getSecurity()
          .createApiTokenClusterWide(name, effectiveDatabase, expiresAt, effectivePermissions);
    } catch (final IllegalArgumentException e) {
      // ApiTokenConfiguration.createToken raises this for exactly one reason - a duplicate name - and
      // that is a conflict (409 / ALREADY_EXISTS), not a malformed request. Re-typing it here keeps
      // both transports from having to tell the two apart by matching on the message text.
      throw new AlreadyExistsException(e.getMessage());
    }
  }

  /**
   * The refusal {@link #deleteApiToken} answers a plaintext token with. Shared with {@code DeleteApiTokenHandler},
   * which gives it before forwarding to the leader so the token never travels to a second node (issue #8109).
   */
  public static final String PLAINTEXT_TOKEN_DELETE_REFUSAL =
      "Use token hash (from list endpoint) instead of plaintext token for deletion";

  /**
   * Revokes a token by its SHA-256 hash.
   *
   * @throws IllegalArgumentException when handed a plaintext token instead of a hash. Accepting one
   *                                  would put live token material into whatever logged the call,
   *                                  which is the exposure the revocation is trying to end.
   * @throws NotFoundException        when no token has that hash
   */
  public void deleteApiToken(final String tokenHash) {
    if (tokenHash == null || tokenHash.isBlank())
      throw new IllegalArgumentException("Token hash parameter is required");

    if (ApiTokenConfiguration.isApiToken(tokenHash))
      throw new IllegalArgumentException(PLAINTEXT_TOKEN_DELETE_REFUSAL);

    if (!server.getSecurity().deleteApiTokenClusterWide(tokenHash))
      throw new NotFoundException("Token not found");
  }

  // ---------------------------------------------------------------------------------------------
  // Security: export and import
  // ---------------------------------------------------------------------------------------------

  /**
   * The users, groups and API tokens of this server as one document, for {@link #importSecurity} (issue #15716). It carries the
   * password hashes: the transport must protect it as it protects a token it mints.
   */
  public JSONObject exportSecurity() {
    return server.getSecurity().exportSecurity();
  }

  /**
   * Installs a document {@link #exportSecurity} built and refreshes the permissions of every open database.
   * <p>
   * On an HA cluster the caller makes sure this is the leader, as for the other security changes.
   *
   * @param mode {@code merge} or {@code replace}
   *
   * @throws IllegalArgumentException           when the mode is missing or unknown, or the document cannot be imported: nothing
   *                                            was changed
   * @throws ClusterCapabilityNotReadyException  when a peer has not proved it can decode the groups, the first document: nothing
   *                                             was changed
   * @throws SecurityGroupsNotMergeableException in a merge, when the groups in force on this server hold an entry the merge
   *                                             cannot read: nothing was changed, and sending the import again does not help
   *                                             (issue #16287)
   * @throws SecurityImportIncompleteException   when some of the documents were not applied
   */
  public SecurityImportResult importSecurity(final JSONObject document, final String mode, final boolean includeRoot) {
    final SecurityImportMode importMode = SecurityImportMode.parse(mode);
    final SecurityImportResult result;
    try {
      result = server.getSecurity().importSecurityClusterWide(document, importMode, includeRoot);
    } catch (final SecurityGroupsNotMergeableException e) {
      // Here for the reason logIncompleteImport() gives. The message names databases of this server, nothing of the document
      LogManager.instance().log(this, Level.WARNING, "%s", ErrorConcealment.singleLine(e.getMessage()));
      throw e;
    } catch (final SecurityImportIncompleteException e) {
      // The groups may be in force all the same, and what the caller needs to know is what is missing
      if (!e.notApplied().contains("groups"))
        refreshPermissionsAfterImport().forEach(e::addSuppressed);
      logIncompleteImport(e);
      throw e;
    }
    refreshPermissionsAfterImport();
    return result;
  }

  /** Here and not in a protocol handler: this runs on the node that did the import, once, whoever asked for it. */
  private void logIncompleteImport(final SecurityImportIncompleteException failure) {
    final StringBuilder refreshes = new StringBuilder();
    for (final Throwable refresh : failure.getSuppressed())
      refreshes.append(refreshes.isEmpty() ? ". Permissions of open databases not refreshed: " : "; ")
          .append(SecurityImportIncompleteException.describeCause(refresh));

    LogManager.instance().log(this, Level.WARNING,
        "The import of the security document is incomplete: applied %s, unconfirmed %s, not applied %s. Cause: %s%s",
        failure.applied(), failure.unconfirmed(), failure.notApplied(),
        SecurityImportIncompleteException.describeCause(failure.getCause()), refreshes);
  }

  /**
   * As {@link #refreshPermissionsOf} for every open database, except that one that fails is logged and does not stop the others:
   * the import is in force whatever happens here, and its caller needs the outcome of the import.
   *
   * @return the failures
   */
  private List<RuntimeException> refreshPermissionsAfterImport() {
    final List<RuntimeException> failures = new ArrayList<>(0);
    for (final String databaseName : server.getDatabaseNames())
      try {
        server.getSecurity().updateSchema((DatabaseInternal) server.getDatabaseForOperator(databaseName));
      } catch (final RuntimeException e) {
        LogManager.instance().log(this, Level.WARNING,
            "Security was imported, but the permissions of the open database '%s' could not be refreshed: its connected users keep "
                + "the previous ones until the database is opened again", e, databaseName);
        failures.add(e);
      }
    return failures;
  }

  /**
   * Raised when the operation names something that does not exist - a user, a group, a token. HTTP
   * answers it 404 and gRPC {@code NOT_FOUND}; both carry this message verbatim.
   * <p>
   * It is a distinct type rather than an {@link IllegalArgumentException} because the two mean
   * different things to a caller: a malformed argument is worth fixing and retrying, an absent target
   * is not.
   */
  public static class NotFoundException extends RuntimeException {
    public NotFoundException(final String message) {
      super(message);
    }
  }

  /**
   * Raised when the operation would create something whose identity is already taken. HTTP answers it
   * 409 and gRPC {@code ALREADY_EXISTS}.
   */
  public static class AlreadyExistsException extends RuntimeException {
    public AlreadyExistsException(final String message) {
      super(message);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Backup
  // ---------------------------------------------------------------------------------------------

  public JSONObject getBackupConfig() {

    final AutoBackupSchedulerPlugin plugin = getBackupPlugin();

    final JSONObject response = new JSONObject();
    // The directory every backup command reads and writes, whichever source it came from (issue #7392). A directory
    // that fails validation is reported rather than thrown: this is the command an operator uses to see what is
    // wrong before fixing it with 'set backup config'.
    try {
      response.put("backupDirectory", resolveBackupDirectory().toString());
    } catch (final IllegalArgumentException e) {
      response.put("backupDirectoryError", e.getMessage());
    }

    if (plugin != null && plugin.isEnabled()) {
      response.put("enabled", true);
      final AutoBackupConfig config = plugin.getBackupConfig();
      response.put("config", config != null ? config.toJSON() : JSONObject.NULL);
    } else {
      // Plugin not enabled at startup - try to read config from file directly
      final Path configPath = Paths.get(server.getConfigPath(), AutoBackupConfig.CONFIG_FILE_NAME);
      if (Files.exists(configPath)) {
        try {
          final String content = Files.readString(configPath);
          final JSONObject configJson = new JSONObject(content);
          response.put("enabled", false); // Plugin not running, but config exists
          response.put("config", configJson);
          response.put("message", "Configuration saved but requires server restart to take effect");
        } catch (final IOException | JSONException e) {
          // Unreadable or malformed: this is the command the operator uses to find out, so answer with the reason
          // rather than an internal error.
          response.put("enabled", false);
          response.put("config", JSONObject.NULL);
          response.put("message", "Cannot read " + configPath + ": " + e.getMessage());
        }
      } else {
        response.put("enabled", false);
        response.put("config", JSONObject.NULL);
      }
    }

    return response;
  }

  public JSONObject setBackupConfig(final JSONObject configJson) throws IOException {

    // The whole document is validated the way the server reads it, before anything is written. The file is what the auto-backup
    // plugin loads when the server starts, and a file it refuses (a frequency below one minute, a CRON expression that does not
    // parse, a retention of zero files) stops the server from starting at all: "Error starting plugin". Written first, a document
    // the reload below then refused was answered with an error and stayed on disk, replacing the last good one (issue #14624).
    try {
      // Parsed first, so a backupDirectory of the wrong JSON type is refused like every other malformed field
      final AutoBackupConfig parsed = AutoBackupConfig.fromJSON(configJson);

      // The backup directory must be a relative path that stays inside the server root. An enabled document that does not name
      // one gets the default, which the plugin checks at startup like any other: a default that leaves the root through a
      // symbolic link is refused here too, rather than at the next start.
      if (configJson.has("backupDirectory") || parsed.isEnabled())
        validateBackupDirectory(parsed.getBackupDirectory());
    } catch (final IllegalArgumentException e) {
      // Already the exception both callers answer as a client error (HTTP 400, gRPC INVALID_ARGUMENT), with the validation's
      // own message: rethrown as is rather than wrapped by the clause below.
      throw e;
    } catch (final RuntimeException e) {
      // A JSONException (wrong JSON type), a DateTimeParseException (time window) and the like: still the caller's document
      throw new IllegalArgumentException("Invalid backup configuration: " + e.getMessage(), e);
    }

    // Save configuration to file
    final Path configPath = Paths.get(server.getConfigPath(), AutoBackupConfig.CONFIG_FILE_NAME);

    // Write configuration atomically so a crash mid-write leaves the previous valid file intact.
    // atomicWriteFile also creates the parent config directory if needed.
    FileUtils.atomicWriteFile(configPath.toFile(), configJson.toString(2));

    // Reload configuration in the plugin
    final AutoBackupSchedulerPlugin plugin = getBackupPlugin();
    if (plugin != null && plugin.isEnabled())
      plugin.reloadConfiguration();

    return new JSONObject().put("result", "ok");
  }

  /**
   * The archives of {@code databaseName} under {@link #resolveBackupDirectory() the backup directory}, newest
   * first, with the count and the total size of the same files. Both were previously read off the scheduler's
   * retention manager and left out when the plugin was off, so the listing carried a count only when the
   * scheduler was running (issue #7392).
   * <p>
   * Every number in the answer is read from the file system, never a stand-in: an archive is listed only once its
   * attributes have been read, and as a regular file, so {@code delete backup} and {@code restore backup} can act on
   * every entry. One whose attributes cannot be read is left out, since nothing can restore it: it used to be listed
   * with a size and a modification time of 0, a zero-byte archive dated 1970 that a retention or monitoring tool takes
   * for a broken or the oldest backup (issue #10880). The common cause is the retention sweep deleting it under the
   * listing, which is logged at FINE; any other failure (permissions, a broken mount) is logged as a WARNING.
   * <p>
   * {@code sha256} is the digest the backup wrote beside the archive, and is left out when there is none to trust, see
   * {@link #readBackupDigest} (issue #15629).
   */
  public JSONObject listBackups(final String databaseName) {
    requireBackupDatabaseName(databaseName);

    final JSONArray backups = new JSONArray();
    long totalSize = 0;

    final Path dbBackupDir = resolveBackupDirectory().resolve(databaseName);
    // Listed without asking Files.isDirectory() first: it answers false for a directory the server cannot reach as well
    // as for an absent one, and the first is a failure to report, not "no backups"
    List<Path> archives;
    try (final var stream = Files.list(dbBackupDir)) {
      archives = stream.filter(ServerControlPlane::isBackupArchive).sorted(Comparator.reverseOrder()).toList();
    } catch (final NoSuchFileException e) {
      // no backup was ever taken of this database
      archives = List.of();
    } catch (final IOException | UncheckedIOException e) {
      // an UncheckedIOException is a failure while the stream walks the directory
      throw new CommandExecutionException("Error listing backups for database '" + databaseName + "'", e);
    }

    for (final Path p : archives) {
      // One read for both values, so the size and the time always describe the same file
      final BasicFileAttributes attributes;
      try {
        attributes = Files.readAttributes(p, BasicFileAttributes.class);
      } catch (final NoSuchFileException e) {
        LogManager.instance().log(this, Level.FINE, "Backup archive '%s' was removed while listing the backups", p);
        continue;
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.WARNING, "Cannot read the backup archive '%s', it is not listed", e, p);
        continue;
      }
      if (!attributes.isRegularFile())
        continue;

      final JSONObject backup = new JSONObject();
      backup.put("fileName", p.getFileName().toString());
      backup.put("size", attributes.size());
      backup.put("lastModified", attributes.lastModifiedTime().toMillis());
      totalSize += attributes.size();

      // Parse timestamp from filename, through the same convention that wrote it (issue #6753)
      final LocalDateTime timestamp = BackupCoordinator.parseArchiveTimestamp(p.getFileName().toString());
      backup.put("timestamp", timestamp != null ? timestamp.toString() : JSONObject.NULL);

      final String digest = readBackupDigest(p);
      if (digest != null)
        backup.put("sha256", digest);

      backups.put(backup);
    }

    final JSONObject response = new JSONObject();
    response.put("database", databaseName);
    response.put("backups", backups);
    response.put("totalSize", totalSize);
    response.put("totalCount", backups.length());
    return response;
  }

  /**
   * The database name is a path segment under the backup directory for every backup command, and {@code trigger}
   * creates that directory, so a name with a separator or a {@code ..} must be refused before any path is built
   * rather than caught by the file-level {@code startsWith} check that only guards the archive name.
   */
  private void requireBackupDatabaseName(final String databaseName) {
    requireDatabaseName(databaseName);
    server.checkDatabaseNameIsValid(databaseName);
  }

  /**
   * The SHA-256 of {@code archive} as its backup wrote it beside the archive, 64 lowercase hex characters, or {@code null} when there
   * is none: an archive written by an older version, or a file that holds anything else (issue #15629).
   * <p>
   * The file is in the format of {@code sha256sum}. The digest alone is accepted too, and so is upper case. The name after the digest
   * is ignored: an archive that was renamed together with its digest file is still the same archive.
   * <p>
   * Also {@code null} when the archive was modified after its digest file was. A backup writes the digest last, so such an archive
   * was put under the name later, by hand or by an older server, and the digest is the one of the archive it replaced. Reporting no
   * digest is harmless, reporting a wrong one makes a good archive look damaged.
   */
  public static String readBackupDigest(final Path archive) {
    final Path digestFile = BackupRetentionManager.digestFileOf(archive);
    try {
      final BasicFileAttributes attributes = Files.readAttributes(digestFile, BasicFileAttributes.class);
      if (!attributes.isRegularFile() || attributes.lastModifiedTime().compareTo(Files.getLastModifiedTime(archive)) < 0)
        return null;

      // The digest and the character after it, whatever the size of the file
      final byte[] start;
      try (final InputStream in = Files.newInputStream(digestFile)) {
        start = in.readNBytes(BackupRetentionManager.DIGEST_LENGTH + 1);
      }
      if (start.length < BackupRetentionManager.DIGEST_LENGTH
          || start.length > BackupRetentionManager.DIGEST_LENGTH && !Character.isWhitespace(start[BackupRetentionManager.DIGEST_LENGTH]))
        return null;
      for (int i = 0; i < BackupRetentionManager.DIGEST_LENGTH; i++)
        if (!HexFormat.isHexDigit(start[i]))
          return null;
      return new String(start, 0, BackupRetentionManager.DIGEST_LENGTH, StandardCharsets.US_ASCII).toLowerCase(Locale.ROOT);
    } catch (final NoSuchFileException e) {
      return null;
    } catch (final IOException e) {
      LogManager.instance().log(ServerControlPlane.class, Level.WARNING, "Cannot read the digest of the backup archive '%s'", e, archive);
      return null;
    }
  }

  /** Whether a file of a database's backup folder is an archive the backup commands address: any .zip, see {@link #resolveBackupFile}. */
  private static boolean isBackupArchive(final Path p) {
    return p.getFileName().toString().endsWith(".zip");
  }

  /**
   * Whether a failure of the restore says the archive itself cannot be read, which is a bad input the caller chose (issue #12406),
   * where an I/O failure of the server's own disk is not. Two shapes say it: a zip that ends early or is not a zip
   * ({@link ZipException}, {@link EOFException}), and the restorer's own refusal of the archive, a {@code RestoreException} with no
   * cause anywhere below it ("the archive is incomplete", "carries no usable schema", "does not exist"): the restorer wraps a failure
   * it did not expect with its cause, and that one stays a server fault. The restorer is reached by reflection, as everywhere in this
   * class, so the type is read by name.
   */
  private static boolean isUnreadableArchive(final Throwable failure) {
    for (Throwable t = failure; t != null; t = t.getCause())
      if (t instanceof ZipException || t instanceof EOFException || (t.getCause() == null
          && "com.arcadedb.integration.restore.RestoreException".equals(t.getClass().getName())))
        return true;
    return false;
  }

  /**
   * Runs a full backup inline and returns {@code {"result":"ok","backupFile":...,"server":...,"fileName":...,"size":...}} and, when the
   * archive has a digest, {@code "sha256"} (issue #15629).
   *
   * @throws BackupInProgressException    when another backup of the same database is already running.
   *                                      This command runs the backup inline, so it is one of the entry points that
   *                                      can have a database being backed up at the same time as the auto-backup
   *                                      schedule does - down to resolving to the same archive name and writing into
   *                                      the same file. Refusing outright is the honest answer to "back up a database
   *                                      that is already being backed up": a second full backup of the same data
   *                                      produces nothing the first one will not, and the caller gets told rather
   *                                      than silently handed the other run's archive (issue #6753).
   * @throws OperationInProgressException when a restore of the same database is running instead. A restore drops and
   *                                      replaces the database directory, so backing it up at the same time reads a
   *                                      directory that is about to be deleted (issue #7384).
   */
  public JSONObject triggerBackup(final String databaseName) {
    requireBackupDatabaseName(databaseName);

    final BackupCoordinator coordinator = server.getBackupCoordinator();
    final Operation running = coordinator.begin(databaseName, Operation.BACKUP);
    if (running != null)
      // The pre-#7384 message, verbatim, for the pre-#7384 case: only a restore holding the slot is new.
      throw running == Operation.BACKUP ?
          new BackupInProgressException("A backup of database '" + databaseName + "' is already in progress") :
          new OperationInProgressException(refusal(Operation.BACKUP, databaseName, running));

    try {
      return executeImmediateBackup(databaseName);
    } finally {
      coordinator.end(databaseName, Operation.BACKUP);
    }
  }

  /**
   * Applies {@code databaseName}'s retention policy to the archives in {@code backupDirectory}, after an on-demand
   * backup.
   * <p>
   * Never fails the backup: the archive is written and the caller is being told so, and a directory that could not
   * be pruned is an operational problem to log, not a reason to report a successful backup as an error.
   * <p>
   * Not a race with the scheduler's own prune, even though both now walk the same directory for the same database:
   * this runs inside the {@code BackupCoordinator} BACKUP slot {@link #triggerBackup} holds, and {@code BackupTask}
   * takes the same slot for the scheduled run, so a scheduled backup and an on-demand trigger of one database are
   * serialised end to end - prune included - rather than overlapping (issue #7472). The SQL {@code BACKUP DATABASE}
   * statement reaches this through {@code BackupDirectoryResolver.applyRetention()} from inside the
   * BACKUP slot it holds, for the same reason (issue #9844).
   * <p>
   * The partial archives that a backup killed mid-write left behind, and the digest files of archives that are gone, are swept here,
   * before the plugin is consulted, so the sweep runs whatever the auto-backup state is (issue #12530): the plugin's
   * retention does nothing while auto-backup is disabled, which is the default, yet the on-demand backups write partial
   * archives just the same and no other command can reach one. That sweep is not a retention: it removes no archive and is not counted in the result.
   *
   * @return the number of archives deleted
   */
  int pruneBackups(final Path backupDirectory, final String databaseName) {
    BackupRetentionManager.sweepLeftovers(backupDirectory.resolve(databaseName).toFile(), databaseName);

    final AutoBackupSchedulerPlugin plugin = getBackupPlugin();
    if (plugin == null)
      return 0;

    try {
      return plugin.applyRetention(backupDirectory.toString(), databaseName);
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING,
          "Cannot apply the backup retention policy for database '%s' after an on-demand backup: %s", databaseName,
          e.getMessage());
      return 0;
    }
  }

  /**
   * Takes the per-database slot for {@code operation}, or refuses naming the operation that already holds it.
   * <p>
   * Every caller must release it with {@link BackupCoordinator#end(String, Operation)} from a {@code finally}: a
   * leaked reservation blocks every later backup, restore and import of that database until the server restarts.
   */
  private void beginExclusive(final String databaseName, final Operation operation) {
    final Operation running = server.getBackupCoordinator().begin(databaseName, operation);
    if (running != null)
      throw new OperationInProgressException(refusal(operation, databaseName, running));
  }

  /**
   * One wording for every entry point. It is built in {@link MaintenanceCoordinator} rather than here because the
   * SQL {@code BACKUP DATABASE} and {@code IMPORT DATABASE} statements raise the same refusal from the engine, and
   * a client must not be able to tell the two apart (issue #7443).
   */
  private static String refusal(final Operation refused, final String databaseName, final Operation running) {
    return MaintenanceCoordinator.refusal(refused, databaseName, running);
  }

  public JSONObject deleteBackup(final String databaseName, final String fileName) {
    if (databaseName.isEmpty() || fileName.isEmpty())
      throw new BackupRefusedException("Usage: delete backup <database> <fileName>");


    final Path backupFile = resolveBackupFile(databaseName, fileName);

    try {
      Files.delete(backupFile);
    } catch (final IOException e) {
      throw new CommandExecutionException("Error deleting backup file '" + fileName + "'", e);
    }
    BackupRetentionManager.deleteDigestOf(backupFile);

    return new JSONObject().put("result", "ok");
  }

  public void validateBackupDirectory(final String backupDir) {
    // Use consolidated validation from AutoBackupSchedulerPlugin
    final Path serverRoot = Paths.get(server.getRootPath()).toAbsolutePath().normalize();
    AutoBackupSchedulerPlugin.validateAndResolveBackupPath(backupDir, serverRoot);
  }

  /**
   * Resolves a backup file name to an absolute path inside {@link #resolveBackupDirectory() the backup directory}
   * for the given database, rejecting any name that contains path separators or traversal sequences. Used by
   * {@code delete backup} and {@code restore backup}, so both can address exactly what {@code trigger backup}
   * wrote (issue #7392).
   */
  public Path resolveBackupFile(final String databaseName, final String fileName) {
    requireBackupDatabaseName(databaseName);

    // Reject anything that is not a plain archive name: the database's backup folder is the boundary, so any .zip directly in it is
    // an archive the backup commands address, whatever its name. The SQL BACKUP DATABASE statement lets the caller choose the name,
    // and the reference says what it writes is visible to list/delete/restore backup (issue #12405). Retention keeps its own
    // "-backup-" rule, so an archive named by hand is never pruned.
    if (fileName.contains("/") || fileName.contains("\\") || fileName.contains("..") || fileName.isBlank()
        || !fileName.endsWith(".zip"))
      throw new BackupRefusedException("Invalid backup file name: " + fileName);

    final Path dbBackupDir = resolveBackupDirectory().resolve(databaseName).normalize();
    final Path resolved = dbBackupDir.resolve(fileName).normalize();

    // Defence in depth: the resolved file must still live inside the database backup directory.
    if (!resolved.startsWith(dbBackupDir))
      throw new BackupRefusedException("Invalid backup file path");

    if (!Files.exists(resolved) || !Files.isRegularFile(resolved))
      throw new BackupRefusedException("Backup file not found: " + fileName);

    return resolved;
  }

  private JSONObject executeImmediateBackup(final String databaseName) {
    final Path dbBackupPath = resolveBackupDirectory().resolve(databaseName);
    // Resolved before the catch-all below, as the sibling commands of the handler ('align', 'close', 'open database')
    // resolve it: a name that is no database (DatabaseNotFoundException, 404) or one the server cannot serve now
    // (DatabaseNotAvailableException: being dropped, awaiting HA recovery, 503) is the resolver's own refusal and must
    // reach the caller as it is. Wrapped in a RuntimeException, every one of them read as a 500 server fault (issue #14074)
    final Database database = server.getDatabaseForOperator(databaseName);
    try {
      // Perform backup using reflection (same as BackupTask)
      final Class<?> clazz = Class.forName("com.arcadedb.integration.backup.Backup");

      final String backupFileName = server.getBackupCoordinator().newArchiveName(databaseName);

      // Use Files.createDirectories to avoid TOCTOU race condition
      Files.createDirectories(dbBackupPath);

      final Object backup = clazz.getConstructor(Database.class, String.class)
          .newInstance(database, backupFileName);
      clazz.getMethod("setDirectory", String.class).invoke(backup, dbBackupPath.toString());
      clazz.getMethod("setVerboseLevel", Integer.TYPE).invoke(backup, 1);

      final String backupFile = (String) clazz.getMethod("backupDatabase").invoke(backup);

      // PRUNE. THE SCHEDULER PRUNES AFTER EVERY BACKUP IT RUNS; THIS PATH RUNS THE BACKUP INLINE AND PRUNED
      // NOTHING, SO AN OPERATOR TRIGGERING BACKUPS GREW THE DIRECTORY FOREVER - AND FOR A DATABASE ABSENT FROM THE
      // AUTO-BACKUP CONFIGURATION THE SCHEDULER COULD NOT HAVE COVERED IT EITHER, BECAUSE RETENTION REGISTRATION
      // FOLLOWS THE SCHEDULE AND THIS COMMAND CAN NAME ANY DATABASE. PRUNED BY WHAT IS IN THE DIRECTORY, WITH THE
      // EFFECTIVE POLICY - WHICH FALLS BACK TO THE SERVER-LEVEL DEFAULTS - RATHER THAN BY WHAT IS REGISTERED
      // (ISSUE #7472). AFTER THE ARCHIVE EXISTS, AND RETENTION ALWAYS KEEPS THE MOST RECENT ONE, SO THE BACKUP
      // JUST TAKEN IS NEVER THE ONE DELETED
      pruneBackups(dbBackupPath.getParent(), databaseName);

      final JSONObject response = new JSONObject();
      response.put("result", "ok");
      response.put("backupFile", backupFile);

      // Where the archive is and what it is, so a client can download it from this node and verify it (issue #15629). Additive: the
      // gRPC TriggerBackup reads backupFile only. The archive is in the directory the backup was told to write to
      final String archiveName = new File(backupFile).getName();
      response.put("server", server.getServerName());
      response.put("fileName", archiveName);
      addArchiveDetails(response, dbBackupPath.resolve(archiveName));
      return response;

    } catch (final ClassNotFoundException e) {
      throw new RuntimeException("Backup libs not found in classpath. Make sure arcadedb-integration module is included.", e);
    } catch (final Exception e) {
      final Throwable cause = e.getCause() != null ? e.getCause() : e;
      throw new RuntimeException("Error triggering backup for database '" + databaseName + "': " + cause.getMessage(), cause);
    }
  }

  /**
   * Adds {@code size} and, when the archive has one, {@code sha256} to the answer of {@code trigger backup} (issue #15629). The backup
   * is finished when this runs, so an archive that cannot be read now (deleted meanwhile, unreadable) costs the answer these fields
   * and nothing else: a finished backup is never reported as failed because of them.
   */
  static void addArchiveDetails(final JSONObject response, final Path archive) {
    try {
      final long size = Files.size(archive);
      final String digest = readBackupDigest(archive);
      response.put("size", size);
      if (digest != null)
        response.put("sha256", digest);
    } catch (final IOException | RuntimeException e) {
      LogManager.instance().log(ServerControlPlane.class, Level.WARNING,
          "Cannot describe the backup archive '%s', the answer omits its size and digest", e, archive);
    }
  }

  /**
   * Where this server keeps its backups: the one definition every backup command - {@code trigger}, {@code list},
   * {@code delete}, {@code restore} and {@code get backup config} - resolves through, so an archive one of them
   * writes the others can see. Before this, only {@code trigger backup} fell back past the live scheduler, so an
   * on-demand archive taken with auto-backup off was invisible to {@code list}, refused by {@code delete} and
   * {@code restore}, and left on disk for good (issue #7392).
   * <p>
   * The chain, first hit wins:
   * <ol>
   *   <li>the running auto-backup plugin's configuration;</li>
   *   <li>{@code config/backup.json} on disk, whether or not it enables the scheduler - an operator who set a
   *       directory there and turned the schedule off still means that directory;</li>
   *   <li>{@link GlobalConfiguration#SERVER_BACKUP_DIRECTORY}, the server-wide setting the SQL
   *       {@code BACKUP DATABASE} statement writes to.</li>
   * </ol>
   * The first two are caller-supplied through {@code set backup config} and are re-validated here as relative
   * paths inside the server root, exactly as the scheduler validates them at start-up. The third is a server
   * setting, not client input, and is taken as configured. Every archive lives under {@code <directory>/<database>}.
   * A configured directory that fails validation is an {@link IllegalArgumentException} out of every command that
   * needs it, deliberately: listing nothing for a directory the server refuses to use is what hid the archives in
   * the first place, and {@link #getBackupConfig()} reports the same failure as {@code backupDirectoryError} so the
   * operator can see it without triggering anything.
   * <p>
   * Retention pruning runs only while the auto-backup scheduler is ENABLED: with it off, an on-demand archive stays
   * until {@code delete backup} removes it, which is now possible. The one exception is the partial archive of a backup
   * killed mid-write, which no command can address: it is swept after every on-demand backup, enabled or not (issue
   * #12530). While it is on, an on-demand {@code trigger backup} prunes too, with that database's effective policy -
   * including for a database absent from the auto-backup configuration, whose archives the scheduler never touches
   * because it does not know about it (issue #7472).
   */
  public Path resolveBackupDirectory() {
    final Path serverRoot = Paths.get(server.getRootPath()).toAbsolutePath().normalize();

    final AutoBackupSchedulerPlugin plugin = getBackupPlugin();
    if (plugin != null && plugin.isEnabled() && plugin.getBackupConfig() != null) {
      final String configured = plugin.getBackupConfig().getBackupDirectory();
      if (configured != null && !configured.isBlank())
        return AutoBackupSchedulerPlugin.validateAndResolveBackupPath(configured, serverRoot);
    }

    final Path configPath = Paths.get(server.getConfigPath(), AutoBackupConfig.CONFIG_FILE_NAME);
    if (Files.exists(configPath)) {
      try {
        final String configured = new JSONObject(Files.readString(configPath)).getString("backupDirectory", null);
        if (configured != null && !configured.isBlank())
          return AutoBackupSchedulerPlugin.validateAndResolveBackupPath(configured, serverRoot);
      } catch (final IOException | JSONException e) {
        // Unreadable or malformed: the scheduler ignores such a file at start-up too, so fall through to the server
        // setting with a warning rather than answer every backup command with an internal error.
        LogManager.instance().log(this, Level.WARNING, "Cannot read '%s', falling back to the server backup directory: %s",
            configPath, e.getMessage());
      }
    }

    return Paths.get(server.getConfiguration().getValueAsString(GlobalConfiguration.SERVER_BACKUP_DIRECTORY))
        .toAbsolutePath().normalize();
  }

  private AutoBackupSchedulerPlugin getBackupPlugin() {
    for (final ServerPlugin plugin : server.getPlugins()) {
      if (plugin instanceof AutoBackupSchedulerPlugin autoBackup)
        return autoBackup;
    }
    return null;
  }

  /**
   * Raised when the operation cannot run in this server's current configuration at all - HA is not
   * enabled, or the HA implementation does not support joining a node this way - as opposed to having
   * been attempted and failed.
   * <p>
   * It extends {@link CommandExecutionException}, whose arm of {@code AbstractServerHttpHandler}
   * answered it 500 until issue #12904. It now has an arm of its own in front of that one: HTTP 400
   * "Operation not available on this server", and gRPC {@code FAILED_PRECONDITION}, while every other
   * {@code CommandExecutionException} raised here, such as a backup archive that could not be
   * deleted, is a server-side fault and stays 500 / {@code INTERNAL}.
   * <p>
   * <b>Raise it only for a condition a retry cannot change.</b> Both statuses tell the caller not to
   * retry. A condition that passes by itself (a capability still being negotiated, an HA layer still
   * starting) needs a subtype with an arm in front of this one, as
   * {@code ClusterCapabilityNotReadyException} (409) has, or a handler that catches it itself, as the
   * accept-diverged and accept-stale-snapshot handlers do.
   */
  public static class OperationNotAvailableException extends CommandExecutionException {
    public OperationNotAvailableException(final String message) {
      super(message);
    }
  }

  /**
   * Raised by {@link #validateClientRestoreImportUrl(String)} when a caller-supplied restore or
   * import URL is not one this server will fetch - the SSRF and local-file guard.
   * <p>
   * A {@link SecurityException} so that HTTP keeps answering it 403, which is what
   * {@code AbstractServerHttpHandler} does with every security failure. A <i>distinct</i> one so
   * gRPC can answer {@code PERMISSION_DENIED} rather than the {@code UNAUTHENTICATED} it uses for a
   * failed login: the caller's credentials are fine and re-sending them will not help, it is the URL
   * that is refused (issue #7308).
   */
  public static class RestoreImportUrlNotAllowedException extends SecurityException {
    public RestoreImportUrlNotAllowedException(final String message) {
      super(message);
    }
  }

  /**
   * Raised when a backup, restore or import of a database is refused because another whole-database
   * operation on it is already running - the per-database slot {@link BackupCoordinator} hands out.
   * HTTP answers it with a 409 and gRPC with {@code ABORTED}; both carry this message verbatim.
   * <p>
   * It extends {@link DatabaseOperationInProgressException}, which is the engine's name for the same refusal and
   * what the SQL {@code BACKUP DATABASE} and {@code IMPORT DATABASE} statements raise: both transports match on
   * the engine type, so the SQL path gets the same status as this one without a second arm (issue #7443).
   * <p>
   * The request is well formed and authorized, and retrying once the other operation finishes is the
   * fix, which is what separates it from every other refusal these commands can produce (issue #7384).
   */
  public static class OperationInProgressException extends DatabaseOperationInProgressException {
    public OperationInProgressException(final String message) {
      super(message);
    }
  }

  /**
   * The {@link OperationInProgressException} {@link #triggerBackup(String)} raises when it is another
   * <i>backup</i> holding the slot - the only case that existed before restores took one too. Kept as
   * its own type, and kept being thrown for that case, so code written against it before #7384 still
   * catches what it always caught.
   */
  public static class BackupInProgressException extends OperationInProgressException {
    public BackupInProgressException(final String message) {
      super(message);
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Query profiler
  // ---------------------------------------------------------------------------------------------

  /**
   * Starts recording, for {@code timeoutSec} seconds or - when that is not positive, which is what the HTTP
   * {@code profiler start} command sends when it carries no timeout - for the profiler's own default.
   * <p>
   * That default is <b>not</b> "until stopped": {@link ServerQueryProfiler#start(int)} substitutes 60 seconds
   * and arms an auto-stop timer, and this javadoc used to claim the opposite (issue #7394). Rather than remove
   * the bound - a recording nobody stops keeps every server query on the {@code ProfilingResultSet} wrapping
   * path - the response reports the timeout that will actually apply, so neither transport has to know the
   * default to tell a caller when its recording ends.
   *
   * @return {@code result}, {@code recording}, and {@code timeoutSeconds}: the effective bound, which is the
   * live recording's own when a recording was already running (a second start is a no-op)
   */
  public JSONObject profilerStart(final int timeoutSec) {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    if (timeoutSec > 0)
      profiler.start(timeoutSec);
    else
      profiler.start();

    return new JSONObject().put("result", "ok").put("recording", true)
        .put("timeoutSeconds", profiler.getTimeoutSeconds());
  }

  public JSONObject profilerStop() {
    final JSONObject results = server.getQueryProfiler().stop();
    return results != null ? results : new JSONObject().put("result", "ok");
  }

  public JSONObject profilerReset() {
    server.getQueryProfiler().reset();
    return new JSONObject().put("result", "ok");
  }

  public JSONObject profilerResults() {
    final JSONObject results = server.getQueryProfiler().getResults();
    return results != null ? results : new JSONObject().put("result", "ok");
  }

  public JSONArray profilerList() {
    return server.getQueryProfiler().listSavedRuns();
  }

  public JSONObject profilerLoad(final String fileName) {
    return server.getQueryProfiler().loadSavedRun(fileName);
  }

  // ---------------------------------------------------------------------------------------------
  // Restore and import
  // ---------------------------------------------------------------------------------------------

  /**
   * A server-side restore is three phases, not one, and the middle and last are not cheap: the swap drops the
   * database the restore replaces, and in HA the replication makes every replica pull the restored files. They
   * are published as separate steps so the progress endpoint keeps saying something after the archive has been
   * extracted (issue #7385).
   */
  private static final int    RESTORE_STEPS          = 3;
  /**
   * The step this path adds over {@link RestoreProgress}'s two: replication is the control plane's alone, so it
   * lives here rather than in the shared holder.
   */
  private static final String RESTORE_STEP_REPLICATE = "Replicating to the cluster";

  /**
   * The sink a transport supplies for the progress of a long-running control-plane operation
   * (issue #7308). The HTTP handler turns each event into an SSE frame on the {@code
   * HttpServerExchange}; {@code ArcadeDbGrpcAdminService} turns it into a message on a
   * server-streaming RPC. The operation itself knows about neither.
   * <p>
   * <b>Implementations must tolerate concurrent calls.</b> More than one thread reports here: an
   * import polls {@code ImporterContext} for counters on a timer thread while the importer logs on
   * the calling thread, and since issue #6086 a parallel restore logs one line per archive entry
   * from its worker pool.
   * <p>
   * There is no {@code onError}: a failure is thrown, not reported, so that a transport cannot
   * quietly turn one into a success. Each transport decides what a thrown failure looks like on the
   * wire.
   */
  public interface ProgressListener {
    /** A free-form progress line produced by the underlying restore or import machinery. */
    void onProgress(String message);

    /**
     * Structured import counters, sampled once a second while an import runs. Never called by a
     * restore, which has no equivalent counters to report.
     */
    default void onImportCounters(final long parsed, final long vertices, final long edges) {
      // opt-in: a transport that only renders log lines ignores these
    }

    /** Discards every event, for a caller that wants only the final outcome. */
    ProgressListener NOOP = message -> {
    };
  }

  /**
   * Restores a database from a backup archive at {@code url}, under the name {@code databaseName}.
   * The caller supplies the URL, so it is validated against
   * {@link GlobalConfiguration#SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS} first.
   * <p>
   * A target name that is already taken - see {@link #databaseNameIsTaken} - is refused outright:
   * this command has no {@code overwrite} flag, so there is no way for the caller to say they meant
   * it. Use {@code restore backup ... as &lt;name&gt;} with {@code overwrite}, or drop the database
   * first.
   * <p>
   * Serialised against every other backup, restore and import of the same database by the per-database
   * slot {@link BackupCoordinator} hands out. The slot is taken <b>before</b> the existence pre-check,
   * which is the only thing that made the check meaningful: two restores could both pass it, both
   * restore into their own temporary directory and both reach the swap, and the loser's caller was
   * still told it had succeeded (issue #7384).
   * <p>
   * The name itself is claimed for the duration - see {@link #reserveRestoreTarget} - so the existence check and the
   * swap that acts on it are two ends of one reservation rather than two independent samples taken a download apart
   * (issue #7441). A {@code create database} of the same name inside that window is refused rather than created and
   * then silently destroyed.
   *
   * @throws IllegalArgumentException     when the name is invalid or the database already exists
   * @throws SecurityException            when the URL is not one this server accepts from a client
   * @throws OperationInProgressException when a backup, restore or import of the same database is already running
   */
  public void restoreDatabase(final String databaseName, final String url, final ProgressListener listener) {
    if (databaseName == null || databaseName.isEmpty() || url == null || url.isEmpty())
      throw new BackupRefusedException("Usage: restore database <name> <url>");

    validateClientRestoreImportUrl(url);

    // Prevent path traversal via the caller-supplied database name (GHSA-qwgr-2c45-63xx). The name is a NEW database's, so it
    // must also be one an HTTP request can address (issue #14612).
    server.checkNewDatabaseNameIsValid(databaseName);

    beginExclusive(databaseName, Operation.RESTORE);
    try {
      final String dbPath = databaseDirectory(databaseName);
      reserveRestoreTarget(databaseName, dbPath, false, "Database '" + databaseName + "' already exists");
      try {
        performRestore(databaseName, dbPath, url, "restore database", false, listener);
      } finally {
        server.releaseDatabaseNameReservedForRestore(databaseName);
      }
    } finally {
      server.getBackupCoordinator().end(databaseName, Operation.RESTORE);
    }
  }

  /**
   * Restores a backup archive that this server produced into {@code targetDatabase}. The archive is
   * resolved server-side out of the configured auto-backup directory by
   * {@link #resolveBackupFile}, so the caller never supplies a filesystem path and the resulting
   * {@code file://} URL needs no SSRF check.
   * <p>
   * {@code overwrite} decides what happens when the target name is already taken, as
   * {@link #databaseNameIsTaken} defines it. Even with it set, the existing database is dropped only
   * once the restore into a temporary directory has succeeded (issue #5027).
   * <p>
   * The slot is taken on the <b>target</b>, which is the database this writes, and covers the
   * overwrite pre-check as well as the restore itself (issue #7384). The source is only read - its
   * archive is a file this server wrote, and a concurrent backup of it writes a different archive -
   * so it is not reserved, which also keeps this from needing a lock order between two names.
   * <p>
   * The target name is claimed for the duration as {@link #restoreDatabase} claims its own (issue #7441). Without
   * {@code overwrite} this command makes {@code restore database}'s promise and keeps it the same way; with it, the
   * claim still stands - the caller accepted that the target is replaced, not that something else may create one
   * underneath the restore.
   *
   * @throws IllegalArgumentException     when a name is invalid, or the target exists and {@code overwrite} is false
   * @throws OperationInProgressException when a backup, restore or import of the target is already running
   */
  public void restoreBackup(final String databaseName, final String fileName, final String targetDatabase,
      final boolean overwrite, final ProgressListener listener) {
    if (databaseName == null || databaseName.isEmpty() || fileName == null || fileName.isEmpty()
        || targetDatabase == null || targetDatabase.isEmpty())
      throw new BackupRefusedException("Usage: restore backup <database> <fileName> as <targetDatabase>");

    // The target is a caller-supplied name that becomes a directory under SERVER_DATABASE_DIRECTORY,
    // exactly as 'restore database' name is; validating only the latter left this one able to escape
    // the directory (issue #7308). A new database's name must also be one an HTTP request can address (issue #14612).
    server.checkNewDatabaseNameIsValid(targetDatabase);

    final Path backupFile = resolveBackupFile(databaseName, fileName);

    beginExclusive(targetDatabase, Operation.RESTORE);
    try {
      final String dbPath = databaseDirectory(targetDatabase);
      reserveRestoreTarget(targetDatabase, dbPath, overwrite,
          "Database '" + targetDatabase + "' already exists. Enable overwrite to replace it with the backup");
      try {
        performRestore(targetDatabase, dbPath, "file://" + backupFile.toAbsolutePath(), "restore backup", overwrite,
            listener);
      } finally {
        server.releaseDatabaseNameReservedForRestore(targetDatabase);
      }
    } finally {
      server.getBackupCoordinator().end(targetDatabase, Operation.RESTORE);
    }
  }

  /**
   * Decides whether this restore may go ahead against its target and, in the same breath, claims the name for as
   * long as the restore runs (issue #7441).
   * <p>
   * The two halves are one step on purpose. Asking the question and acting on the answer minutes later, in
   * {@link #swapRestoredDatabase}, is what let a {@code create database} of the same name land in between and be
   * dropped and overwritten without a word - by the command whose whole contract is that it never replaces an
   * existing database. Both run under {@link ArcadeDBServer#getDatabasesLock()}, the monitor
   * {@link ArcadeDBServer#createDatabase} already holds for its own check-then-act, so a creator either loses the
   * race before the check and is seen by it, or arrives after the claim and is refused by it.
   * <p>
   * {@code overwrite} does not skip the claim, only the refusal: {@code restore backup ... overwrite} means the
   * caller accepts that the target is replaced, not that anything else may create one underneath it.
   *
   * @param refusal the message for the caller when the target is taken and {@code overwrite} is not set - the two
   *                commands word it differently, because only one of them has an overwrite flag to point at
   */
  private void reserveRestoreTarget(final String databaseName, final String dbPath, final boolean overwrite,
      final String refusal) {
    synchronized (server.getDatabasesLock()) {
      if (databaseNameIsTaken(databaseName, dbPath) && !overwrite)
        throw new BackupRefusedException(refusal);

      server.reserveDatabaseNameForRestore(databaseName);
    }
    // Out of the registry lock: an existing target now refuses writes, and the commits already past that check are waited for,
    // so none of them is acknowledged during the download and destroyed by the swap (issue #10689). On an HA leader that includes
    // the commits still on their way to quorum (issue #10881), so the wait can be interrupted: the claim taken above is then
    // released here, since the caller's finally that releases it is entered only after this method returns
    try {
      server.awaitCommitsInFlightOn(databaseName);
      // Under HA the hold just taken on the writes of the other nodes has to be the leader's (issue #10974): refused now, before the
      // download, rather than after it, before the swap
      final HAServerPlugin ha = server.getHA();
      if (ha != null)
        ha.ensureReplicatedWritesHeldForRestore(databaseName);
    } catch (final RuntimeException | Error e) {
      server.releaseDatabaseNameReservedForRestore(databaseName);
      throw e;
    }
  }

  /**
   * The single question both restore entry points ask about their target: is the name already taken
   * on this server? It is taken when the server has a database of that name registered <b>or</b> when
   * a directory of that name is present under {@code SERVER_DATABASE_DIRECTORY}.
   * <p>
   * The two halves are independent. A registered database whose directory has gone - removed out of
   * band, or dropped through the embedded instance without {@link ArcadeDBServer#removeDatabase},
   * which {@link #dropQuietly} has to call as a separate second step - satisfies the first and not
   * the second. A directory left behind by a half-finished operation satisfies the second and not the
   * first.
   * <p>
   * Until issue #7395 the two commands disagreed here: {@code restore backup} asked both halves and
   * {@code restore database} only the filesystem, so a registered-but-absent database was "not there"
   * to one and "there" to the other. Both now ask the same question, which is also the one
   * {@link ArcadeDBServer#createDatabase} already asked - the registry first, then the files.
   */
  private boolean databaseNameIsTaken(final String databaseName, final String dbPath) {
    return server.existsDatabase(databaseName) || new File(dbPath).exists();
  }

  /**
   * Creates {@code databaseName} and imports {@code url} into it in one step, returning the
   * importer's own final report. The database is created cluster-wide first, so in HA every replica
   * has it before the import's transactions start replicating; a definite failure to create it on the
   * replicas drops the local one again so the operator can retry cleanly. One whose outcome is unknown
   * keeps it, empty (see {@link #installInReplicas}), and one that is committed but not confirmed by every
   * server does not stop the import: the database exists cluster-wide, and reporting the creation as
   * committed would read as if the data had been imported.
   *
   * The import holds the per-database slot for its whole duration, so a restore cannot drop and replace
   * the directory it is loading into (issue #7384). It does <b>not</b> exclude a backup: an import is
   * ordinary transactions against a live database, and backing a live database up is exactly what the
   * auto-backup schedule does - see {@link Operation#conflictsWith}.
   *
   * @throws SecurityException            when the URL is not one this server accepts from a client
   * @throws OperationInProgressException when a restore or another import of the same database is already running
   */
  public JSONObject importDatabase(final String databaseName, final String url, final ProgressListener listener) {
    if (databaseName == null || databaseName.isEmpty() || url == null || url.isEmpty())
      throw new IllegalArgumentException("Usage: import database <name> <url>");

    // Validate BEFORE creating the database so a rejected URL leaves no empty database behind.
    validateClientRestoreImportUrl(url);

    server.checkNewDatabaseNameIsValid(databaseName);

    beginExclusive(databaseName, Operation.IMPORT);
    try {
      final ServerDatabase createdDb = server.createDatabase(databaseName, ComponentFile.MODE.READ_WRITE);
      if (createdDb.getWrappedDatabaseInstance() instanceof HAReplicatedDatabase haDb)
        try {
          installInReplicas(haDb, false, createdDb, databaseName);
        } catch (final TransactionCommittedRemotelyException e) {
          LogManager.instance().log(this, Level.INFO, "Database '%s' is created on the cluster: the import goes on", databaseName);
        }

      // A failed import deliberately leaves the created database in place, as both HTTP branches do:
      // dropping it would destroy whatever was imported before the failure, and the operator needs to
      // see it to decide whether to retry or to drop it.
      return runImport(createdDb, databaseName, url, listener);
    } finally {
      server.getBackupCoordinator().end(databaseName, Operation.IMPORT);
    }
  }

  /**
   * Runs the importer against an already-created database, reporting log lines and, once a second,
   * the {@code ImporterContext} counters. Reflective because the {@code arcadedb-integration}
   * module is optional on the server's classpath.
   */
  private JSONObject runImport(final Database database, final String databaseName, final String url,
      final ProgressListener listener) {
    final Timer progressTimer = new Timer("import-progress-" + databaseName, true);
    // Published to GET /api/v1/progress/{database}, the console and Studio while the import runs, as
    // ImportDatabaseStatement does for the SQL form (issue #5376). The HTTP command used to inherit
    // this only on its synchronous branch, which went through SQL; both transports get it now.
    final OperationProgress progress = OperationProgressRegistry.instance().register(databaseName, "import database");
    progress.onProgress("Importing database", 1, 1, 0, -1);
    try {
      final Class<?> clazz = Class.forName("com.arcadedb.integration.importer.Importer");
      // The outermost wrapper (HAReplicatedDatabase in HA mode), so the importer's commits are
      // intercepted for replication - the same reason ImportDatabaseStatement unwraps before handing
      // the database to the importer. Outside HA this is the database itself.
      final Database effectiveDb =
          database instanceof DatabaseInternal internal ? internal.getWrappedDatabaseInstance() : database;
      final Object importer = clazz.getConstructor(Database.class, String.class).newInstance(effectiveDb, url);
      // The same boolean validateClientRestoreImportUrl() already validated this URL against: the fetch inside
      // SourceDiscovery must agree with this server's own configuration rather than falling back to the static
      // default, or a per-server override that let the command through would still have the fetch refuse it (#6474).
      clazz.getMethod("setAllowLocalUrls", boolean.class).invoke(importer, isRestoreImportLocalUrlsAllowed());
      clazz.getMethod("setLogger", loggerClass()).invoke(importer, progressLogger(listener));

      listener.onProgress("Importing " + databaseName + "...");

      scheduleImportCounters(progressTimer, importerContext(clazz, importer), listener);

      @SuppressWarnings("unchecked")
      final Map<String, Object> result = (Map<String, Object>) clazz.getMethod("load").invoke(importer);

      final JSONObject report = new JSONObject();
      if (result != null)
        for (final Map.Entry<String, Object> e : result.entrySet())
          report.put(e.getKey(), e.getValue());
      return report;
    } catch (final InvocationTargetException e) {
      throw new CommandExecutionException("Error importing database '" + databaseName + "'", e.getTargetException());
    } catch (final ReflectiveOperationException e) {
      throw new CommandExecutionException("Import libs not found in classpath", e);
    } finally {
      progressTimer.cancel();
      OperationProgressRegistry.instance().unregister(progress);
    }
  }

  /** The {@code ImporterContext} of a running import, or null when this importer build exposes none. */
  private static Object importerContext(final Class<?> importerClass, final Object importer) {
    try {
      return importerClass.getMethod("getContext").invoke(importer);
    } catch (final Exception ignored) {
      return null;
    }
  }

  /**
   * Samples the importer's counters once a second for as long as the import runs.
   * <p>
   * The parsed-rows supplier and the two {@code AtomicLong}s are resolved <b>once</b>, here, rather than on every
   * tick: neither the context nor its class changes for the life of the import, so a reflective lookup per field
   * per second is work with no answer that could differ. A build whose {@code ImporterContext} does
   * not carry all three schedules nothing at all, rather than failing quietly every second.
   */
  private static void scheduleImportCounters(final Timer timer, final Object context, final ProgressListener listener) {
    if (context == null)
      return;

    final LongSupplier parsedCounter;
    final AtomicLong vertexCounter;
    final AtomicLong edgeCounter;
    try {
      final Class<?> ctxClass = context.getClass();
      parsedCounter = parsedTotalSupplier(ctxClass, context);
      vertexCounter = (AtomicLong) ctxClass.getField("createdVertices").get(context);
      edgeCounter = (AtomicLong) ctxClass.getField("createdEdges").get(context);
    } catch (final Exception ignored) {
      // A counter this importer build does not carry. Report nothing rather than fail the import:
      // progress is a convenience, and the import itself is what the caller asked for.
      return;
    }

    timer.schedule(new TimerTask() {
      @Override
      public void run() {
        try {
          final long parsed = parsedCounter.getAsLong();
          if (parsed > 0)
            listener.onImportCounters(parsed, vertexCounter.get(), edgeCounter.get());
        } catch (final Exception ignored) {
          // Same policy as the one-time lookup above: a tick that cannot report progress must not take the rest
          // of them down with it. Without this, a failure here - parsedTotalSupplier()'s reflective invoke()
          // wrapped as an unchecked exception, most plausibly - would propagate out of TimerTask.run() uncaught,
          // which kills this Timer's background thread for good: every later tick for the rest of the import
          // silently stops scheduling, with nothing in the log to say why.
        }
      }
    }, 1000, 1000);
  }

  /**
   * {@code ImporterContext#getParsedTotal()} - the phases already finished plus the one still running, monotonic
   * for the life of the import - when this build carries it; the raw per-phase {@code parsed} field otherwise, for
   * a server running against an {@code arcadedb-integration} jar older than issue #7342.
   * <p>
   * {@code parsed} alone is reset to zero at the start of every phase ({@code ImporterContext#beginPhase()}), so on
   * a multi-phase {@code IMPORT DATABASE} (documents + vertices + edges) sampling it directly made the reported
   * {@code parsed} figure climb, drop back towards zero at each phase boundary, then climb again - a progress bar
   * driven off it ran backwards (issue #7483).
   */
  private static LongSupplier parsedTotalSupplier(final Class<?> ctxClass, final Object context) throws ReflectiveOperationException {
    try {
      final Method getParsedTotal = ctxClass.getMethod("getParsedTotal");
      return () -> {
        try {
          return (long) getParsedTotal.invoke(context);
        } catch (final ReflectiveOperationException e) {
          throw new IllegalStateException(e);
        }
      };
    } catch (final NoSuchMethodException e) {
      final AtomicLong parsed = (AtomicLong) ctxClass.getField("parsed").get(context);
      return parsed::get;
    }
  }

  /**
   * The restore both {@code restore database} and {@code restore backup} run.
   * <p>
   * Restores into a temporary sibling directory first and swaps it into place only on success, so a
   * failed restore leaves an existing target database intact (issue #5027). The temp directory name
   * carries the reserved-database marker so that, if the process dies mid-restore,
   * {@code loadDatabases()} skips the orphan at next startup instead of opening it as a user
   * database.
   * <p>
   * The caller is responsible for the pre-restore existence and overwrite checks, and for holding the name
   * reservation that keeps the answer true until the swap.
   *
   * @param operation       the label the operation is published under - the command the operator typed, so that a
   *                        reader of the progress endpoint sees {@code restore backup} or {@code restore database}
   *                        rather than one name standing for both
   * @param replaceExisting whether the caller has already accepted that an existing target is destroyed, which only
   *                        {@code restore backup ... overwrite} does. When it is false the swap re-checks the target
   *                        and fails rather than replace one that appeared meanwhile (issue #7441)
   */
  private void performRestore(final String databaseName, final String dbPath, final String url,
      final String operation, final boolean replaceExisting, final ProgressListener listener) {
    final File finalDir = new File(dbPath);
    final File tempDir = new File(finalDir.getParentFile(),
        ArcadeDBServer.RESERVED_DATABASE_PREFIX + "restore-tmp-" + databaseName + "-" + System.nanoTime());

    // Published to GET /api/v1/progress/{database}, the console and Studio for the WHOLE restore - extraction,
    // swap and replication alike - as runImport publishes the import (issue #7385). Before this, a restore that
    // ran for minutes left the endpoint reporting an idle database that was in fact being replaced. Unlike the
    // import, which has no record total to count against and can only publish a coarse marker, the restore
    // reports real counters: see RestoreProgress.installCallback below. Always retired in the finally.
    final OperationProgress progress = OperationProgressRegistry.instance().register(databaseName, operation);
    progress.onProgress(RestoreProgress.STEP_EXTRACT, 1, RESTORE_STEPS, 0, -1);
    try {
      try {
        final Class<?> clazz = Class.forName("com.arcadedb.integration.restore.Restore");
        final Object restorer = clazz.getConstructor(String.class, String.class).newInstance(url, tempDir.getAbsolutePath());
        // The same boolean validateClientRestoreImportUrl() already validated this URL against: the fetch inside
        // FullRestoreFormat must agree with this server's own configuration rather than falling back to the static
        // default, or a per-server override that let the command through would still have the fetch refuse it.
        clazz.getMethod("setAllowLocalUrls", boolean.class).invoke(restorer, isRestoreImportLocalUrlsAllowed());
        // AND THIS SERVER'S OWN OVERLAY, SO THE FETCH TIMEOUTS ARE THE ONES THE OPERATOR CONFIGURED. THE RESTORER
        // CANNOT ASK THE TARGET DATABASE FOR THEM - A FRESH RESTORE HAS NOT CREATED IT YET (PR #7755 REVIEW)
        clazz.getMethod("setConfiguration", ContextConfiguration.class).invoke(restorer, server.getConfiguration());
        clazz.getMethod("setLogger", loggerClass()).invoke(restorer, progressLogger(listener));
        RestoreProgress.installCallback(clazz, restorer, progress, RESTORE_STEPS);

        listener.onProgress("Downloading and restoring " + databaseName + "...");
        clazz.getMethod("restoreDatabase").invoke(restorer);
      } catch (final InvocationTargetException e) {
        FileUtils.deleteRecursively(tempDir);
        // An archive that ends early or is not a zip is a bad input the caller chose, not a fault of the server (issue #12406). The
        // label is fixed text: the restorer's own message names the server's file path, which production mode keeps out of the
        // answer, and it travels as the cause, in 'detail' where the mode allows it
        if (isUnreadableArchive(e.getTargetException()))
          throw new BackupRefusedException("Invalid backup archive: it cannot be read as a database backup, it may be truncated,"
              + " corrupt or not a backup", e.getTargetException());
        throw new CommandExecutionException("Error restoring database", e.getTargetException());
      } catch (final ReflectiveOperationException e) {
        FileUtils.deleteRecursively(tempDir);
        throw new CommandExecutionException("Restore libs not found in classpath", e);
      } catch (final RuntimeException e) {
        FileUtils.deleteRecursively(tempDir);
        throw e;
      }

      progress.onProgress(RestoreProgress.STEP_ACTIVATE, 2, RESTORE_STEPS, 0, -1);
      // The hold the claim took on the writes of the other nodes is this node's (issue #10974): a leadership that moved during the
      // download let the new leader accept writes the swap and the forced snapshot would destroy. Refused, retryable, before
      // anything is replaced
      final HAServerPlugin ha = server.getHA();
      if (ha != null) {
        try {
          ha.ensureReplicatedWritesHeldForRestore(databaseName);
        } catch (final RuntimeException e) {
          FileUtils.deleteRecursively(tempDir);
          throw e;
        }
      }
      swapRestoredDatabase(databaseName, finalDir, tempDir, replaceExisting, () -> dropDatabaseForRestore(databaseName));

      // A no-op outside HA, and minutes inside it: forceSnapshot makes every replica pull the restored files.
      progress.onProgress(RESTORE_STEP_REPLICATE, 3, RESTORE_STEPS, 0, -1);
      replicateRestoredDatabase(server.getDatabaseForOperator(databaseName), databaseName);
      // Completion is the transport's to announce, not this method's: HTTP writes a 'completed' SSE
      // frame, gRPC a final message with completed=true, and a synchronous caller just returns.
    } finally {
      OperationProgressRegistry.instance().unregister(progress);
    }
  }

  /**
   * Swaps a freshly-restored temporary directory into the final database directory. The existing
   * target database (if any) is dropped only now that the restore into {@code tempDir} has
   * succeeded, so a failed restore never destroys the original data (issue #5027).
   * <p>
   * {@code replaceExisting} is the caller saying it accepted, when the command was issued, that an existing target is
   * destroyed - only {@code restore backup ... overwrite} does. Without it, nothing here may destroy anything: the
   * target did not exist when the command was accepted, so the branch below neither drops, nor deletes, nor moves
   * with {@code REPLACE_EXISTING}, and a target that appeared since fails the restore instead (issue #7441).
   * <p>
   * With it there is no tripwire at all, deliberately and not by omission: a database that appeared out of band
   * during an {@code overwrite} restore is destroyed without a word, because replacing whatever is at that name is
   * the entire content of the flag. Reserving the name still keeps every creator that goes through
   * {@link ArcadeDBServer} out of the way; what is unprotected here is only what a reservation cannot see.
   *
   * @param dropExisting drops the open database a {@code replaceExisting} restore replaces: across the cluster for a command, on this
   *                     node only for the startup restore
   */
  void swapRestoredDatabase(final String databaseName, final File finalDir, final File tempDir, final boolean replaceExisting,
      final Runnable dropExisting) {
    try {
      // The external buckets the replaced database keeps on another path go with it, here or in its drop. What another database left
      // there would keep the restored one from opening: asked before anything is dropped (issue #16271)
      final List<File> externalFiles = replaceExisting ? ExternalBucketFiles.list(finalDir) : List.of();
      ExternalBucketFiles.checkNoneInTheWay(tempDir, finalDir, externalFiles);

      // Drop the previous target (HA-aware) BEFORE taking the registry lock and only after a
      // successful restore into tempDir. In HA mode dropDatabase() round-trips through Raft and the
      // apply thread itself acquires databasesLock, so holding that lock here would deadlock; only the
      // pure-local file swap below runs under the lock, matching the snapshot-installer pattern (#4832).
      //
      // Gated on replaceExisting (issue #7441): a restore that promised not to replace anything has nothing here to
      // drop, because the target did not exist when the command was accepted. A registered database at this point is
      // therefore one that appeared during the restore - exactly what the guard below refuses to destroy - and
      // dropping it here, outside the lock and before that guard runs, would destroy it first.
      if (replaceExisting && server.existsDatabase(databaseName))
        dropExisting.run();

      // Serialise the on-disk swap against concurrent getDatabase / createDatabase so no concurrent
      // open observes the transient half-swapped directory.
      synchronized (server.getDatabasesLock()) {
        if (replaceExisting) {
          // The caller asked for the target to be replaced, so replace it.
          if (finalDir.exists()) {
            ExternalBucketFiles.delete(finalDir);
            FileUtils.deleteRecursively(finalDir);
          }

          try {
            Files.move(tempDir.toPath(), finalDir.toPath(), StandardCopyOption.ATOMIC_MOVE);
          } catch (final AtomicMoveNotSupportedException e) {
            Files.move(tempDir.toPath(), finalDir.toPath(), StandardCopyOption.REPLACE_EXISTING);
          }
        } else {
          // Nothing on this branch may destroy anything: the target did not exist when the command was accepted,
          // and this command has no way for the caller to say they meant to replace one (issue #7441). So it does
          // not delete and it does not move with REPLACE_EXISTING - it asks, and then it lets the move be the
          // second half of the answer.
          //
          // The two halves are split that way because a name is taken on two independent registers and only one of
          // them can be tested and acted on in a single step. The server registry is checked here; the filesystem
          // is not checked at all, because a check would be a sample and a directory can appear between it and the
          // move however tightly they are written - the monitor held here binds every creator that goes through
          // ArcadeDBServer, not an embedded DatabaseFactory elsewhere in this JVM or another process. A move with
          // no options fails with FileAlreadyExistsException instead, which is the filesystem answering the
          // question rather than being asked it. ATOMIC_MOVE is deliberately not set: combined with no
          // REPLACE_EXISTING its behaviour over an existing target is implementation-specific, and on POSIX
          // rename(2) would silently clobber - the exact outcome this branch exists to prevent. The move is a
          // single rename regardless, tempDir being a sibling of finalDir and so always on the same filesystem.
          if (server.existsDatabase(databaseName))
            throw new CommandExecutionException(restoreTargetAppeared(databaseName));

          try {
            Files.move(tempDir.toPath(), finalDir.toPath());
          } catch (final FileAlreadyExistsException e) {
            throw new CommandExecutionException(restoreTargetAppeared(databaseName), e);
          }
        }
      }
    } catch (final CommandExecutionException e) {
      FileUtils.deleteRecursively(tempDir);
      throw e;
    } catch (final Exception e) {
      FileUtils.deleteRecursively(tempDir);
      throw new CommandExecutionException("Error activating restored database '" + databaseName + "'", e);
    }
  }

  /**
   * What a restore that promised not to replace anything says when it finds something there anyway - from either of
   * the two registers a name can be taken on, so a caller cannot tell which one answered and does not need to.
   */
  private static String restoreTargetAppeared(final String databaseName) {
    return "Cannot activate the restored database '" + databaseName
        + "': a database by that name appeared while the restore was running";
  }

  /**
   * Drops the database a restore is about to replace. HA-aware in the same way the {@code drop
   * database} command is: on a replicated database the drop is submitted through Raft and applied on
   * every peer including this one, rather than performed locally behind the cluster's back.
   * <p>
   * A drop that is committed, but not confirmed by every server, does not stop the restore (issue #15760): the previous
   * database is gone from the cluster, and giving up here would discard the restored copy too and leave neither. It goes on
   * only once this server has applied the drop and its files are gone, since the drop would otherwise delete the files the
   * swap is about to install.
   */
  private void dropDatabaseForRestore(final String databaseName) {
    try {
      dropOpenedOrUnreadable(databaseName);
    } catch (final TransactionCommittedRemotelyException e) {
      if (databaseNameIsTaken(databaseName, databaseDirectory(databaseName)))
        throw e;
      LogManager.instance().log(this, Level.WARNING,
          "The drop of database '%s', which a restore replaces, is committed on the cluster, but not every server confirmed it. "
              + "The restore goes on", e, databaseName);
    }
  }

  /**
   * Post-restore HA hook. In HA mode, submits an install-database Raft entry with
   * {@code forceSnapshot=true} so every replica pulls the restored files. On a definite failure, drops the
   * just-restored local database so the operator can retry cleanly: see {@link #installInReplicas}.
   */
  private void replicateRestoredDatabase(final ServerDatabase restored, final String databaseName) {
    if (!(restored.getWrappedDatabaseInstance() instanceof HAReplicatedDatabase haDb))
      return;

    installInReplicas(haDb, true, restored, databaseName);
  }

  /**
   * Submits the install-database entry of a database this server has just restored or created, and undoes the local copy only
   * when the entry definitely did not commit (issue #15760).
   * <p>
   * An entry that is committed, or may still commit, makes the other servers fetch the database from this one, whose own files
   * the apply takes as the authoritative ones: dropping them would leave the cluster with no copy at all, after a restore with
   * {@code overwrite} not even the previous one. The price of keeping them is that a database whose entry never commits stays
   * on this server alone, which is what the caller is told to check.
   */
  private void installInReplicas(final HAReplicatedDatabase haDb, final boolean forceSnapshot, final ServerDatabase database,
      final String databaseName) {
    try {
      haDb.createInReplicas(forceSnapshot);
    } catch (final TransactionCommittedRemotelyException e) {
      // Committed cluster-wide: the other servers install the database from this copy, so there is nothing to undo
      LogManager.instance().log(this, Level.WARNING,
          "The installation of database '%s' on the cluster is committed, but not every server confirmed it. The copy on this "
              + "server is kept: check the database on every server", e, databaseName);
      throw e;
    } catch (final TransactionOutcomeUnknownException e) {
      final String message = "The outcome of the installation of database '" + databaseName + "' on the cluster is unknown: it may "
          + "still complete, or never. The copy on this server is kept" + (forceSnapshot ? "" : ", empty: nothing was imported")
          + ". Check the database on every server before retrying: if it stays on this server only, drop it and repeat the command";
      LogManager.instance().log(this, Level.WARNING, "%s", e, message);
      // Suppressed rather than the cause: the streamed answer of these commands shows the message of the cause in place of this one
      final TransactionOutcomeUnknownException unknown =
          new TransactionOutcomeUnknownException(message + " (" + e.getMessage() + ")");
      unknown.addSuppressed(e);
      throw unknown;
    } catch (final RuntimeException e) {
      // A definite failure: the entry did not and will not commit, so no other server will ask for this copy
      dropQuietly(database, databaseName);
      throw e;
    }
  }

  /** Best-effort compensating drop after a failed restore or import. Never masks the original failure. */
  private void dropQuietly(final ServerDatabase database, final String databaseName) {
    try {
      server.dropLocalDatabase(database.getEmbedded(), databaseName);
    } catch (final Exception inner) {
      LogManager.instance().log(this, Level.SEVERE, "Compensating drop for '%s' failed", inner, databaseName);
    }
  }

  private String databaseDirectory(final String databaseName) {
    return server.getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY) + File.separator
        + databaseName;
  }

  private static Class<?> loggerClass() throws ClassNotFoundException {
    return Class.forName("com.arcadedb.integration.importer.ConsoleLogger");
  }

  /**
   * A {@code ConsoleLogger} whose every line goes to {@code listener} instead of stdout. Built
   * reflectively because {@code arcadedb-integration} is an optional dependency of the server.
   */
  private static Object progressLogger(final ProgressListener listener) throws ReflectiveOperationException {
    final Class<?> listenerClass = Class.forName("com.arcadedb.integration.importer.ConsoleLogger$LogListener");
    final Object logListener = Proxy.newProxyInstance(listenerClass.getClassLoader(), new Class<?>[] { listenerClass },
        (proxy, method, methodArgs) -> {
          if ("onLogLine".equals(method.getName()))
            listener.onProgress((String) methodArgs[0]);
          return null;
        });
    return loggerClass().getConstructor(int.class, listenerClass).newInstance(2, logListener);
  }

  /**
   * Validates a client-supplied restore/import URL to prevent SSRF and local-file reads. Unless the
   * operator enables {@link GlobalConfiguration#SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS}, only
   * {@code http}/{@code https} URLs to non-private hosts are accepted; {@code file://} and any
   * private, loopback, link-local, site-local, multicast, wildcard or unresolvable host is rejected.
   */
  public void validateClientRestoreImportUrl(final String url) {
    if (isRestoreImportLocalUrlsAllowed())
      return;

    final URI uri;
    try {
      uri = URI.create(url.trim());
    } catch (final IllegalArgumentException e) {
      throw new RestoreImportUrlNotAllowedException("Invalid restore/import URL");
    }

    final String scheme = uri.getScheme() == null ? null : uri.getScheme().toLowerCase(Locale.ENGLISH);
    if (scheme == null)
      throw new RestoreImportUrlNotAllowedException("Restore/import URL must use the 'http' or 'https' scheme");

    if (!"http".equals(scheme) && !"https".equals(scheme))
      throw new RestoreImportUrlNotAllowedException("Restore/import URL scheme '" + scheme + "' is not allowed. Enable '"
          + GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS.getKey()
          + "' to permit local-file and non-HTTP URLs");

    final String host = uri.getHost();
    if (host == null || host.isBlank())
      throw new RestoreImportUrlNotAllowedException("Restore/import URL host is missing");

    // The fetch refuses it as well, but only once the operation has started
    try {
      SafeHttpFetcher.requireDirectConnection(uri.toString(), "Restore/import");
    } catch (final IOException | SecurityException e) {
      throw new RestoreImportUrlNotAllowedException(e.getMessage());
    }

    if (isBlockedRestoreImportHost(host))
      throw new RestoreImportUrlNotAllowedException("Restore/import from private, loopback or link-local hosts is blocked. Enable '"
          + GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS.getKey() + "' to override");
  }

  /**
   * The single source of truth for {@link GlobalConfiguration#SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS} on this server
   * instance, read from the server's own (possibly per-instance-overridden) {@link ContextConfiguration} rather than
   * the static default. {@link #validateClientRestoreImportUrl} and {@link #performRestore} must agree on this value:
   * the pre-check decides whether to accept the command at all, and the actual fetch inside {@code FullRestoreFormat}
   * decides whether to follow it, and letting them read from two different configuration sources would let one permit
   * what the other refuses on the very same server.
   */
  public boolean isRestoreImportLocalUrlsAllowed() {
    return server.getConfiguration().getValueAsBoolean(GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS);
  }

  /**
   * Returns true when {@code host} resolves to (or is) an address in a range that must not be reached
   * from a client-supplied restore/import URL. Every resolved address is checked so a hostname that
   * resolves to a mix of public and private addresses is still rejected. An unresolvable host is
   * treated as blocked.
   * <p>
   * Delegates to {@link IPAddressBlocklist#defaultReservedRanges()}, the single shared implementation also used
   * by {@code ImportSecurityValidator.isBlockedAddress} in the integration module and by {@code LOAD CSV}. A
   * previous version duplicated this logic ad-hoc; see {@code ImportSecurityValidator.isBlockedAddress} for why
   * that was the root cause of GHSA-67m7-7w7g-mpmh.
   */
  public static boolean isBlockedRestoreImportHost(final String host) {
    try {
      for (final InetAddress addr : InetAddress.getAllByName(host))
        if (RESERVED_ADDRESSES.isBlocked(addr))
          return true;
      return false;
    } catch (final UnknownHostException e) {
      return true;
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Helpers
  // ---------------------------------------------------------------------------------------------

  private static void requireDatabaseName(final String databaseName) {
    if (databaseName == null || databaseName.isEmpty())
      throw new IllegalArgumentException("Database name empty");
  }

  private HAServerPlugin requireHA() {
    final HAServerPlugin ha = server.getHA();
    if (ha == null)
      throw new OperationNotAvailableException(
          "ArcadeDB is not running with High Availability module enabled. Please add this setting at startup: -Darcadedb.ha.enabled=true");
    return ha;
  }
}
