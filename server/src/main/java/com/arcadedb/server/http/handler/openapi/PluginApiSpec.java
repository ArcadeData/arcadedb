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

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.media.Content;
import io.swagger.v3.oas.models.media.MediaType;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.responses.ApiResponse;
import io.swagger.v3.oas.models.responses.ApiResponses;

import java.math.BigDecimal;
import java.util.List;
import java.util.Set;

/**
 * Documents the routes contributed by server plugins rather than by {@code HttpServer} itself: the
 * Prometheus scrape endpoint and the Raft high-availability cluster management surface.
 * <p>
 * These operations are declared here, in the server module, and declared unconditionally. Two
 * constraints force that shape.
 * <p>
 * First, the specification has to be deterministic. Client generation runs against a live server's
 * spec, and a default server runs neither the HA plugin nor the metrics plugin. A specification that
 * only listed the routes of the currently active plugins would therefore generate clients with no
 * cluster management and no scrape endpoint at all, which is the opposite of what a complete spec is
 * for. Every operation below instead names the plugin a deployment must run for the route to answer,
 * so a client always has the method and a reader always knows the precondition.
 * <p>
 * Second, the plugins cannot declare their own. The {@code ha-raft} and {@code metrics} modules hold
 * {@code arcadedb-server} at provided scope, so the swagger model classes are absent from their
 * compile classpath. Asking a plugin to return path items would mean adding a swagger dependency to
 * both modules.
 * <p>
 * The cost is that a plugin can add a route without touching this class. Closing that gap is the
 * anti-drift work tracked separately: the natural shape is a test inside each plugin module that
 * asserts every route the module's own {@code registerAPI} declares appears in the generated
 * specification, which needs no new dependency because the assertion can compare plain path strings.
 */
public class PluginApiSpec implements OpenApiContributor {

  /**
   * The Raft high-availability cluster management and snapshot routes {@code RaftHAPlugin}
   * registers, mirrored here because that module cannot declare its own (see the class Javadoc
   * above). Verified against the plugin's actual {@code registerAPI} output by
   * {@code RaftHAPluginRegisteredRoutesMatchApiSpecTest} in the ha-raft module, and against
   * {@link #contribute} by {@code ApiSpecPathConstantsTest} (issue #4896).
   */
  public static final Set<String> HA_RAFT_PATHS = Set.of(
      "/api/v1/cluster", "/api/v1/cluster/peer", "/api/v1/cluster/peer/{peerId}",
      "/api/v1/cluster/leader", "/api/v1/cluster/stepdown", "/api/v1/cluster/leave",
      "/api/v1/cluster/verify/{database}", "/api/v1/cluster/resync/{database}",
      "/api/v1/cluster/accept-copy/{database}", "/api/v1/cluster/accept-diverged/{database}",
      "/api/v1/cluster/accept-stale-snapshot",
      "/api/v1/cluster/bootstrap-state", "/api/v1/cluster/capabilities",
      "/api/v1/cluster/security-seed",
      "/api/v1/ha/snapshot/{database}", "/api/v1/ha/snapshot/{database}/checksums");

  /**
   * The {@code "METHOD path"} of every operation {@link #HA_RAFT_PATHS} declares: the method dimension a route is
   * registered under, so a route declared {@code POST} cannot also answer {@code GET} without a test failing (issue
   * #10157). Verified against {@link #contribute} by {@code ApiSpecPathConstantsTest} and against the plugin's actual
   * {@code registerAPI} output by {@code RaftHAPluginRegisteredRoutesMatchApiSpecTest}.
   */
  public static final Set<String> HA_RAFT_OPERATIONS = Set.of(
      "GET /api/v1/cluster", "POST /api/v1/cluster/peer", "DELETE /api/v1/cluster/peer/{peerId}",
      "POST /api/v1/cluster/leader", "POST /api/v1/cluster/stepdown", "POST /api/v1/cluster/leave",
      "POST /api/v1/cluster/verify/{database}", "POST /api/v1/cluster/resync/{database}",
      "POST /api/v1/cluster/accept-copy/{database}", "POST /api/v1/cluster/accept-diverged/{database}",
      "POST /api/v1/cluster/accept-stale-snapshot",
      "POST /api/v1/cluster/bootstrap-state", "POST /api/v1/cluster/capabilities",
      "POST /api/v1/cluster/security-seed",
      "GET /api/v1/ha/snapshot/{database}", "GET /api/v1/ha/snapshot/{database}/checksums");

  /**
   * The Prometheus scrape route {@code PrometheusMetricsPlugin} registers, mirrored here for the
   * same reason as {@link #HA_RAFT_PATHS}. Verified against the plugin's actual {@code registerAPI}
   * output by {@code PrometheusMetricsPluginRegisteredRoutesMatchApiSpecTest} in the metrics module.
   */
  public static final Set<String> METRICS_PATHS = Set.of("/prometheus");

  /** The {@code "METHOD path"} of the operation {@link #METRICS_PATHS} declares (issue #10157). */
  public static final Set<String> METRICS_OPERATIONS = Set.of("GET /prometheus");

  private static final String RAFT_REQUIRED =
      "Requires RaftHAPlugin: the route is registered on every server, but answers only where high availability is configured.";
  private static final String METRICS_REQUIRED =
      "Requires PrometheusMetricsPlugin: absent unless the metrics plugin is enabled.";

  @Override
  public void contribute(final OpenAPI openAPI) {
    openAPI.getPaths().addPathItem("/prometheus", createScrapePath());
    openAPI.getPaths().addPathItem("/api/v1/cluster", createClusterStatusPath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/peer", createAddPeerPath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/peer/{peerId}", createRemovePeerPath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/leader", createTransferLeaderPath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/stepdown", createStepDownPath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/leave", createLeavePath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/verify/{database}", createVerifyPath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/resync/{database}", createResyncPath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/accept-copy/{database}", createAcceptCopyPath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/accept-diverged/{database}", createAcceptDivergedPath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/accept-stale-snapshot", createAcceptStaleSnapshotPath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/bootstrap-state", createBootstrapStatePath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/capabilities", createCapabilitiesPath());
    openAPI.getPaths().addPathItem("/api/v1/cluster/security-seed", createSecuritySeedPath());
    openAPI.getPaths().addPathItem("/api/v1/ha/snapshot/{database}", createSnapshotPath());
    openAPI.getPaths().addPathItem("/api/v1/ha/snapshot/{database}/checksums", createChecksumsPath());

    openAPI.getComponents().addSchemas("ClusterStatus", createClusterStatusSchema());
    openAPI.getComponents().addSchemas("AddPeerRequest", createAddPeerRequestSchema());
    openAPI.getComponents().addSchemas("TransferLeaderRequest", createTransferLeaderRequestSchema());
    openAPI.getComponents().addSchemas("ClusterActionResponse", createClusterActionResponseSchema());
    openAPI.getComponents().addSchemas("VerifyDatabaseResponse", createVerifyResponseSchema());
    openAPI.getComponents().addSchemas("VerifyDatabaseLocalResponse", createVerifyLocalResponseSchema());
    openAPI.getComponents().addSchemas("VerifyDatabaseClusterResponse", createVerifyClusterResponseSchema());
    openAPI.getComponents().addSchemas("VerifyDatabaseClusterResult", createVerifyClusterResultSchema());
    openAPI.getComponents().addSchemas("BootstrapStateResponse", createBootstrapStateResponseSchema());
    openAPI.getComponents().addSchemas("PeerCapabilitiesResponse", createPeerCapabilitiesResponseSchema());
    openAPI.getComponents().addSchemas("SecuritySeedRequest", createSecuritySeedRequestSchema());
    openAPI.getComponents().addSchemas("SecuritySeedResponse", createSecuritySeedResponseSchema());
  }

  private PathItem createScrapePath() {
    final Operation get = SpecBuilders.operation("scrapePrometheusMetrics", "Metrics",
        "Scrape server metrics",
        """
            Exposes the server's metrics in the Prometheus text exposition format, for a Prometheus \
            scrape_config to poll.

            Authentication can be turned off for this route with \
            arcadedb.serverMetrics.prometheus.requireAuthentication=false, which is how most scrape \
            setups run it.

            With authentication on, a caller other than the server administrator gets the series of the \
            databases and types it may access, and the series that name no database. """ + METRICS_REQUIRED);

    final ApiResponse success = new ApiResponse();
    success.setDescription("Metrics in the Prometheus text exposition format");
    final MediaType mediaType = new MediaType();
    mediaType.setSchema(SpecBuilders.string("Prometheus text exposition format"));
    success.setContent(new Content().addMediaType("text/plain", mediaType));

    final ApiResponses responses = new ApiResponses();
    responses.addApiResponse("200", success);
    responses.addApiResponse("401", SpecBuilders.errorResponse(
        "Unauthorized: returned only when the plugin requires authentication"));
    // Reachable independently of the authentication requirement: AbstractServerHttpHandler answers 403
    // whenever an Authorization header is present but carries neither a Bearer nor a well-formed Basic
    // pair, regardless of whether this route requires one.
    responses.addApiResponse("403", SpecBuilders.errorResponse("Forbidden: unsupported or malformed Authorization header"));
    responses.addApiResponse("500", SpecBuilders.errorResponse("Internal server error"));
    get.setResponses(responses);

    final PathItem pathItem = new PathItem();
    pathItem.setGet(get);
    return pathItem;
  }

  private PathItem createClusterStatusPath() {
    final Operation get = SpecBuilders.operation("getClusterStatus", "Cluster",
        "Read cluster and replication status",
        """
            Reports this server's Raft role, the current leader, and per-peer replication health \
            including match and next index, lag, and round-trip latency. Answers 503 until Raft has \
            started, because the route is registered before the Raft server comes up.

            The cluster and peer fields are server-level and readable by any authenticated user. The \
            'databases' array and the database-scoped 'alerts' are restricted to the databases the \
            caller is authorized for, so a user granted one database does not learn the others. """
            + RAFT_REQUIRED);
    get.addParametersItem(SpecBuilders.queryParam("presence",
        "When present with no value, 'true' or '1', includes the per-database x per-peer presence "
            + "matrix in the 'databasePresence' field. Restricted to the root user, because it fans a "
            + "bootstrap-state RPC out to every peer. Built only on the leader; a follower ignores it.",
        false, "boolean"));
    get.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Cluster status", "ClusterStatus"),
        "401", "403", "500", "503"));

    final PathItem pathItem = new PathItem();
    pathItem.setGet(get);
    return pathItem;
  }

  private PathItem createAddPeerPath() {
    final Operation post = SpecBuilders.operation("addClusterPeer", "Cluster",
        "Add a peer to the cluster",
        """
            Adds a peer to the Raft configuration, then seeds it with the three security documents \
            (server-users.jsonl, server-groups.json, server-api-tokens.json) that a Raft snapshot install does \
            not carry.

            A 503 means the membership change succeeded and at least one of those seeds did not commit within \
            arcadedb.ha.securitySeedRetryTimeout: the peer IS a cluster member and serves requests against its \
            own copy of the documents that failed, which are named in 'failedSeeds'. Re-POST the same peer to \
            reissue the seed - the membership change is idempotent.

            The optional 'priority' carries the peer's Raft leader-election priority, which before it could only \
            be declared in arcadedb.ha.serverList at startup: a peer added at runtime always got the default and \
            a witness admitted this way could be elected leader.

            Note the direction: this grows the cluster the SERVER SERVING THIS REQUEST belongs to, with the peer \
            named in the body. It never makes that server join another cluster, so it has to be issued against a \
            member of the target cluster. An address that resolves to the serving node's own peer id is answered \
            400 rather than accepted: it used to report the peer as added while doing nothing, because a peer \
            already in the committed configuration is an idempotent no-op. """ + RAFT_REQUIRED);
    post.setRequestBody(SpecBuilders.jsonBody("Peer to add", "AddPeerRequest", true));
    post.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Peer added and seeded", "ClusterActionResponse"),
        "400", "401", "403", "500", "503"));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createRemovePeerPath() {
    final Operation delete = SpecBuilders.operation("removeClusterPeer", "Cluster",
        "Remove a peer from the cluster",
        """
            Removes a peer from the Raft configuration. Answers 409 when the removal would break \
            quorum or the configuration is already changing, unless 'force' is set. """ + RAFT_REQUIRED);
    delete.addParametersItem(SpecBuilders.pathParam("peerId", "Peer identifier"));
    delete.addParametersItem(SpecBuilders.queryParam("force",
        "Bypasses the quorum guard and removes the peer even when it would break quorum.", false, "boolean"));
    delete.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Peer removed", "ClusterActionResponse"),
        "400", "401", "403", "409", "500"));

    final PathItem pathItem = new PathItem();
    pathItem.setDelete(delete);
    return pathItem;
  }

  private PathItem createTransferLeaderPath() {
    final Operation post = SpecBuilders.operation("transferClusterLeadership", "Cluster",
        "Transfer leadership",
        """
            Transfers Raft leadership, to the named peer when 'peerId' is given and to whichever peer \
            Raft selects otherwise. Unknown fields in the body are rejected. Only the leader can transfer \
            leadership: a server that is not the leader answers 409 naming the leader to reissue against, \
            rather than routing the request there and forcing an election nobody asked for. A named peer \
            the leader has no recent contact with is refused 503 with nothing sent: the leader is unchanged \
            and the request can be retried. """ + RAFT_REQUIRED);
    post.setRequestBody(SpecBuilders.jsonBody(
        "Transfer target", "TransferLeaderRequest", true));
    post.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Leadership transferred", "ClusterActionResponse"),
        "400", "401", "403", "409", "500", "503"));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createStepDownPath() {
    final Operation post = SpecBuilders.operation("stepDownClusterLeader", "Cluster",
        "Step down from leadership",
        """
            Asks this server to give up leadership, triggering an election. Answers 409 when this server is \
            not the leader - it has nothing to step down from, and the request must be reissued against the \
            leader the response names rather than acted on remotely. """ + RAFT_REQUIRED);
    post.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Step-down initiated", "ClusterActionResponse"),
        "400", "401", "403", "409", "500"));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createLeavePath() {
    final Operation post = SpecBuilders.operation("leaveCluster", "Cluster",
        "Leave the cluster",
        """
            Removes this server from the Raft configuration. Answers 409 when leaving would break \
            quorum, unless 'force' is set. """ + RAFT_REQUIRED);
    post.addParametersItem(SpecBuilders.queryParam("force",
        "Bypasses the quorum guard and leaves even when it would break quorum.", false, "boolean"));
    post.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Leaving the cluster", "ClusterActionResponse"),
        "400", "401", "403", "409", "500"));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createVerifyPath() {
    final Operation post = SpecBuilders.operation("verifyClusterDatabase", "Cluster",
        "Checksum a database's files for comparison across peers",
        """
            Computes a per-file checksum of one database on this server. A follower returns only its \
            own checksums; the leader additionally fans the same call out to every peer and reports a \
            cluster-wide comparison in 'result'. """ + RAFT_REQUIRED);
    post.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    post.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Per-file checksums", "VerifyDatabaseResponse"),
        "400", "401", "403", "404", "500"));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createResyncPath() {
    final Operation post = SpecBuilders.operation("resyncClusterDatabase", "Cluster",
        "Re-fetch a database from the leader",
        """
            Discards this server's copy of one database and installs a fresh snapshot from the \
            leader. Refuses to run on the leader itself. Answers 503 when no leader is currently \
            reachable. The body is ignored for an operator's resync. The leader's automatic resync of a \
            stalled replica sends its view at decision time instead (leaderTerm, observedMatchIndex, \
            leaderCommitIndex), and the server answers 409, keeping its copy, when that view no longer \
            holds: it is already in a later term, has applied up to the leader's commit index, or has \
            progressed past the observed matchIndex. """ + RAFT_REQUIRED);
    post.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    // No 404: unlike the verify handler, this handler never checks existsDatabase() - an unknown or
    // invalid name simply fails inside resyncDatabaseFromLeader, which is caught locally and reported
    // as 500.
    post.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Database resynced", "ClusterActionResponse"),
        "400", "401", "403", "409", "500", "503"));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createAcceptCopyPath() {
    final Operation post = SpecBuilders.operation("acceptClusterDatabaseCopy", "Cluster",
        "Accept the leader's unverified copy of a database",
        """
            Accepts this leader's closed copy of one database, which the last resync could not verify, as \
            the cluster's copy without the other servers' confirmation. Before reopening such a copy the \
            leader asks every peer about its own, and refuses while any peer is unanswered or holds a copy \
            that cannot be ordered (the critical unverified-closed-copy-refused alert); a peer that can \
            never answer again keeps the database closed on every node. This override removes the copy's \
            marker and logs who accepted it, at which applied index, over which refusal. The copy is not \
            reopened by this call: the next request that names the database reopens it, and every follower \
            then installs it. Root only. Answers 400 on a follower, and 404 when this server holds no \
            closed copy of the database marked unverified. The body is ignored. """ + RAFT_REQUIRED);
    post.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    post.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Copy accepted", "ClusterActionResponse"),
        "400", "401", "403", "404", "500"));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createAcceptDivergedPath() {
    final Operation post = SpecBuilders.operation("acceptClusterDivergedDatabase", "Cluster",
        "Lift a database quarantine no peer can resync",
        """
            Lifts the quarantine standing on one database, and the read floor that goes with it, accepting this \
            node's copy as it is without a resync. A quarantined database keeps the node not-ready and its Raft \
            log un-checkpointed until a resync from a peer restores it; a node that is the only voter of its \
            cluster has no peer, so a quarantine restored from disk, or raised while the cluster still had peers, \
            never lifts there, and neither does one that every voter of the cluster holds on the same database, \
            since no node then serves a copy to resync from (the no-healthy-copy-on-any-voter alert). The entry \
            the quarantine skipped is NOT replayed: if the copy is missing it, it stays missing. The change is \
            persisted and logged with who made it, at which applied index, over which cause. Root only. Answers \
            404 when no quarantine and no read floor stands on the database, and 409 on a node that is not the \
            sole voter while some voter does not report the database quarantined, where the resync is the way \
            out; nothing standing is checked first, so a node with peers and no quarantine answers 404. The body \
            is ignored. \
            """ + RAFT_REQUIRED);
    post.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    post.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Quarantine lifted", "ClusterActionResponse"),
        "400", "401", "403", "404", "409", "500"));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createAcceptStaleSnapshotPath() {
    final Operation post = SpecBuilders.operation("acceptClusterStaleSnapshot", "Cluster",
        "Lift the node-wide stale-snapshot read floor no peer can resync",
        """
            Lifts the node-wide stale-snapshot read floor, accepting this node's databases as they are without a \
            resync. The floor stands while the replication snapshot marker runs ahead of the entries this node \
            applied: the node reports not-ready and LINEARIZABLE reads are clamped until a full resync from a peer \
            fills the gap. A leader cannot resync from itself, so on a node that is the only voter of its cluster the \
            floor never lifts. The entries between the floor and the marker are NOT replayed: if a database is \
            missing them, it stays missing. The marker index is persisted as the applied position, so a restart does \
            not raise the floor again, and the change is logged with who made it, the floor and the marker index. A \
            database quarantined on its own keeps its quarantine (see accept-diverged). Root only. Answers 404 when no \
            floor stands, and 409 on a node that is not the sole voter, where the resync is the way out, or while a \
            snapshot download is running. The body is ignored. \
            """ + RAFT_REQUIRED);
    post.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Read floor lifted", "ClusterActionResponse"),
        "400", "401", "403", "404", "409", "500"));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createBootstrapStatePath() {
    final Operation post = SpecBuilders.operation("getClusterBootstrapState", "Cluster",
        "Report per-database bootstrap state",
        """
            Reports this peer's fingerprint and last transaction id for every database. Used by the \
            bootstrap leader at first cluster formation to decide which copy of each database wins. \
            A database this peer cannot read is reported with an 'error' and a last transaction id of \
            -1 rather than omitted.

            Restricted to the root user; peers satisfy this by forwarding as root with the cluster \
            token. """ + RAFT_REQUIRED);
    post.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Bootstrap state", "BootstrapStateResponse"),
        "400", "401", "403", "500"));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createCapabilitiesPath() {
    final Operation post = SpecBuilders.operation("getClusterPeerCapabilities", "Cluster",
        "Report the wire-format capabilities of this peer",
        """
            Reports the optional replication wire-format sections this node can DECODE, as short stable \
            tokens. The leader polls it on every peer of its Raft configuration and writes an optional \
            section only when every peer has advertised it, so a rolling upgrade needs no ordering by \
            hand (issue #7219).

            A node running a release without this route answers 404, and the caller reads that as 'this \
            peer can decode nothing optional' - which is why the route is safe to add and why no version \
            comparison takes part in the decision.

            Restricted to the root user; peers satisfy this by forwarding as root with the cluster \
            token. """ + RAFT_REQUIRED);
    post.setResponses(SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("Peer capabilities", "PeerCapabilitiesResponse"),
        "400", "401", "403", "500"));

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createSecuritySeedPath() {
    final Operation post = SpecBuilders.operation("seedClusterSecurityDocuments", "Cluster",
        "Have the leader replicate the cluster security documents",
        """
            Asks the Raft LEADER to submit server-users.jsonl, server-groups.json and \
            server-api-tokens.json to the cluster, and answers with the ones that did not commit.

            Two callers need it, and both are cluster-internal. A node that has just admitted a peer \
            reads the outcome here instead of running a seed of its own, so an admission is seeded once \
            rather than from two nodes under two different monitors (issue #7834). A node that came back \
            while it was still a Raft member - a rolling restart, a drain and reschedule, a pod whose \
            ordinal is in the static server list - sends the fingerprints of the documents it holds, and \
            is re-seeded only if they differ from the leader's (issue #7833); the three documents live \
            outside the database directory, so no snapshot install carries them.

            Answered 409 by a node that is not the leader, naming the one it believes leads. Answered \
            503 with the failedSeeds array when the seed ran but a document did not commit, which is the \
            same contract POST /api/v1/cluster/peer answers with.

            Restricted to the root user; peers satisfy this by forwarding as root with the cluster \
            token. """ + RAFT_REQUIRED);
    post.setRequestBody(SpecBuilders.jsonBody("What to seed, and what the caller already holds",
        "SecuritySeedRequest", false));

    final ApiResponses responses = SpecBuilders.standardResponses("200",
        SpecBuilders.jsonResponse("The seed outcome", "SecuritySeedResponse"),
        "400", "401", "403", "500");
    responses.addApiResponse("409", SpecBuilders.errorResponse(
        "This node is not the Raft leader; the answer names the one it believes leads"));
    // The partial-seed 503 carries the SAME body as the 200 - upToDate/seeded/failedSeeds - and failedSeeds is
    // the part a client acts on, so declaring a generic error here hid the one field that matters
    // (CodeRabbit on PR #7854). The other 503 this route can answer, "the seed could not be run at all", puts
    // its reason in `error`, which the schema carries as an optional property rather than a second shape.
    responses.addApiResponse("503", SpecBuilders.jsonResponse(
        "The seed ran but one or more documents did not commit (see failedSeeds), or it could not be run at all "
            + "(see error)", "SecuritySeedResponse"));
    post.setResponses(responses);

    final PathItem pathItem = new PathItem();
    pathItem.setPost(post);
    return pathItem;
  }

  private PathItem createSnapshotPath() {
    final Operation get = SpecBuilders.operation("downloadDatabaseSnapshot", "Cluster",
        "Download a database snapshot",
        """
            Streams a consistent snapshot of one database as a ZIP archive, for a follower installing \
            a fresh copy. The stream ends with a completeness manifest, advertised by a response \
            header, so a consumer can tell a complete download from one truncated at an archive entry \
            boundary. Only the root user may download a snapshot. Answers 503 when the server's \
            concurrent-snapshot limit is already reached.

            This route accepts HTTP Basic only: it is served by a handler outside the standard chain \
            and never reads a bearer token. """ + RAFT_REQUIRED);
    get.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    SpecBuilders.basicAuthOnly(get);

    final ApiResponse success = new ApiResponse();
    success.setDescription("ZIP archive of the database, ending with a completeness manifest");
    final MediaType mediaType = new MediaType();
    mediaType.setSchema(new Schema<>().type("string").format("binary"));
    success.setContent(new Content().addMediaType("application/zip", mediaType));

    final ApiResponses responses = new ApiResponses();
    responses.addApiResponse("200", success);
    responses.addApiResponse("400", SpecBuilders.errorResponse(
        "Missing or invalid database name"));
    responses.addApiResponse("401", SpecBuilders.errorResponse("Unauthorized"));
    responses.addApiResponse("403", SpecBuilders.errorResponse("Forbidden: only the root user may download a snapshot"));
    responses.addApiResponse("404", SpecBuilders.errorResponse("Database not found"));
    responses.addApiResponse("503", SpecBuilders.errorResponse(
        "Too many concurrent snapshots"));
    get.setResponses(responses);

    final PathItem pathItem = new PathItem();
    pathItem.setGet(get);
    return pathItem;
  }

  private PathItem createChecksumsPath() {
    final Operation get = SpecBuilders.operation("getDatabaseSnapshotChecksums", "Cluster",
        "Read the checksums of a snapshot's files",
        """
            Returns the per-file checksums of the database as a snapshot download would produce it, read \
            through the same point-in-time window. Only the root user may read them.

            This is an operator diagnostic: it answers "do these two nodes hold the same bytes?" without \
            transferring a database. Resync itself does not consult it - a follower that falls behind the \
            compacted Raft log always downloads the full snapshot ZIP - because a whole-file comparison is the \
            wrong granularity for an ArcadeDB database, which is usually dominated by one bucket file that any \
            single changed byte re-ships in full. Incremental resync is tracked as a page-level diff in #6115.

            This route accepts HTTP Basic only, for the same reason as the snapshot download. """
            + RAFT_REQUIRED);
    get.addParametersItem(SpecBuilders.pathParam("database", "Database name"));
    SpecBuilders.basicAuthOnly(get);
    // 400 since #6125: the database name is validated (non-empty, no separators, no '..', printable ASCII)
    // BEFORE this branch is taken, exactly as on the snapshot download route, so a malformed name is refused
    // here rather than resolving to a 404 further down. A checksum computation failure is caught locally and
    // reported as 500.
    // The body is a FLAT map of file name to checksum - SnapshotHttpHandler.putChecksums writes the map's
    // entries at top level, with no envelope - which is not the shape the /cluster/verify route answers with and
    // was declared as an un-named object here, so a generated client got an empty model (issue #7577).
    final ApiResponse checksums = new ApiResponse();
    checksums.setDescription("Per-file checksums, keyed by file name. No envelope: the map IS the body");
    final Schema<Object> checksumMap = SpecBuilders.mapOf(SpecBuilders.integer("CRC of the file's contents"),
        "File name to checksum");
    // The one key that is not a file name (issue #7956). A file that disappears between the directory listing and
    // the read - a TimeSeries sealed store dropped by retention, a component file dropped by index compaction -
    // used to take the whole answer down as a 500; it is now left out and NAMED here, so a comparison can say "this
    // answer does not cover these" instead of reading a silently short map as agreement. Absent when there are
    // none. It cannot collide with a file name because the map is keyed by File.getName(), which never contains a
    // path separator. Spelled as a literal rather than shared from SnapshotHttpHandler.UNREADABLE_FILES_KEY because
    // this module does not depend on ha-raft, exactly as the route strings above are.
    checksumMap.addProperty("/unreadableFiles", SpecBuilders.arrayOf(SpecBuilders.string("File name"),
        "Files listed in the database directory that were gone by the time this answer tried to read them, so it "
            + "does not cover them. Absent when the answer is complete."));
    checksums.setContent(new Content().addMediaType(SpecBuilders.JSON, new MediaType().schema(checksumMap)));
    get.setResponses(SpecBuilders.standardResponses("200", checksums,
        "400", "401", "403", "404", "500", "503"));

    final PathItem pathItem = new PathItem();
    pathItem.setGet(get);
    return pathItem;
  }

  private Schema<?> createClusterStatusSchema() {
    final Schema<Object> peer = SpecBuilders.object("One peer's replication health");
    peer.addProperty("id", SpecBuilders.string("Peer identifier"));
    peer.addProperty("address", SpecBuilders.string("Peer address"));
    peer.addProperty("httpAddress", SpecBuilders.string(
        "Peer HTTP endpoint as resolved by this node. Absent when it cannot be resolved."));
    peer.addProperty("httpAddressAmbiguous", SpecBuilders.bool(
        "True when the HTTP endpoint above does not identify this peer alone: two or more peers resolve to it, "
            + "which is what happens when 'http' ports are not declared in arcadedb.ha.serverList and the nodes "
            + "differ by port rather than by host. Peer-to-peer operations (snapshot resync, cluster verify) "
            + "refuse to dial such a peer. Absent when the address is unambiguous."));
    peer.addProperty("role", SpecBuilders.string("LEADER or FOLLOWER"));
    peer.addProperty("matchIndex", SpecBuilders.integer(
        "Highest log entry known replicated. Absent for the leader's own entry and until a health sample exists."));
    peer.addProperty("nextIndex", SpecBuilders.integer(
        "Next log entry to send. Absent for the leader's own entry and until a health sample exists."));
    peer.addProperty("replicationLag", SpecBuilders.integer(
        "Entries behind the leader. Absent for the leader's own entry and until a health sample exists."));
    peer.addProperty("lastContactMs", SpecBuilders.integer(
        "Milliseconds since last contact. Absent for the leader's own entry and until a health sample exists."));
    peer.addProperty("replicaStatus", SpecBuilders.string(
        "Replica health status. Absent for the leader's own entry and until a health sample exists."));
    peer.addProperty("laggingForMs", SpecBuilders.integer(
        "How long this peer has been lagging, in milliseconds. Absent for the leader's own entry and until "
            + "a health sample exists."));
    peer.addProperty("lagging", SpecBuilders.bool(
        "True when the lag exceeds the configured warning threshold. Absent for the leader's own entry and "
            + "until a health sample exists."));
    peer.addProperty("replicationRttMs", SpecBuilders.number(
        "Mean replication round-trip time. Absent when no sample exists."));
    peer.addProperty("replicationRttP99Ms", SpecBuilders.number(
        "99th percentile replication round-trip time. Absent when no sample exists."));
    peer.addProperty("capabilities", SpecBuilders.arrayOf(SpecBuilders.string("Capability token"),
        "Optional wire-format sections this peer can decode, as last observed by the answering node (issue "
            + "#7219). Every node polls its peers since issue #7549, so a follower answers for every peer too. Absent "
            + "for a peer the answering node has no fresh answer from: an absent array means 'not known', which the "
            + "leader treats exactly like 'cannot decode'."));
    peer.addProperty("version", SpecBuilders.string(
        "Server version this peer reported alongside its capabilities. Absent when the answering node has no "
            + "fresh answer from it."));
    peer.addProperty("capabilitiesUnknownReason", SpecBuilders.string("""
        Why 'capabilities' is absent for this peer, when the answering node knows why. An absent capabilities \
        array otherwise reads the same whether the peer runs a build that predates the capability route or was \
        never asked because its address identifies no single peer, and the two have nothing alike as remedies \
        (issue #7256). Written by any node since issue #7549; absent while the answering node has not finished \
        its first probe round."""));
    final Schema<String> unknownKind = SpecBuilders.string("""
        What kind of unknown 'capabilitiesUnknownReason' describes, present exactly when it is (issue #8655): \
        ROUTE_MISSING (the peer answered HTTP 404 on the capability route, so its build predates it - every node's \
        probe gets that answer, the leader's included), UNREACHABLE (the answering node got no usable answer - a \
        transport failure, a timeout, another status, or an answer naming another peer - which says nothing about \
        what another node's probe gets), ADDRESS_REFUSED (the answering node has no address it may dial for this \
        peer) or STALE (the last answer aged out with no failed probe behind it). Lets a client on a follower gate \
        on ROUTE_MISSING without matching the reason's text.""");
    unknownKind.setEnum(List.of("ROUTE_MISSING", "UNREACHABLE", "ADDRESS_REFUSED", "STALE"));
    peer.addProperty("capabilitiesUnknownKind", unknownKind);
    // Only these three are written for every peer; every other member above is conditional on a health sample,
    // on a resolvable endpoint, or on this node being the leader (issue #7578).
    peer.setRequired(List.of("id", "address", "role"));

    final Schema<Object> database = SpecBuilders.object("One database's cluster state");
    database.addProperty("name", SpecBuilders.string("Database name"));
    database.addProperty("bootstrapLastTxId", SpecBuilders.integer(
        "Last transaction id recorded at bootstrap. Absent when no baseline exists."));
    database.addProperty("bootstrapFingerprint", SpecBuilders.string(
        "Fingerprint recorded at bootstrap. Absent when no baseline exists."));
    database.addProperty("acquireStatus", SpecBuilders.string(
        "State of the last acquisition attempt. Absent when none was made."));
    database.addProperty("acquireTimestamp", SpecBuilders.integer(
        "When the last acquisition attempt ran, as epoch milliseconds. Absent when none was made."));
    database.addProperty("acquireError", SpecBuilders.string(
        "Why the last acquisition failed. Absent on success."));
    // The name is the row; everything else says so in its own description.
    database.setRequired(List.of("name"));

    final Schema<Object> schema = SpecBuilders.object("Cluster and replication status");
    schema.addProperty("implementation", SpecBuilders.string("Always 'raft'"));
    schema.addProperty("clusterName", SpecBuilders.string("Configured cluster name"));
    schema.addProperty("localPeerId", SpecBuilders.string("This server's peer identifier"));
    schema.addProperty("capabilities", SpecBuilders.arrayOf(SpecBuilders.string("Capability token"),
        "Optional wire-format sections THIS node can decode, sorted (issue #7219)"));
    schema.addProperty("raftState", SpecBuilders.string("Raft lifecycle state"));
    schema.addProperty("leaderContactElapsedMs", SpecBuilders.integer(
        "Milliseconds since this follower's Raft division last heard from its leader (an append or a heartbeat). "
            + "'raftState' can read RUNNING while the leader's appends never reach this division; this figure then "
            + "keeps growing. -1 on the leader, with no leader known, or when the division cannot be read"));
    schema.addProperty("isLeader", SpecBuilders.bool("True when this server is the leader"));
    schema.addProperty("leaderReady", SpecBuilders.bool(
        "True when the leader has finished the work that makes it safe to serve writes"));
    final Schema<String> leaderId = SpecBuilders.string("Current leader, null when unknown");
    leaderId.setNullable(true);
    schema.addProperty("leaderId", leaderId);
    final Schema<String> leaderAddress = SpecBuilders.string(
        "Leader HTTP address, null when unknown");
    leaderAddress.setNullable(true);
    schema.addProperty("leaderHttpAddress", leaderAddress);
    schema.addProperty("electionCount", SpecBuilders.integer("Elections observed since start"));
    schema.addProperty("lastElectionTime", SpecBuilders.integer(
        "Last election as epoch milliseconds"));
    schema.addProperty("uptime", SpecBuilders.integer("Milliseconds since the Raft server started"));
    // This node's OWN Raft position, written on every answer and documented nowhere until the #7578 sweep. The
    // per-peer figures above are the LEADER's view of its followers, so on a follower - the node an operator
    // polls when that node is the suspect - these three were the only lag figures available and none of them
    // appeared in the contract (issue #7136).
    schema.addProperty("localAppliedIndex", SpecBuilders.integer(
        "Last Raft index this node has applied. -1 when the division cannot be read, e.g. during an in-place "
            + "restart"));
    schema.addProperty("localCommitIndex", SpecBuilders.integer(
        "Last Raft index this node knows to be committed. -1 under the same condition"));
    // Issue #8321: on a follower the lag is measured against 'leaderCommitIndex' when that is the larger figure, so a
    // follower whose replication channel is wedged - its own commit index clamped to what it received - no longer
    // reads 0 here.
    schema.addProperty("localReplicationLag", SpecBuilders.integer(
        "Entries this node has yet to apply: 'localCommitIndex' minus 'localAppliedIndex', where on a follower "
            + "'localCommitIndex' is replaced by 'leaderCommitIndex' when the leader reported a larger one. -1 rather "
            + "than a fabricated difference whenever either side is unknown"));
    // Issue #8289: this node stuck at a stale term after a snapshot install applies everything it could
    // locally commit, so 'localReplicationLag' above can read 0 and this node looks caught up, yet it keeps
    // rejecting the leader's current-term entries and does not count toward the Raft quorum. Debounced
    // (seen on two consecutive health-monitor ticks) so a normal leader change is not reported as one.
    schema.addProperty("localStuckAtStaleTerm", SpecBuilders.bool(
        "True when this node recognizes a leader at a newer term but keeps rejecting its current-term entries "
            + "although it has applied everything it could locally commit. It does not count toward quorum while "
            + "this is true, even though 'localReplicationLag' can read 0. See the 'follower-stuck-at-stale-term' "
            + "alert for the operator-facing explanation"));
    // Issues #9013 and #8953: the replication path of a node whose Raft layer was restarted in place. raftState reads
    // RUNNING throughout, because the new division is running; these say whether the leader has been seen reaching it.
    schema.addProperty("localReplicationPathUnproven", SpecBuilders.bool(
        "True when this node's Raft layer was restarted in place and has taken no replicated entry since, and no newer "
            + "term with a known leader either. It holds back the automatic Raft-storage reformat of a node stuck at a "
            + "stale term, so with 'localStuckAtStaleTerm' it means 'restart this node by hand' rather than 'will "
            + "self-heal'. On its own it is not an incident: an idle cluster sends a restarted node no entry either"));
    schema.addProperty("localLeaderUnreachableSinceRestart", SpecBuilders.bool(
        "True when 'localReplicationPathUnproven' has held, while no leader made itself known to this node or while "
            + "'leaderCommitIndex' is past every entry this node holds, for more than twice the election timeout. The "
            + "leader's appends are not reaching this node and it does not count toward quorum. Always false on the "
            + "leader. No leader known is also what every node of a cluster without a quorum sees; the "
            + "'follower-leader-unreachable-since-restart' alert says which case applies in 'details.leaderKnown' and is "
            + "critical only when a known leader reports entries this node does not hold"));
    // Issue #9429: the in-place restart counts were reachable only through an INFO log line.
    final Schema<Object> inPlaceRestarts = SpecBuilders.object("""
        How many times this node's Raft layer has been restarted in place since the process started, by what happened \
        to its Raft storage. Both counts only grow, and both start again from 0 when the process restarts. Also \
        published as the 'arcadedb.ha.in_place_restarts.recovered' and '.reformatted' metrics.""");
    inPlaceRestarts.addProperty("recovered", SpecBuilders.integer(
        "Restarts that kept the Raft log: the health monitor's recovery of a CLOSED or EXCEPTION division, for example "
            + "after a long JVM pause"));
    inPlaceRestarts.addProperty("reformatted", SpecBuilders.integer(
        "Restarts that discarded the Raft storage, after which the node is refilled from a leader snapshot: the "
            + "divergence reformat. An increase outside a known divergence is worth investigating"));
    inPlaceRestarts.setRequired(List.of("recovered", "reformatted"));
    schema.addProperty("localInPlaceRestarts", inPlaceRestarts);
    // Issue #8342: a follower whose log stops receiving entries while the term does not change also reads
    // 'localReplicationLag' 0 and 'localStuckAtStaleTerm' false; only the leader's commit index shows the gap.
    schema.addProperty("leaderCommitIndex", SpecBuilders.integer(
        "The commit index this follower's leader last reported, learned by the health monitor over a "
            + "follower-to-leader call every arcadedb.ha.healthCheckInterval. -1 on the leader and on a follower "
            + "that has not learned one yet"));
    schema.addProperty("localStalledBehindLeader", SpecBuilders.bool(
        "True when this follower is more than arcadedb.ha.replicationLagWarning entries behind 'leaderCommitIndex' "
            + "and has applied nothing and received no log entry for the grace the leader uses to report a replica "
            + "STALLED. It does not count toward quorum while this is true, even though 'localReplicationLag' can "
            + "read 0. See the 'follower-stalled-behind-leader' alert for the operator-facing explanation"));
    schema.addProperty("peers", SpecBuilders.arrayOf(peer, "Known peers"));
    schema.addProperty("databases", SpecBuilders.arrayOf(database, "Replicated databases"));
    // Issue #10933: the shape the handler writes (it used to be declared as a map of arrays keyed by database name), and the nodes
    // are every peer this node knows, a pod that joined at runtime included
    final Schema<Object> presenceRow = SpecBuilders.object("One database of the presence matrix");
    presenceRow.addProperty("name", SpecBuilders.string("Database name"));
    presenceRow.addProperty("present", SpecBuilders.arrayOf(SpecBuilders.string("Peer identifier"),
        "Reachable nodes that hold the database"));
    presenceRow.addProperty("missing", SpecBuilders.arrayOf(SpecBuilders.string("Peer identifier"),
        "Reachable nodes that do not hold it. An unreachable node is in neither list"));
    final Schema<Object> presence = SpecBuilders.object(
        "Which node holds which database. Present only when this server is the leader and the request set '?presence=true'.");
    presence.addProperty("nodes", SpecBuilders.arrayOf(SpecBuilders.string("Peer identifier"),
        "Every peer this node knows: the server list reconciled with the live Raft configuration, so a peer that joined at "
            + "runtime is one of them"));
    presence.addProperty("unreachable", SpecBuilders.arrayOf(SpecBuilders.string("Peer identifier"),
        "Nodes of 'nodes' that did not answer, left out of the present/missing accounting so a transient failure is not read "
            + "as a missing database"));
    presence.addProperty("notInConfiguration", SpecBuilders.arrayOf(SpecBuilders.string("Peer identifier"),
        "Declared nodes the live Raft configuration does not hold: the leader does not replicate to them, so a database "
            + "they lack is not a replication gap"));
    presence.addProperty("databases", SpecBuilders.arrayOf(presenceRow, "One row per database held by any reachable node"));
    schema.addProperty("databasePresence", presence);
    schema.addProperty("alerts", SpecBuilders.arrayOf(alertSchema(),
        "Conditions worth an operator's attention. Empty when the cluster is healthy: an absent array is not a "
            + "state this endpoint produces"));
    // Emitted by GetClusterHandler on every answer and documented nowhere, which is the same defect as an
    // undeclared 'required' entry pointing the other way: a client generated from this contract could not read
    // the one field that says whether THIS node is serving traffic (issue #7577 sweep).
    schema.addProperty("localResync", localResyncSchema());
    // The two remaining readiness inputs, plus the liveness one. #7136 wrote the invariant into localResync's
    // description and delivered it for the resync inputs; these three were still reported nowhere, so a node
    // whose state machine had halted - or whose log writer had failed - read green here while '/api/v1/ready'
    // was pinned at 503 (issue #7872). Nullable objects rather than booleans, because what an operator does
    // next is decided by the index and the reason, not by the fact that something is wrong.
    schema.addProperty("criticalHalt", criticalHaltSchema());
    schema.addProperty("raftLogFailure", raftLogFailureSchema());
    schema.addProperty("crashLoopEscalated", SpecBuilders.bool("""
        True once the health monitor has given up restarting this node's HA layer (issue #7622), including an \
        escalation a previous run of this node recorded next to its Raft storage. The liveness counterpart of the \
        two above: an escalation raised in this process makes '/api/v1/health' answer unhealthy, once, so the \
        process is restarted a single time; an inherited one does not (issue #7736)."""));
    // The #7519 bootstrap install window, the readiness input #7872 still left unpublished (issue #8044).
    schema.addProperty("bootstrapInstalls", bootstrapInstallsSchema());
    // The two readiness inputs still unpublished after #8044: the third arm of the same bootstrap window (issue
    // #8408) and the security-convergence gate (issue #8555). With these, every source of a 503 is in this document.
    schema.addProperty("bootstrapDeciding", bootstrapDecidingSchema());
    schema.addProperty("securityConvergence", securityConvergenceSchema());
    // 'databasePresence' is written only by a leader answering '?presence=true'; everything else above is on
    // every answer, with 'leaderId', 'leaderHttpAddress', 'criticalHalt' and 'raftLogFailure' carrying an
    // explicit null rather than going absent (issues #7578, #7872).
    schema.setRequired(List.of("implementation", "clusterName", "localPeerId", "capabilities", "raftState",
        "leaderContactElapsedMs", "isLeader", "leaderReady", "leaderId", "leaderHttpAddress", "electionCount", "lastElectionTime",
        "uptime", "localAppliedIndex", "localCommitIndex", "localReplicationLag", "localStuckAtStaleTerm",
        "localReplicationPathUnproven", "localLeaderUnreachableSinceRestart", "localInPlaceRestarts",
        "leaderCommitIndex", "localStalledBehindLeader", "peers",
        "databases", "localResync", "criticalHalt", "raftLogFailure", "crashLoopEscalated", "bootstrapInstalls",
        "bootstrapDeciding", "securityConvergence", "alerts"));
    return schema;
  }

  /**
   * The databases this node is installing from the leader's first-formation bootstrap snapshot (issue #8044). The
   * #7519 readiness gate answers 503 while one of them replaces a copy this node holds, and its body points at this
   * document, which until this member said nothing about it.
   */
  private Schema<?> bootstrapInstallsSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        The databases this node is installing from the leader's first-formation bootstrap snapshot. Present on \
        every answer. While an install replaces a copy this node already holds, '/api/v1/ready' answers 503: that \
        copy is the one the cluster's committed baseline decided against. Not a resync, so 'localResync' does not \
        reflect it; the 'bootstrap-install-in-progress' alert does.""");
    schema.addProperty("inProgress", SpecBuilders.bool("True while at least one bootstrap install is running"));
    schema.addProperty("count", SpecBuilders.integer(
        "How many databases are being installed, before the authorization filter below"));
    schema.addProperty("databases", SpecBuilders.arrayOf(SpecBuilders.string("Database name"),
        "The databases being installed, reduced to the ones the caller is authorized on"));
    // Built as one chained expression by GetClusterHandler.buildBootstrapInstalls, so it is present whole.
    schema.setRequired(List.of("inProgress", "count", "databases"));
    return schema;
  }

  /**
   * The databases a first-formation bootstrap pass is still deciding on here (issue #8408): the start of the window
   * {@link #bootstrapInstallsSchema()} covers the middle of.
   */
  private Schema<?> bootstrapDecidingSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        The databases a first-formation bootstrap pass is still deciding on for this node. Present on every answer. \
        The pass reaches a node with its probe long before the committed baseline reaches it, and until then the copy on \
        disk may be the one the pass decides against, so '/api/v1/ready' answers 503. Normally well under a second. \
        Not a resync, so 'localResync' does not reflect it; the 'bootstrap-deciding-databases' alert does.""");
    schema.addProperty("inProgress", SpecBuilders.bool("True while at least one database is being decided on"));
    schema.addProperty("count", SpecBuilders.integer(
        "How many databases are being decided on, before the authorization filter below"));
    schema.addProperty("databases", SpecBuilders.arrayOf(SpecBuilders.string("Database name"),
        "The databases being decided on, reduced to the ones the caller is authorized on"));
    // Built as one chained expression by GetClusterHandler.buildBootstrapDeciding, so it is present whole.
    schema.setRequired(List.of("inProgress", "count", "databases"));
    return schema;
  }

  /**
   * The security-convergence readiness gate of this node (issue #8555): the fifth source of a 503 from
   * '/api/v1/ready', published like the four before it.
   */
  private Schema<?> securityConvergenceSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        What the security-convergence readiness gate sees on this node. Present on every answer. The three security \
        documents (users, groups, API tokens) do not travel in the Raft snapshot and reach a new peer only through the \
        admission seed, so a member that is caught up can still hold none of the cluster's copies. While 'held', \
        '/api/v1/ready' answers 503 until the leader confirms them. The wait is bounded by \
        arcadedb.ha.securityConvergenceReadinessTimeout: past it the node reports READY while enforcing its own copies \
        ('gaveUp'). Not a resync, so 'localResync' does not reflect it; the 'security-documents-unconverged' alert does. \
        Reading this document counts as observing the node: it evaluates the same shared window as the readiness probe, \
        so the first read that finds the node otherwise ready opens the window, exactly as a probe would.""");
    schema.addProperty("held", SpecBuilders.bool("True while '/api/v1/ready' is answering 503 because of this gate"));
    schema.addProperty("unconvergedDocuments", SpecBuilders.arrayOf(SpecBuilders.string("Security document"),
        "The documents the cluster has not confirmed on this node, in the order users, groups, API tokens. Empty when "
            + "converged or when the gate does not apply (no HA layer, or readiness that does not require HA)"));
    schema.addProperty("armed", SpecBuilders.bool("""
        True for a runtime joiner (a node added to a running cluster), false for a statically configured member held \
        after a snapshot install"""));
    schema.addProperty("sinceIndex", SpecBuilders.integer(
        "The Raft log index of the join or of the snapshot install the window is keyed by, 0 when there is none"));
    schema.addProperty("windowOpenedAt", SpecBuilders.integer(
        "When the current window opened, as epoch milliseconds, 0 while none is open"));
    schema.addProperty("gaveUp", SpecBuilders.bool("""
        True once the window expired unconverged: the node is READY and serving traffic while enforcing its own copies \
        of the documents, which may hold a user dropped, a group narrowed or a token revoked while it was away"""));
    schema.addProperty("skippedBecauseLeading", SpecBuilders.bool("""
        True while this node leads: nobody can confirm a leader's documents, so it is not held for them. It is held again \
        with a full window if it steps down while still unconfirmed"""));
    // Built as one chained expression by GetClusterHandler.buildSecurityConvergence, so it is present whole.
    schema.setRequired(List.of("held", "unconvergedDocuments", "armed", "sinceIndex", "windowOpenedAt", "gaveUp",
        "skippedBecauseLeading"));
    return schema;
  }

  /**
   * The critical error that halted this node's replication state machine, or null (issue #7872).
   * <p>
   * Terminal and not recoverable in place: the halt trips an asynchronous server stop, and the recovery is that
   * restart. It is published because that stop can fail, leaving a process up and answering HTTP with a state
   * machine that applies nothing.
   */
  private Schema<?> criticalHaltSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        Why this node's replication state machine halted, or null while it is applying entries. Present on every \
        answer. A non-null value means this node's databases are frozen at 'index' and will not advance again in \
        this process: restart it.""");
    schema.addProperty("index", SpecBuilders.integer(
        "The Raft index being applied when the halt tripped, or -1 when the entry carried none"));
    schema.addProperty("reason", SpecBuilders.string(
        "One line naming what could not be applied. 'unknown Raft log entry type' means a newer peer is writing a "
            + "format this build cannot read, and the answer is to upgrade this node; anything else is a bug. Raw "
            + "exception text, so it is shown to the root user only: another caller reads a placeholder here while "
            + "still getting 'index' and 'timestamp'"));
    schema.addProperty("timestamp", SpecBuilders.integer("When it tripped, as epoch milliseconds"));
    schema.setNullable(true);
    // Recorded in one step, so a halt that is reported is reported whole.
    schema.setRequired(List.of("index", "reason", "timestamp"));
    return schema;
  }

  /**
   * The persistent Raft log-write failure that has wedged this node, or null (issue #7872, publishing the #7037
   * signal that issue #7118 already gates readiness on).
   */
  private Schema<?> raftLogFailureSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        The persistent Raft log-write failure wedging this node, or null while the log writer is healthy. Present \
        on every answer. A non-null value means Ratis is rejecting every append, so the node can neither catch up \
        nor become caught up; the usual cause is a full Raft storage volume, and it clears by itself once the \
        health monitor restarts the writer in place.""");
    schema.addProperty("index", SpecBuilders.integer(
        "The Raft index of the entry whose write failed, or -1 when the failure was on a log segment"));
    schema.addProperty("cause", SpecBuilders.string(
        "The failure Ratis reported, as its own text, which routinely names the Raft storage path - so it is shown "
            + "to the root user only: another caller reads a placeholder here while still getting 'index' and "
            + "'timestamp'"));
    schema.addProperty("timestamp", SpecBuilders.integer("When it was first reported, as epoch milliseconds"));
    schema.setNullable(true);
    // Recorded in one step, so a failure that is reported is reported whole.
    schema.setRequired(List.of("index", "cause", "timestamp"));
    return schema;
  }

  /**
   * One cluster alert. Was {@code SpecBuilders.object("One cluster alert")} - a bare object, so the whole
   * operator-facing payload of this endpoint was unreachable through typed access (issue #7577).
   * <p>
   * The severity vocabulary is written out here rather than read from {@code ClusterAlerts.SEVERITY_*}, for the
   * same reason {@link #HA_RAFT_PATHS} is written out: the {@code ha-raft} module depends on {@code server} and
   * not the other way round. {@code RaftHAPluginAlertSchemaMatchesClusterAlertsTest}, over in that module where
   * both are visible, is what keeps the two the same set.
   */
  private Schema<?> alertSchema() {
    final Schema<String> severity = SpecBuilders.string("""
        How urgent the condition is. 'critical' means this node or the cluster is not serving correctly right \
        now, 'warning' that it will not keep serving correctly, 'info' that a declared configuration and the \
        live one differ without consequence yet.""");
    severity.setEnum(List.of("info", "warning", "critical"));

    final Schema<Object> alert = SpecBuilders.object("One cluster alert");
    alert.addProperty("id", SpecBuilders.string("""
        Stable identifier of the condition, e.g. 'lagging-followers' or 'local-resync-in-progress'. Key a \
        monitoring rule on this rather than on 'title', which is prose and may be reworded."""));
    alert.addProperty("severity", severity);
    alert.addProperty("title", SpecBuilders.string("One line naming the condition, for a dashboard row"));
    alert.addProperty("message", SpecBuilders.string("What is wrong, in full sentences"));
    alert.addProperty("recommendation", SpecBuilders.string("What an operator should do about it"));
    alert.addProperty("details", SpecBuilders.freeFormObject("""
        The condition's own data - the peers involved, the databases behind, the lag figures. An open map \
        because each 'id' carries its own keys; read it against the 'id', not blind."""));
    // Every alert is built as one chained expression, so an alert that exists exists whole.
    alert.setRequired(List.of("id", "severity", "title", "message", "recommendation", "details"));
    return alert;
  }

  /**
   * This node's own resync / WAL-gap quarantine state (issue #7136). The invariant it exists to expose is that
   * anything making {@code /api/v1/ready} answer 503 is visible in this document, so a client watching a rolling
   * restart reads the document rather than polling the probe.
   * <p>
   * This member carries the resync inputs of that invariant, which is all #7136 delivered. The two terminal ones
   * are {@code criticalHalt} and {@code raftLogFailure} (issue #7872): a node in either state has
   * {@code inProgress: false} here and is still pinned at 503, so a rule keyed on this member alone reads it as
   * healthy and waits forever.
   */
  private Schema<?> localResyncSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        This node's resync state. Present on every answer. The database names it carries are reduced to the \
        ones the caller is authorized on, so a caller scoped to one database cannot learn another tenant's \
        database name from a status poll.""");
    schema.addProperty("inProgress", SpecBuilders.bool("""
        True while a resync is holding this node out of the ready set. NOT the whole answer '/api/v1/ready' \
        gives: a node halted by a critical error or wedged by a log-write failure has this false and answers 503 \
        anyway, so read it together with 'criticalHalt' and 'raftLogFailure' (issue #7872), and \
        'bootstrapInstalls' (issue #8044)."""));
    schema.addProperty("snapshotDownloadQueued", SpecBuilders.bool("A snapshot install is waiting to start"));
    schema.addProperty("snapshotDownloadInProgress", SpecBuilders.bool("A snapshot is being installed now"));
    schema.addProperty("divergedDatabases", SpecBuilders.arrayOf(SpecBuilders.string("Database name"),
        "Databases this node quarantined and does not serve until a copy from the cluster replaces them, for the cause "
            + "'divergenceCauses' names: a WAL divergence from the leader, or a local copy found incomplete or unsafe"));
    final Schema<String> cause = SpecBuilders.string("""
        Why this database was quarantined. 'WAL_VERSION_GAP' means an intermediate transaction never reached \
        this node; 'UNDECODABLE_LOG_ENTRY' a corrupt local log segment or an entry written by a newer node, \
        which is not a replication fault; 'APPLY_ERROR' an unexpected error while applying a committed entry; \
        'SNAPSHOT_INSTALL_INCOMPLETE' an install that did not reach the snapshot's index; \
        'UNPUBLISHED_SCHEMA_CHANGE' a schema change or compaction this node ran locally whose replication was \
        refused or could not be published, so no other node holds it; 'LOCAL_RECOVERY_INCOMPLETE' a crash \
        recovery of this node's own copy that did not replay every transaction; 'UNAVAILABLE_UNIQUE_INDEX' a \
        unique index of this node's own copy that could not be loaded, so its constraint is not enforced here; \
        'EMPTY_DICTIONARY' a schema dictionary of this node's own copy that a power loss emptied, so property \
        names are lost.""");
    cause.setEnum(List.of("WAL_VERSION_GAP", "UNDECODABLE_LOG_ENTRY", "APPLY_ERROR", "SNAPSHOT_INSTALL_INCOMPLETE",
        "UNPUBLISHED_SCHEMA_CHANGE", "LOCAL_RECOVERY_INCOMPLETE", "UNAVAILABLE_UNIQUE_INDEX", "EMPTY_DICTIONARY"));
    // Declared since issue #7741 added it to the response. The vocabulary is written out here rather than read
    // from DivergenceCause for the same reason the alert severities are - this module cannot see ha-raft - and
    // ClusterStatusSchemaMatchesTheHandlerTest over there is what keeps the two the same set.
    schema.addProperty("divergenceCauses", SpecBuilders.mapOf(cause,
        "Why each quarantined database was quarantined, keyed by database name. Same keys as 'divergedDatabases'"));
    schema.addProperty("snapshotAppliedFloor", SpecBuilders.integer(
        "Raft index the last installed snapshot brought this node to"));
    schema.addProperty("databaseAppliedFloors", SpecBuilders.mapOf(
        SpecBuilders.integer("Raft index this database has been brought to"),
        "Per-database applied floor, keyed by database name"));
    // Built as one chained expression by GetClusterHandler.buildLocalResync, so it is present whole.
    schema.setRequired(List.of("inProgress", "snapshotDownloadQueued", "snapshotDownloadInProgress",
        "divergedDatabases", "divergenceCauses", "snapshotAppliedFloor", "databaseAppliedFloors"));
    return schema;
  }

  private Schema<?> createAddPeerRequestSchema() {
    final Schema<Object> schema = SpecBuilders.object("Peer to add");
    schema.addProperty("peerId", SpecBuilders.string("Peer identifier"));
    schema.addProperty("address", SpecBuilders.string("Peer address"));
    schema.addProperty("name", SpecBuilders.string("Optional display name"));
    final Schema<Number> priority = SpecBuilders.integer(
        "Raft leader-election priority, a non-negative integer. Defaults to 0, which is Ratis's own default and "
            + "leaves the peer as electable as every other peer on a cluster where nobody names a priority. Once ANY "
            + "peer carries a positive priority the priority-0 ones become witnesses that are never elected and are "
            + "skipped as step-down targets, so 0 is how a witness is declared and a higher value how a preferred "
            + "leader is. A fractional value or one that does not fit in a 32-bit integer is refused rather than "
            + "rounded, because the value it would round to declares a witness. The same field the 'priority' of an "
            + "arcadedb.ha.serverList entry sets.");
    // The three facets exist so a generated client refuses what the handler refuses, instead of sending it and
    // reading a 400: PostAddPeerHandler.readPriority takes an explicit null as "not stated" and rejects a
    // negative value by name. A schema declaring only 'integer' would have done the opposite on both counts -
    // rejected a null it accepts, and passed a negative one it does not (issue #7523).
    priority.setNullable(true);
    priority.setDefault(0);
    priority.setMinimum(BigDecimal.ZERO);
    schema.addProperty("priority", priority);
    schema.setRequired(List.of("peerId", "address"));
    return schema;
  }

  private Schema<?> createTransferLeaderRequestSchema() {
    final Schema<Object> schema = SpecBuilders.object(
        "Transfer target. Send an empty object to let Raft choose. Unknown fields are rejected.");
    schema.addProperty("peerId", SpecBuilders.string(
        "Peer to make leader. Raft chooses when omitted."));
    schema.addProperty("timeoutMs", SpecBuilders.integer(
        "How long to wait for the transfer to complete, in milliseconds. Defaults to 30000."));
    return schema;
  }

  private Schema<?> createClusterActionResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("Outcome of a cluster management action");
    schema.addProperty("result", SpecBuilders.string("Human-readable outcome"));
    schema.addProperty("leaderId", SpecBuilders.string(
        "Leader after the action. Present on leadership transfer."));
    schema.addProperty("database", SpecBuilders.string(
        "Database the action applied to. Present on resync, accept-copy and accept-diverged."));
    schema.addProperty("localServer", SpecBuilders.string(
        "Server that performed the action. Present on resync, accept-copy, accept-diverged and accept-stale-snapshot."));
    schema.addProperty("appliedIndex", SpecBuilders.integer(
        "Last Raft index applied to the accepted copy, or -1 when none is recorded. Present on accept-copy and "
            + "accept-diverged. On accept-stale-snapshot, the applied position now recorded for the node."));
    schema.addProperty("overriddenRefusal", SpecBuilders.string(
        "Why the leader had refused to reopen the copy, when a refusal was standing. Present on accept-copy."));
    schema.addProperty("divergenceCause", SpecBuilders.string(
        "Why the lifted quarantine had been raised (WAL_VERSION_GAP, UNDECODABLE_LOG_ENTRY, APPLY_ERROR, "
            + "SNAPSHOT_INSTALL_INCOMPLETE, UNPUBLISHED_SCHEMA_CHANGE, LOCAL_RECOVERY_INCOMPLETE, UNAVAILABLE_UNIQUE_INDEX, EMPTY_DICTIONARY), when one "
            + "stood. Present on accept-diverged."));
    schema.addProperty("readFloor", SpecBuilders.integer(
        "The read floor that was lifted with the quarantine, when one stood. Present on accept-diverged, and on "
            + "accept-stale-snapshot as the node-wide floor that was lifted."));
    schema.addProperty("snapshotIndex", SpecBuilders.integer(
        "The snapshot marker index the node-wide read floor was short of, or -1 when no marker was on disk. Present on "
            + "accept-stale-snapshot."));
    // 'result' is the one member every one of these routes writes; the others say in their own
    // descriptions which action produces them (issue #7578).
    schema.setRequired(List.of("result"));
    return schema;
  }

  /**
   * The two shapes {@code PostVerifyDatabaseHandler} answers with, as a {@code oneOf} rather than as one object
   * whose every member is conditional.
   * <p>
   * A follower - or a leader answering a request another peer already forwarded - reports only its own
   * checksums; a leader answering a first-hand request fans out and returns only {@code result}. Declared as
   * one object, the two shapes share no member at all, so the schema could say nothing about what it always
   * sends and a client had to probe for keys. Split, each branch says exactly what it carries (issues #7577,
   * #7578).
   */
  private Schema<?> createVerifyResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        Per-file checksums of one database, in one of two shapes. A follower - and a leader answering a request \
        a peer already forwarded - answers the local shape, carrying only its own checksums. A leader answering \
        a first-hand request fans out to every peer and answers the cluster shape, carrying only 'result'. The \
        two share no member, so read 'result' to tell them apart.""");
    schema.setType(null);
    schema.setOneOf(List.of(SpecBuilders.ref("VerifyDatabaseLocalResponse"),
        SpecBuilders.ref("VerifyDatabaseClusterResponse")));
    return schema;
  }

  private Schema<?> createVerifyLocalResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("""
        One node's own checksums, for the leader to compare against. Answered by a follower, and by a leader \
        whose request carried the already-forwarded marker.""");
    schema.addProperty("localChecksums", SpecBuilders.mapOf(SpecBuilders.integer("CRC of the file's contents"),
        "File name to checksum map, for a quick cross-peer comparison"));
    schema.addProperty("files", SpecBuilders.arrayOf(verifiedFileSchema(), "Files with size and category"));
    schema.addProperty("localServer", SpecBuilders.string("Server the checksums were taken on"));
    schema.addProperty("sealedStoresIncluded", SpecBuilders.bool("""
        True when this build checksums the TimeSeries sealed stores as well (issue #7338). A peer on an older \
        build omits the flag, and the leader then leaves its sealed files out of the comparison rather than \
        reporting every one of them MISSING - a rolling upgrade must not make the divergence detector cry \
        divergence over a file the other side was never asked to checksum. Stays true even when \
        'sealedStoresComplete' is false: "my build checksums them" and "this answer covers them" are different \
        statements."""));
    schema.addProperty("sealedStoresComplete", SpecBuilders.bool("""
        Present and false when this answer did NOT cover every sealed store - an unreadable file, or a \
        compaction pause the node could not take. Absent when coverage was complete."""));
    schema.setRequired(List.of("localChecksums", "files", "localServer", "sealedStoresIncluded"));
    return schema;
  }

  private Schema<?> createVerifyClusterResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object(
        "A leader's cluster-wide comparison, fanned out to every peer");
    schema.addProperty("result", SpecBuilders.ref("VerifyDatabaseClusterResult"));
    schema.setRequired(List.of("result"));
    return schema;
  }

  /** One file of a verified database. */
  private Schema<?> verifiedFileSchema() {
    final Schema<Object> file = SpecBuilders.object("One database file");
    file.addProperty("name", SpecBuilders.string("File name"));
    file.addProperty("checksum", SpecBuilders.integer("CRC of the file's contents"));
    file.addProperty("size", SpecBuilders.integer("File size in bytes"));
    file.addProperty("type", SpecBuilders.string("File category"));
    file.setRequired(List.of("name", "checksum", "size", "type"));
    return file;
  }

  private Schema<?> createVerifyClusterResultSchema() {
    final Schema<Object> mismatch = SpecBuilders.object(
        "One file whose checksum differs between the leader and a peer");
    mismatch.addProperty("file", SpecBuilders.string("File name"));
    mismatch.addProperty("type", SpecBuilders.string("File category"));
    mismatch.addProperty("localChecksum", SpecBuilders.integer("Leader's CRC for the file"));
    mismatch.addProperty("remoteChecksum", SpecBuilders.string(
        "Peer's CRC for the file, or 'MISSING' when the peer does not have it"));
    mismatch.setRequired(List.of("file", "type", "localChecksum", "remoteChecksum"));

    final Schema<Object> peerResult = SpecBuilders.object(
        "One peer's comparison against the leader's checksums");
    peerResult.addProperty("peerId", SpecBuilders.string("Peer identifier"));
    peerResult.addProperty("httpAddress", SpecBuilders.string("Peer HTTP address"));
    peerResult.addProperty("status", SpecBuilders.string("CONSISTENT, INCONSISTENT, or ERROR"));
    peerResult.addProperty("matchingFiles", SpecBuilders.integer(
        "Files whose checksum matches. Absent when the peer could not be queried."));
    peerResult.addProperty("mismatchedFiles", SpecBuilders.integer(
        "Files whose checksum differs. Absent when the peer could not be queried."));
    peerResult.addProperty("mismatches", SpecBuilders.arrayOf(mismatch,
        "Present only when mismatchedFiles is greater than zero"));
    peerResult.addProperty("error", SpecBuilders.string(
        "Why the peer could not be queried or compared. Absent on a completed comparison."));
    // The three identifying members are on every row; the counters and the mismatch list say in their own
    // descriptions when they are not (issue #7578).
    peerResult.setRequired(List.of("peerId", "httpAddress", "status"));

    final Schema<Object> result = SpecBuilders.object(
        "Leader-only cluster-wide comparison, fanned out to every peer");
    result.addProperty("database", SpecBuilders.string("Database name"));
    result.addProperty("files", SpecBuilders.arrayOf(verifiedFileSchema(),
        "The leader's files with size and category"));
    result.addProperty("localServer", SpecBuilders.string("Leader server name"));
    result.addProperty("localPeerId", SpecBuilders.string("Leader's peer identifier"));
    result.addProperty("localChecksums", SpecBuilders.mapOf(SpecBuilders.integer("CRC of the file's contents"),
        "Leader's file name to checksum map"));
    result.addProperty("peers", SpecBuilders.arrayOf(peerResult, "Every other peer's comparison result"));
    result.addProperty("overallStatus", SpecBuilders.string(
        "ALL_CONSISTENT when every peer was compared and agreed, INCONSISTENCY_DETECTED when a compared peer "
            + "differs, VERIFICATION_INCOMPLETE when nothing diverged but at least one peer could not be verified"));
    result.addProperty("incompleteSealedStores", SpecBuilders.bool("""
        Present and true when the LEADER's own answer was short of a sealed store, so no peer comparison can be \
        complete: the leader compares its own keys. Absent when its coverage was complete."""));
    result.setRequired(List.of("database", "files", "localServer", "localPeerId", "localChecksums", "peers",
        "overallStatus"));
    return result;
  }

  private Schema<?> createBootstrapStateResponseSchema() {
    final Schema<Object> database = SpecBuilders.object("One database's bootstrap state");
    database.addProperty("name", SpecBuilders.string("Database name"));
    database.addProperty("fingerprint", SpecBuilders.string(
        "Content fingerprint, empty when the database could not be read"));
    database.addProperty("lastTxId", SpecBuilders.integer(
        "Last transaction id, -1 when the database could not be read"));
    database.addProperty("error", SpecBuilders.string(
        "Why the database could not be read. Absent on success."));
    // A database that could not be read still reports a name, an empty fingerprint and -1, so the three are
    // written whatever happened (issue #7578).
    database.setRequired(List.of("name", "fingerprint", "lastTxId"));

    final Schema<Object> schema = SpecBuilders.object("Per-database bootstrap state of one peer");
    schema.addProperty("databases", SpecBuilders.arrayOf(database,
        "Databases on this peer. Empty when it holds none"));
    schema.addProperty("peerId", SpecBuilders.string("Peer that reported the state"));
    schema.setRequired(List.of("databases", "peerId"));
    return schema;
  }

  private Schema<?> createSecuritySeedRequestSchema() {
    final Schema<Object> schema = SpecBuilders.object("What the caller wants seeded, and what it already holds");
    schema.addProperty("reason", SpecBuilders.string(
        "Why the seed was asked for, for the leader's log line. Optional."));
    schema.addProperty("catchUp", SpecBuilders.bool(
        "True when the caller is a node repairing ITSELF after coming back, false (or absent) for a node "
            + "reporting on an admission it performed. What it changes is REUSE: a catch-up is never answered "
            + "by a seed that completed for somebody else, while an admission may be, since its request "
            + "follows the membership change that already seeded for it. A catch-up can still complete "
            + "without anything being submitted - that is what the fingerprint comparison is for, and it "
            + "answers upToDate before any seeder is asked."));
    schema.addProperty("fingerprints", createSecuritySeedFingerprintsSchema());
    schema.addProperty("admittedPeerId", SpecBuilders.string(
        "The Raft id of the peer an admission request reports on, sent together with declaredHttpAddress when the "
            + "admission declared that peer's HTTP port (issue #8689). Ignored on a catch-up."));
    schema.addProperty("declaredHttpAddress", SpecBuilders.string(
        "The host:port the admission declared for the admitted peer's HTTP listener. The leader records it for a "
            + "peer of its committed configuration - never over an address its own server list declared - and then "
            + "answers with a seed that started after the record, so the capability probe the seed waits on dials "
            + "the declared listener rather than a derived one. Must be sent together with admittedPeerId."));
    return schema;
  }

  private Schema<?> createSecuritySeedFingerprintsSchema() {
    final Schema<Object> schema = SpecBuilders.object(
        "The caller's own document digests. When all three match the leader's, nothing is submitted and the "
            + "answer is upToDate. Omit them to have every document seeded, which is what an admission does - "
            + "the admitting node does not hold the joining peer's copies.");
    schema.addProperty("users", SpecBuilders.string("Digest of server-users.jsonl as the caller holds it"));
    schema.addProperty("groups", SpecBuilders.string("Digest of server-groups.json as the caller holds it"));
    schema.addProperty("apiTokens", SpecBuilders.string("Digest of server-api-tokens.json as the caller holds it"));
    return schema;
  }

  private Schema<?> createSecuritySeedResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("What the leader did about the request");
    schema.addProperty("upToDate", SpecBuilders.bool(
        "True when the caller's fingerprints already matched the leader's and nothing was submitted"));
    schema.addProperty("seeded", SpecBuilders.bool("True when the documents were submitted to the cluster"));
    schema.addProperty("failedSeeds", SpecBuilders.arrayOf(SpecBuilders.string("Document name"),
        "The documents that did not commit, empty when all of them did"));
    schema.addProperty("error", SpecBuilders.string(
        "Why the seed could not be run or its outcome could not be read. Present only on the 503 that carries "
            + "no failedSeeds, since in that case which documents failed is exactly what is not known."));
    // failedSeeds is not required: the "could not be run at all" 503 names the reason in `error` instead, and
    // claiming an empty list there would tell a client that nothing failed.
    schema.setRequired(List.of("seeded"));
    return schema;
  }

  private Schema<?> createPeerCapabilitiesResponseSchema() {
    final Schema<Object> schema = SpecBuilders.object("The wire-format sections one peer can decode");
    schema.addProperty("peerId", SpecBuilders.string(
        "Peer that answered. A caller must check this against the peer it meant to ask: on a cluster that "
            + "declares no explicit 'http' ports several peers can resolve to one address."));
    schema.addProperty("version", SpecBuilders.string("Server version of the answering peer, for operators; "
        + "nothing decides on it"));
    schema.addProperty("capabilities", SpecBuilders.arrayOf(SpecBuilders.string("Capability token"),
        "Capability tokens this peer can decode, sorted. Empty when it can decode none, never absent"));
    schema.setRequired(List.of("peerId", "version", "capabilities"));
    return schema;
  }
}
