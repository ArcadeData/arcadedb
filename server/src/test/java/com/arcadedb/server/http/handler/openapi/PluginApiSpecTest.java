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

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.Paths;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.parameters.Parameter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PluginApiSpecTest {
  private final OpenAPI openAPI = new OpenAPI();

  @BeforeEach
  void contribute() {
    openAPI.setPaths(new Paths());
    openAPI.setComponents(new Components());
    new PluginApiSpec().contribute(openAPI);
  }

  @Test
  void allSixteenPluginOperationsAreDeclared() {
    assertThat(openAPI.getPaths().keySet()).containsExactlyInAnyOrder(
        "/prometheus",
        "/api/v1/cluster",
        "/api/v1/cluster/peer",
        "/api/v1/cluster/peer/{peerId}",
        "/api/v1/cluster/leader",
        "/api/v1/cluster/stepdown",
        "/api/v1/cluster/leave",
        "/api/v1/cluster/verify/{database}",
        "/api/v1/cluster/resync/{database}",
        "/api/v1/cluster/accept-copy/{database}",
        "/api/v1/cluster/accept-diverged/{database}",
        "/api/v1/cluster/accept-stale-snapshot",
        "/api/v1/cluster/bootstrap-state",
        "/api/v1/cluster/capabilities",
        "/api/v1/cluster/security-seed",
        "/api/v1/ha/snapshot/{database}",
        "/api/v1/ha/snapshot/{database}/checksums");

    final long operations = openAPI.getPaths().values().stream()
        .mapToLong(item -> item.readOperations().size()).sum();
    assertThat(operations).isEqualTo(17);
  }

  @Test
  void everyOperationNamesTheRequiredPlugin() {
    for (final Map.Entry<String, PathItem> entry : openAPI.getPaths().entrySet()) {
      for (final Operation op : entry.getValue().readOperations()) {
        assertThat(op.getDescription())
            .as("%s must tell a client which plugin has to be active", entry.getKey())
            .containsAnyOf("RaftHAPlugin", "PrometheusMetricsPlugin");
      }
    }
  }

  @Test
  void prometheusScrapeReturnsTextNotJson() {
    final Operation get = openAPI.getPaths().get("/prometheus").getGet();
    assertThat(get.getOperationId()).isEqualTo("scrapePrometheusMetrics");
    assertThat(get.getTags()).containsExactly("Metrics");
    assertThat(get.getResponses().get("200").getContent()).containsKey("text/plain");
  }

  @Test
  void prometheusScrapeIncludesForbiddenForUnsupportedAuthScheme() {
    // Correction: GetPrometheusMetricsHandler extends AbstractServerHttpHandler, whose shared auth
    // pipeline answers 403 for an Authorization header that is neither Bearer nor a well-formed Basic
    // pair - independent of whether this route requires authentication at all.
    final Operation get = openAPI.getPaths().get("/prometheus").getGet();
    assertThat(get.getResponses().keySet())
        .containsExactlyInAnyOrder("200", "401", "403", "500");
  }

  @Test
  void clusterStatusDeclaresTheUnstartedOutcome() {
    final Operation get = openAPI.getPaths().get("/api/v1/cluster").getGet();
    assertThat(get.getOperationId()).isEqualTo("getClusterStatus");
    assertThat(get.getResponses())
        .as("the endpoint is registered before Raft starts and answers 503 until it has")
        .containsKey("503");
  }

  @Test
  void clusterStatusAcceptsPresenceQueryParameter() {
    // Correction: GetClusterHandler.isPresenceRequested reads a 'presence' query parameter that gates
    // the 'databasePresence' field; the brief's path item carried no parameters at all.
    final Operation get = openAPI.getPaths().get("/api/v1/cluster").getGet();
    assertThat(get.getParameters())
        .extracting(Parameter::getName)
        .containsExactly("presence");
  }

  @Test
  void clusterStatusSchemaCarriesTheLeadershipAndPeerFields() {
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("ClusterStatus");
    // 'localAppliedIndex', 'localCommitIndex', 'localReplicationLag' and 'localResync' are written by
    // GetClusterHandler on every answer and were declared nowhere until issue #7578's sweep read the handler.
    // 'criticalHalt', 'raftLogFailure' and 'crashLoopEscalated' joined them with issue #7872: they are the
    // readiness - and, for the last one, liveness - inputs the #7136 invariant promised were visible in this
    // document and were not, so a node with a dead state machine read green here while '/api/v1/ready' was
    // pinned at 503. 'localStuckAtStaleTerm' joined with issue #8289: the one node-level condition that leaves
    // readiness and 'localReplicationLag' reading healthy while the node does not count toward quorum.
    // 'leaderCommitIndex' and 'localStalledBehindLeader' joined with issue #8342: the same blind spot at the
    // current term, where only the leader's commit index shows that this follower stopped receiving entries.
    // 'bootstrapInstalls' joined with issue #8044: the #7519 bootstrap install window pins '/api/v1/ready' at 503
    // and points the reader here, and nothing here reflected it. 'leaderContactElapsedMs' joined with issue #8900:
    // 'raftState' reads RUNNING while the leader's appends never reach this division, and only this figure shows it.
    // 'localReplicationPathUnproven' and 'localLeaderUnreachableSinceRestart' joined with issues #9013 and #8953: the
    // state of the replication path since an in-place restart, which that figure cannot show once a follower nobody
    // reaches resets it on every rejected pre-vote. 'localInPlaceRestarts' joined with issue #9429: the restart counts
    // that were reachable only through a log line.
    assertThat(schema.getProperties().keySet()).containsExactlyInAnyOrder(
        "implementation", "clusterName", "localPeerId", "capabilities", "raftState", "leaderContactElapsedMs",
        "isLeader", "leaderReady",
        "leaderId", "leaderHttpAddress", "electionCount", "lastElectionTime", "uptime",
        "localAppliedIndex", "localCommitIndex", "localReplicationLag", "localStuckAtStaleTerm",
        "localReplicationPathUnproven", "localLeaderUnreachableSinceRestart", "localInPlaceRestarts",
        "leaderCommitIndex", "localStalledBehindLeader",
        "peers", "databases", "databasePresence", "alerts", "localResync",
        "criticalHalt", "raftLogFailure", "crashLoopEscalated", "bootstrapInstalls",
        "bootstrapDeciding", "securityConvergence");

    // Pinned to the exact set (not .contains(...)): GetClusterHandler writes exactly these fields per peer, no
    // more, no fewer. 'capabilitiesUnknownReason' joined them with issue #7578's sweep - the leader writes it
    // when it knows WHY a peer's capabilities are unknown, and the two causes have nothing alike as remedies
    // (issue #7256), so an undeclared one left a client unable to tell them apart. 'capabilitiesUnknownKind' joined
    // with issue #8655, the same verdict for a client that has to act on it rather than show it.
    final Schema<?> peersProperty = schema.getProperties().get("peers");
    final Schema<?> peerItemSchema = peersProperty.getItems();
    assertThat(peerItemSchema.getProperties().keySet()).containsExactlyInAnyOrder(
        "id", "address", "httpAddress", "httpAddressAmbiguous", "role", "matchIndex", "nextIndex",
        "replicationLag", "lastContactMs", "replicaStatus", "laggingForMs", "lagging", "replicationRttMs",
        "capabilitiesUnknownReason", "capabilitiesUnknownKind",
        "replicationRttP99Ms", "capabilities", "version");
    // The same four names PeerCapabilityRegistry.UnknownKind declares, which PeerCapabilityRegistryTest.UnknownCapabilityKind pins
    // from the other side: Studio gates on the literal, so a renamed constant must break a test, not the gate.
    assertThat(peerItemSchema.getProperties().get("capabilitiesUnknownKind").getEnum())
        .containsExactly("ROUTE_MISSING", "UNREACHABLE", "ADDRESS_REFUSED", "STALE");
  }

  /**
   * Issue #8689: an admission served by a follower sends the declared HTTP address of the admitted peer with its seed
   * request, so the leader can record it. The two fields belong to the documented request, not to an undocumented one.
   */
  @Test
  void securitySeedRequestDeclaresTheAdmittedPeersHttpAddress() {
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("SecuritySeedRequest");

    assertThat(schema.getProperties().keySet()).containsExactlyInAnyOrder("reason", "catchUp", "fingerprints",
        "admittedPeerId", "declaredHttpAddress");
  }

  /**
   * Issues #8408 and #8555: the two readiness inputs that were the last ones missing from the status document. The
   * members GetClusterHandler writes are pinned to the exact set, whole and required, so a member cannot reach the
   * response and not the contract - the defect #7741 and #7872 both had.
   */
  @Test
  void clusterStatusDeclaresTheLastTwoReadinessInputs() {
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("ClusterStatus");

    final Schema<?> deciding = schema.getProperties().get("bootstrapDeciding");
    assertThat(deciding.getProperties().keySet()).containsExactlyInAnyOrder("inProgress", "count", "databases");
    assertThat(deciding.getRequired()).containsExactlyInAnyOrder("inProgress", "count", "databases");

    final Schema<?> convergence = schema.getProperties().get("securityConvergence");
    assertThat(convergence.getProperties().keySet()).containsExactlyInAnyOrder("held", "unconvergedDocuments", "armed",
        "sinceIndex", "windowOpenedAt", "gaveUp", "skippedBecauseLeading");
    assertThat(convergence.getRequired()).containsExactlyInAnyOrder("held", "unconvergedDocuments", "armed", "sinceIndex",
        "windowOpenedAt", "gaveUp", "skippedBecauseLeading");

    assertThat(schema.getRequired()).contains("bootstrapDeciding", "securityConvergence");
  }

  /**
   * Issue #15679: GetClusterHandler writes the replication round-trip times as doubles (ReplicationLatency carries
   * {@code double meanMs, double p99Ms}), so the contract must declare them as numbers. Declared as integers, every
   * generated client failed to decode a leader answer carrying a fractional sample such as {@code 1.73}.
   */
  @Test
  void clusterStatusPeerReplicationRttIsANumber() {
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("ClusterStatus");
    final Map<String, Schema> peerProperties = schema.getProperties().get("peers").getItems().getProperties();

    assertThat(peerProperties.get("replicationRttMs").getType()).isEqualTo("number");
    assertThat(peerProperties.get("replicationRttP99Ms").getType()).isEqualTo("number");
  }

  @Test
  void clusterStatusPeerFieldsDocumentAbsenceForLeaderAndBeforeHealthSample() {
    // Correction (round 2): GetClusterHandler only writes matchIndex, nextIndex, replicationLag,
    // lastContactMs, replicaStatus, laggingForMs and lagging when '!peerIsLeader && health != null' -
    // i.e. never for the leader's own peer entry, and never before a health sample exists. The first
    // pass documented these seven with no absence note at all, while replicationRttMs/replicationRttP99Ms
    // two lines below (guarded by the same condition plus one more) correctly said so - an inconsistency
    // within the same schema. Every field gated by that condition must say so, so this cannot regress
    // silently behind a loose .contains(...) check again.
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("ClusterStatus");
    final Schema<?> peersProperty = schema.getProperties().get("peers");
    final Schema<?> peerItemSchema = peersProperty.getItems();
    final Map<String, Schema> peerProperties = peerItemSchema.getProperties();

    // httpAddress/httpAddressAmbiguous (issue #6267) are conditional too: the address is written only when it
    // resolves, and the ambiguity flag only when it is true - a correctly declared cluster carries neither the
    // flag nor a reason to look for it.
    for (final String conditionalField : List.of("matchIndex", "nextIndex", "replicationLag",
        "lastContactMs", "replicaStatus", "laggingForMs", "lagging", "replicationRttMs", "replicationRttP99Ms",
        "httpAddress", "httpAddressAmbiguous")) {
      final Schema<?> fieldSchema = peerProperties.get(conditionalField);
      assertThat(fieldSchema.getDescription())
          .as("'%s' is written only for a non-leader peer with a health sample; its description must say so",
              conditionalField)
          .containsIgnoringCase("absent");
    }

    // The three fields written unconditionally for every peer must NOT carry a misleading absence note.
    for (final String unconditionalField : List.of("id", "address", "role")) {
      final Schema<?> fieldSchema = peerProperties.get(unconditionalField);
      assertThat(fieldSchema.getDescription())
          .as("'%s' is written for every peer entry and must not claim to be sometimes absent", unconditionalField)
          .doesNotContainIgnoringCase("absent");
    }
  }

  @Test
  void clusterStatusDatabaseFieldsDocumentAbsenceConsistently() {
    // Correction (round 2): acquireTimestamp is set inside the same 'if (acquire != null)' block as
    // acquireStatus and acquireError, both of which already carried an absence note; acquireTimestamp
    // did not. bootstrapLastTxId/bootstrapFingerprint (a separate, independent condition) were already
    // correct before this fix and are re-checked here so a future edit cannot silently drop them.
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("ClusterStatus");
    final Schema<?> databasesProperty = schema.getProperties().get("databases");
    final Schema<?> databaseItemSchema = databasesProperty.getItems();
    assertThat(databaseItemSchema.getProperties().keySet()).containsExactlyInAnyOrder(
        "name", "bootstrapLastTxId", "bootstrapFingerprint", "acquireStatus", "acquireTimestamp", "acquireError");

    final Map<String, Schema> databaseProperties = databaseItemSchema.getProperties();
    for (final String conditionalField : List.of("bootstrapLastTxId", "bootstrapFingerprint",
        "acquireStatus", "acquireTimestamp", "acquireError")) {
      final Schema<?> fieldSchema = databaseProperties.get(conditionalField);
      assertThat(fieldSchema.getDescription())
          .as("'%s' is populated only inside a guarding null-check and must document that", conditionalField)
          .containsIgnoringCase("absent");
    }

    assertThat(databaseProperties.get("name").getDescription())
        .as("'name' is written for every database entry and must not claim to be sometimes absent")
        .doesNotContainIgnoringCase("absent");
  }

  @Test
  void addPeerRequiresPeerIdAndAddress() {
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("AddPeerRequest");
    assertThat(schema.getRequired()).containsExactlyInAnyOrder("peerId", "address");
    assertThat(schema.getProperties().keySet())
        .containsExactlyInAnyOrder("peerId", "address", "name", "priority");
    // Issue #7523: the field is optional and its default has to be stated, because 0 is not "unset" - it is the
    // value that makes a peer a witness as soon as any other peer carries a positive one.
    final Schema<?> priority = schema.getProperties().get("priority");
    assertThat(priority.getDescription())
        .containsIgnoringCase("non-negative")
        .containsIgnoringCase("defaults to 0");

    // The facets have to say what PostAddPeerHandler.readPriority does, or a generated client rejects the
    // explicit null that handler accepts and sends the negative value it refuses.
    assertThat(priority.getType()).isEqualTo("integer");
    assertThat(priority.getNullable()).as("an explicit null means 'not stated'").isTrue();
    assertThat(priority.getDefault()).isEqualTo(0);
    assertThat(priority.getMinimum()).isEqualByComparingTo(BigDecimal.ZERO);
  }

  @Test
  void peerRemovalAndLeaveDeclareConflict() {
    assertThat(openAPI.getPaths().get("/api/v1/cluster/peer/{peerId}").getDelete()
        .getResponses()).containsKey("409");
    assertThat(openAPI.getPaths().get("/api/v1/cluster/leave").getPost()
        .getResponses()).containsKey("409");
  }

  @Test
  void removePeerAcceptsForceQueryParameter() {
    // Correction: DeletePeerHandler.isForce reads a 'force' query parameter that bypasses the quorum
    // guard; the brief's path item carried only the 'peerId' path parameter.
    final Operation delete = openAPI.getPaths().get("/api/v1/cluster/peer/{peerId}").getDelete();
    assertThat(delete.getParameters())
        .extracting(Parameter::getName)
        .containsExactlyInAnyOrder("peerId", "force");
  }

  @Test
  void leaveAcceptsForceQueryParameter() {
    // Correction: PostLeaveHandler reads the same 'force' query parameter as peer removal; the brief's
    // path item carried no parameters at all.
    final Operation post = openAPI.getPaths().get("/api/v1/cluster/leave").getPost();
    assertThat(post.getParameters())
        .extracting(Parameter::getName)
        .containsExactly("force");
  }

  @Test
  void transferLeaderReportsTheResultingLeader() {
    final Operation post = openAPI.getPaths().get("/api/v1/cluster/leader").getPost();
    assertThat(post.getOperationId()).isEqualTo("transferClusterLeadership");
    assertThat(openAPI.getComponents().getSchemas().get("ClusterActionResponse")
        .getProperties().keySet()).contains("result", "leaderId");
  }

  @Test
  void transferLeaderDeclaresTheRefusalOfATargetTheLeaderDoesNotReach() {
    // Issue #15637: a named target the leader has no recent contact with is refused 503 with nothing sent.
    final Operation post = openAPI.getPaths().get("/api/v1/cluster/leader").getPost();
    assertThat(post.getResponses().keySet()).contains("409", "503");
    assertThat(post.getDescription()).contains("503");
  }

  @Test
  void transferLeaderRequestAcceptsOptionalTimeout() {
    // Correction: PostTransferLeaderHandler reads both 'peerId' and 'timeoutMs' from the body and
    // rejects any other field; the brief's schema declared only 'peerId', which would make a
    // legitimate 'timeoutMs' request look like it triggers the handler's "Unknown field" rejection.
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("TransferLeaderRequest");
    assertThat(schema.getProperties().keySet()).containsExactlyInAnyOrder("peerId", "timeoutMs");
  }

  @Test
  void resyncNeverReturnsNotFound() {
    // Correction: unlike PostVerifyDatabaseHandler, PostResyncDatabaseHandler never calls
    // existsDatabase(); every failure of resyncDatabaseFromLeader() is caught locally and reported as
    // 500, so 404 can never be returned. The brief's response set wrongly included 404. 409 is a follower
    // refusing a stale leader-driven resync order (issue #8490).
    final Operation post = openAPI.getPaths().get("/api/v1/cluster/resync/{database}").getPost();
    assertThat(post.getResponses().keySet())
        .containsExactlyInAnyOrder("200", "400", "401", "403", "409", "500", "503");
  }

  /** Issue #8641: root-only override on the leader; 404 when no marked copy is held, 400 on a follower. */
  @Test
  void acceptCopyDeclaresWhatTheHandlerAnswers() {
    final Operation post = openAPI.getPaths().get("/api/v1/cluster/accept-copy/{database}").getPost();
    assertThat(post.getOperationId()).isEqualTo("acceptClusterDatabaseCopy");
    assertThat(post.getResponses().keySet()).containsExactlyInAnyOrder("200", "400", "401", "403", "404", "500");
    assertThat(openAPI.getComponents().getSchemas().get("ClusterActionResponse").getProperties().keySet())
        .contains("database", "localServer", "appliedIndex", "overriddenRefusal");
  }

  /** Issue #9449: root-only override on a sole voter; 404 when nothing stands, 409 on a node with peers. */
  @Test
  void acceptDivergedDeclaresWhatTheHandlerAnswers() {
    final Operation post = openAPI.getPaths().get("/api/v1/cluster/accept-diverged/{database}").getPost();
    assertThat(post.getOperationId()).isEqualTo("acceptClusterDivergedDatabase");
    assertThat(post.getResponses().keySet()).containsExactlyInAnyOrder("200", "400", "401", "403", "404", "409", "500");
    assertThat(openAPI.getComponents().getSchemas().get("ClusterActionResponse").getProperties().keySet())
        .contains("database", "localServer", "appliedIndex", "divergenceCause", "readFloor");
  }

  /** Issue #9498: the node-wide floor's override; no database in the path, 404 when no floor stands, 409 with peers. */
  @Test
  void acceptStaleSnapshotDeclaresWhatTheHandlerAnswers() {
    final Operation post = openAPI.getPaths().get("/api/v1/cluster/accept-stale-snapshot").getPost();
    assertThat(post.getOperationId()).isEqualTo("acceptClusterStaleSnapshot");
    assertThat(post.getParameters()).as("the floor is node-wide: the route names no database").isNullOrEmpty();
    assertThat(post.getResponses().keySet()).containsExactlyInAnyOrder("200", "400", "401", "403", "404", "409", "500");
    assertThat(openAPI.getComponents().getSchemas().get("ClusterActionResponse").getProperties().keySet())
        .contains("localServer", "appliedIndex", "readFloor", "snapshotIndex");
  }

  /**
   * The follower branch. Issue #7577 split this schema into the two shapes the handler really answers with: as
   * one object the two shared no member at all, so nothing could be declared required and a client had to probe
   * for keys to tell them apart.
   */
  @Test
  void verifyReportsPerFileChecksums() {
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("VerifyDatabaseResponse");
    assertThat(schema.getOneOf())
        .as("a follower answers one shape and a leader the other; they share no member")
        .extracting(Schema::get$ref)
        .containsExactly("#/components/schemas/VerifyDatabaseLocalResponse",
            "#/components/schemas/VerifyDatabaseClusterResponse");

    final Schema<?> local = openAPI.getComponents().getSchemas().get("VerifyDatabaseLocalResponse");
    assertThat(local.getProperties().keySet())
        .containsExactlyInAnyOrder("localChecksums", "files", "localServer", "sealedStoresIncluded",
            "sealedStoresComplete");

    final Schema<?> filesProperty = local.getProperties().get("files");
    final Schema<?> fileItemSchema = filesProperty.getItems();
    assertThat(fileItemSchema.getProperties().keySet())
        .containsExactlyInAnyOrder("name", "checksum", "size", "type");
  }

  @Test
  void verifyLeaderBranchNestsAClusterWideComparison() {
    // Correction: PostVerifyDatabaseHandler returns a completely different shape on the leader
    // ({"result": {...}}) than on a follower ({localChecksums, files, localServer}). The brief's
    // schema documented only the follower branch and silently dropped the leader branch.
    final Schema<?> cluster = openAPI.getComponents().getSchemas().get("VerifyDatabaseClusterResponse");
    assertThat(cluster.getProperties().keySet()).containsExactly("result");

    final Schema<?> resultProperty = openAPI.getComponents().getSchemas().get("VerifyDatabaseClusterResult");
    assertThat(resultProperty.getProperties().keySet()).containsExactlyInAnyOrder(
        "database", "files", "localServer", "localPeerId", "localChecksums", "peers", "overallStatus",
        "incompleteSealedStores");

    final Schema<?> resultPeersProperty = resultProperty.getProperties().get("peers");
    final Schema<?> peerResultItemSchema = resultPeersProperty.getItems();
    assertThat(peerResultItemSchema.getProperties().keySet()).containsExactlyInAnyOrder(
        "peerId", "httpAddress", "status", "matchingFiles", "mismatchedFiles", "mismatches", "error");
  }

  @Test
  void bootstrapStateReportsPerDatabaseFingerprints() {
    final Schema<?> schema = openAPI.getComponents().getSchemas().get("BootstrapStateResponse");
    assertThat(schema.getProperties().keySet()).containsExactlyInAnyOrder("databases", "peerId");

    final Schema<?> databasesProperty = schema.getProperties().get("databases");
    final Schema<?> databaseItemSchema = databasesProperty.getItems();
    assertThat(databaseItemSchema.getProperties().keySet())
        .containsExactlyInAnyOrder("name", "fingerprint", "lastTxId", "error");
  }

  @Test
  void snapshotOperationsAreBasicAuthOnlyAndStreamZip() {
    final Operation snapshot = openAPI.getPaths().get("/api/v1/ha/snapshot/{database}").getGet();
    assertThat(snapshot.getOperationId()).isEqualTo("downloadDatabaseSnapshot");
    assertThat(snapshot.getResponses().get("200").getContent()).containsKey("application/zip");
    assertThat(snapshot.getResponses())
        .as("the handler caps concurrent snapshots and refuses beyond the cap")
        .containsKey("503");
    assertThat(snapshot.getSecurity())
        .as("SnapshotHttpHandler parses Basic itself and never reaches the bearer branch")
        .hasSize(1);
    assertThat(snapshot.getSecurity().getFirst()).containsOnlyKeys("basicAuth");

    final Operation checksums = openAPI.getPaths()
        .get("/api/v1/ha/snapshot/{database}/checksums").getGet();
    assertThat(checksums.getOperationId()).isEqualTo("getDatabaseSnapshotChecksums");
    assertThat(checksums.getSecurity().getFirst()).containsOnlyKeys("basicAuth");
  }

  @Test
  void snapshotDownloadResponseCodesMatchTheHandler() {
    // Correction: SnapshotHttpHandler answers 403 when the authenticated user is not root; the brief
    // omitted it even though the handler checks it before anything else.
    final Operation get = openAPI.getPaths().get("/api/v1/ha/snapshot/{database}").getGet();
    assertThat(get.getResponses().keySet())
        .containsExactlyInAnyOrder("200", "400", "401", "403", "404", "503");
  }

  @Test
  void snapshotChecksumsResponseCodesMatchTheHandler() {
    // #6125: the checksums branch now validates the database-name shape too - the validation was hoisted above
    // the branch in SnapshotHttpHandler, so both routes refuse a malformed name with 400 instead of one of them
    // relying on the downstream exact-match lookup to answer 404. A checksum computation failure is still caught
    // locally and reported as 500, and the same root-only 403 check applies before either branch is reached.
    final Operation checksums = openAPI.getPaths()
        .get("/api/v1/ha/snapshot/{database}/checksums").getGet();
    assertThat(checksums.getResponses().keySet())
        .containsExactlyInAnyOrder("200", "400", "401", "403", "404", "500", "503");
  }

  /**
   * #7956 added the one key of a {@code /checksums} answer that is not a file name, and it has to be DECLARED
   * rather than merely returned. The body stays a flat map - {@code additionalProperties} is still the CRC integer -
   * so a generated client models {@code /unreadableFiles} as the string array it is only if the property is spelled
   * out beside it. This module has been bitten by exactly that before: #7577 was an un-named object schema on this
   * very route that produced an empty client model, which is why the assertion is on the generated schema and not
   * on the builder call.
   */
  @Test
  void theChecksumsSchemaDeclaresTheReservedUnreadableFilesKey() {
    final Schema<?> body = openAPI.getPaths().get("/api/v1/ha/snapshot/{database}/checksums").getGet()
        .getResponses().get("200").getContent().get(SpecBuilders.JSON).getSchema();

    assertThat(((Schema<?>) body.getAdditionalProperties()).getType())
        .as("every other key is still a file name mapped to its CRC")
        .isEqualTo("integer");

    // Asserted on the map before it is indexed: an undeclared property leaves getProperties() NULL, and an NPE
    // deep in the test says far less about what broke than "the reserved key must be declared" does.
    assertThat(body.getProperties())
        .as("the reserved key must be declared, or a generated client cannot see it")
        .isNotNull()
        .containsKey("/unreadableFiles");

    final Schema<?> unreadable = (Schema<?>) body.getProperties().get("/unreadableFiles");
    assertThat(unreadable.getType()).isEqualTo("array");
    assertThat(unreadable.getItems().getType())
        .as("it carries the NAMES of the files this answer does not cover").isEqualTo("string");
  }

  @Test
  void noClusterOperationIsMarkedPublic() {
    for (final Map.Entry<String, PathItem> entry : openAPI.getPaths().entrySet()) {
      for (final Operation op : entry.getValue().readOperations()) {
        assertThat(op.getSecurity())
            .as("%s must not opt out of authentication", entry.getKey())
            .satisfiesAnyOf(
                security -> assertThat(security).isNull(),
                security -> assertThat(security).isNotEmpty());
      }
    }
  }
}
