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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.apache.ratis.server.protocol.TermIndex;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * IT for the pre-bootstrap RPC ({@code POST /api/v1/cluster/bootstrap-state}, issue #4147 phase 3).
 * Confirms the wire shape every peer must produce so the bootstrap leader can collect state and
 * pick a source.
 */
class PostBootstrapStateHandlerIT extends BaseRaftHATest {

  @Override
  protected int getServerCount() {
    return 2;
  }

  @Test
  void rpcReturnsPerDatabaseStateWithExpectedShape() throws Exception {
    final JSONObject response = postBootstrapState(0);

    assertThat(response.has("peerId")).isTrue();
    assertThat(response.getString("peerId")).startsWith("localhost_");

    final JSONArray dbs = response.getJSONArray("databases");
    // The base test fixture creates a "graph" database; we don't assert on count to stay robust
    // against the fixture changing, only on the shape of each entry.
    assertThat(dbs.length()).isGreaterThanOrEqualTo(1);

    for (int i = 0; i < dbs.length(); i++) {
      final JSONObject db = dbs.getJSONObject(i);
      assertThat(db.getString("name")).isNotEmpty();
      // Reserved ".raft" db must never appear: it's an internal control database.
      assertThat(db.getString("name")).doesNotStartWith(".");
      assertThat(db.getString("fingerprint")).hasSize(64); // SHA-256 hex
      assertThat(db.getLong("lastTxId")).isGreaterThanOrEqualTo(-1L);
    }
  }

  /**
   * Issue #8360: the peer's own latest Raft snapshot {@link org.apache.ratis.server.protocol.TermIndex} rides
   * along on this same RPC so a leader-driven install elsewhere can register the real boundary term instead of
   * approximating it. Both fields are present together or both absent - never one without the other - regardless
   * of whether this short-lived test cluster has taken a snapshot yet, which this assertion does not depend on.
   */
  @Test
  void rpcExposesSnapshotTermIndexConsistently() throws Exception {
    final JSONObject response = postBootstrapState(0);

    assertThat(response.has("snapshotTerm")).isEqualTo(response.has("snapshotIndex"));
    if (response.has("snapshotIndex")) {
      assertThat(response.getLong("snapshotIndex")).isGreaterThanOrEqualTo(0L);
      assertThat(response.getLong("snapshotTerm")).isGreaterThanOrEqualTo(0L);
    }
  }

  @Test
  void rpcRejectsMissingAuth() throws Exception {
    final URL url = new URL(getServerHttpUrl("/api/v1/cluster/bootstrap-state"));
    final HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod("POST");
    conn.setDoOutput(true);
    conn.getOutputStream().write("{}".getBytes(StandardCharsets.UTF_8));
    try {
      // No Authorization, no X-ArcadeDB-Cluster-Token header → 401.
      assertThat(conn.getResponseCode()).isEqualTo(401);
    } finally {
      conn.disconnect();
    }
  }

  /**
   * Issue #8360: once the peer HAS a Raft snapshot marker, the RPC must report exactly that marker - the value the
   * leader's Ratis {@code LogAppender.getPreviousLog()} falls back to - so a follower's install registers a term that
   * matches the leader's next {@code AppendEntries.previous}. Forces a checkpoint first so the present branch runs.
   */
  @Test
  void rpcReportsThePeersOwnSnapshotMarker() throws Exception {
    final ArcadeStateMachine sm = getRaftPlugin(0).getRaftHAServer().getStateMachine();
    assertThat(sm.takeSnapshot()).as("the fixture has applied entries, so a checkpoint must be taken").isGreaterThanOrEqualTo(0L);
    final TermIndex marker = sm.getLatestSnapshotTermIndex();
    assertThat(marker).isNotNull();

    final JSONObject response = postBootstrapState(0);

    assertThat(response.getLong("snapshotIndex")).isEqualTo(marker.getIndex());
    assertThat(response.getLong("snapshotTerm")).isEqualTo(marker.getTerm());
  }

  /**
   * Issue #8374: a snapshot install that needs only the marker asks with {@code markerOnly}, and the peer answers
   * with the marker and no per-database fingerprints. Driven through {@link LeaderDatabaseQuery#fetchSnapshotMarker},
   * the client the reconciler uses, with the real cluster-token authentication peers use.
   */
  @Test
  void markerOnlyRequestReturnsTheMarkerWithoutFingerprintingDatabases() throws Exception {
    final RaftHAServer raft = getRaftPlugin(0).getRaftHAServer();
    final ArcadeStateMachine sm = raft.getStateMachine();
    assertThat(sm.takeSnapshot()).as("the fixture has applied entries, so a checkpoint must be taken").isGreaterThanOrEqualTo(0L);
    final TermIndex marker = sm.getLatestSnapshotTermIndex();
    assertThat(marker).isNotNull();

    final LeaderDatabaseQuery.BootstrapState state = LeaderDatabaseQuery.fetchSnapshotMarker(raft.getLocalPeerId().toString(), "localhost:" + getServerHttpPort(0), null, raft.getClusterToken(), 30_000L, getServer(0));

    assertThat(state.snapshotTermIndex()).isEqualTo(marker);
    assertThat(state.databases()).as("markerOnly skips the fingerprinting").isEmpty();

    // The names-only request still lists the databases, so the flag is what made the difference.
    assertThat(LeaderDatabaseQuery.fetchDatabaseNames(raft.getLocalPeerId().toString(), "localhost:" + getServerHttpPort(0), null, raft.getClusterToken(), 30_000L,
        getServer(0)).databases()).isNotEmpty();
  }

  /**
   * Issue #15526: the auto-acquire reconcile and the presence matrix ask with {@code namesOnly}, and the peer answers
   * with the name of every database it holds and its marker, hashing nothing: the fingerprinting answer grew with the
   * data the leader held and timed out, which finished snapshot installs without the databases the follower lacked.
   * Driven through {@link LeaderDatabaseQuery#fetchDatabaseNames}, with the real cluster-token authentication.
   */
  @Test
  void namesOnlyRequestListsEveryDatabaseWithoutFingerprintingThem() throws Exception {
    final RaftHAServer raft = getRaftPlugin(0).getRaftHAServer();
    final ArcadeStateMachine sm = raft.getStateMachine();
    assertThat(sm.takeSnapshot()).isGreaterThanOrEqualTo(0L);
    final TermIndex marker = sm.getLatestSnapshotTermIndex();

    final JSONObject response = postBootstrapState(0, new JSONObject().put(PostBootstrapStateHandler.NAMES_ONLY, true));
    final JSONArray dbs = response.getJSONArray("databases");
    final JSONArray full = postBootstrapState(0).getJSONArray("databases");
    assertThat(dbs.length()).as("the same databases the full listing names").isEqualTo(full.length()).isGreaterThanOrEqualTo(1);
    for (int i = 0; i < dbs.length(); i++) {
      final JSONObject db = dbs.getJSONObject(i);
      assertThat(db.getString("name")).isNotEmpty().doesNotStartWith(".");
      assertThat(db.has("fingerprint")).as("nothing is hashed").isFalse();
      assertThat(db.has("lastTxId")).isFalse();
    }
    assertThat(response.getString("peerId")).isEqualTo(raft.getLocalPeerId().toString());
    assertThat(response.getLong("snapshotIndex")).isEqualTo(marker.getIndex());

    final LeaderDatabaseQuery.BootstrapState state = LeaderDatabaseQuery.fetchDatabaseNames(raft.getLocalPeerId().toString(),
        "localhost:" + getServerHttpPort(0), null, raft.getClusterToken(), 30_000L, getServer(0));
    assertThat(state.snapshotTermIndex()).isEqualTo(marker);
    assertThat(state.databases()).extracting(LeaderDatabaseQuery.DatabaseInfo::name).contains(getDatabaseName());
    assertThat(state.databases()).as("a name alone is never reported unreadable")
        .noneMatch(LeaderDatabaseQuery.DatabaseInfo::unreadable);
  }

  /** Two peers should agree on the fingerprint of an identical, just-created database. */
  @Test
  void allPeersReportSameFingerprintForReplicatedDatabase() throws Exception {
    final JSONObject r0 = postBootstrapState(0);
    final JSONObject r1 = postBootstrapState(1);

    final JSONObject db0 = findDatabase(r0, getDatabaseName());
    final JSONObject db1 = findDatabase(r1, getDatabaseName());
    assertThat(db0).as("database '%s' present on peer 0", getDatabaseName()).isNotNull();
    assertThat(db1).as("database '%s' present on peer 1", getDatabaseName()).isNotNull();

    // After Raft replication settles both peers should hold identical bytes; fingerprint must
    // match. (Failure here would suggest the fingerprint is computing over an unstable surface
    // such as a WAL file that legitimately rotates between peers.)
    assertThat(db0.getString("fingerprint")).isEqualTo(db1.getString("fingerprint"));
  }

  private static JSONObject findDatabase(final JSONObject response, final String name) {
    final JSONArray dbs = response.getJSONArray("databases");
    for (int i = 0; i < dbs.length(); i++) {
      final JSONObject db = dbs.getJSONObject(i);
      if (name.equals(db.getString("name")))
        return db;
    }
    return null;
  }

  private JSONObject postBootstrapState(final int serverIndex) throws Exception {
    return postBootstrapState(serverIndex, new JSONObject());
  }

  private JSONObject postBootstrapState(final int serverIndex, final JSONObject request) throws Exception {
    final int httpPort = getServerHttpPort(serverIndex);
    final URL url = new URL("http://localhost:" + httpPort + "/api/v1/cluster/bootstrap-state");
    final HttpURLConnection conn = (HttpURLConnection) url.openConnection();
    conn.setRequestMethod("POST");
    conn.setDoOutput(true);
    conn.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(
            ("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    conn.setRequestProperty("Content-Type", "application/json");
    conn.getOutputStream().write(request.toString().getBytes(StandardCharsets.UTF_8));

    try {
      assertThat(conn.getResponseCode()).isEqualTo(200);
      final String body = new String(conn.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
      return new JSONObject(body);
    } finally {
      conn.disconnect();
    }
  }
}
