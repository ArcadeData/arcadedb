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
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.FakeArcadeDBServer;
import com.arcadedb.server.FakeServerSecurity;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.server.UnstartedHttpServers;
import com.arcadedb.server.http.handler.ExecutionResponse;
import com.arcadedb.server.security.ReplicatedSecurityFingerprintRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node's users, groups and API tokens live outside the Raft log and outside the snapshot, so a node that catches up by
 * snapshot install keeps the copies it had before until a leader answers its catch-up. Until then those copies are not
 * confirmed, and this node must not publish them to the cluster: every leader-side seed is held back, a catch-up whose
 * fingerprints differ is answered with a retryable 503, and the state is a leader service gap. The state is kept beside
 * the snapshot markers so a restart does not forget it, and is cleared only by an answer to a request made after the
 * latest install.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SecurityDocumentsConfirmationTest {

  @RegisterExtension
  static final UnstartedHttpServers HTTP_SERVERS = new UnstartedHttpServers();

  private final List<ArcadeStateMachine> stateMachines = new ArrayList<>();

  @AfterEach
  void closeStateMachines() {
    for (final ArcadeStateMachine sm : stateMachines)
      try {
        sm.close();
      } catch (final IOException e) {
        // Teardown of a unit-test fixture: a close that fails must not replace the test's own verdict
      }
    stateMachines.clear();
  }

  // -- the leader-side seed route ---------------------------------------------------------------------------------

  @Test
  void aCatchUpWithDifferentFingerprintsIsAnsweredWithARetryable503AndSeedsNothing() {
    final Fixture fixture = new Fixture();
    fixture.sm.getSecurityCatchUp().afterSnapshotInstall(null, null);

    final ExecutionResponse response = fixture.handler.execute(null, TestServerHelper.securityUser("root"),
        catchUpRequest(differentFingerprints()));

    assertThat(response.getCode()).isEqualTo(503);
    final JSONObject body = new JSONObject(response.getResponse());
    assertThat(body.getBoolean("seeded", true)).isFalse();
    assertThat(body.has("failedSeeds")).as("no document list: the caller treats the answer as retryable").isFalse();
    assertThat(fixture.security.calls("seedSecurityStateClusterWide")).as("nothing was submitted").isEmpty();
  }

  @Test
  void anAdmissionRequestIsAnsweredWithA503AndSeedsNothing() {
    final Fixture fixture = new Fixture();
    fixture.sm.getSecurityCatchUp().afterSnapshotInstall(null, null);

    final ExecutionResponse response = fixture.handler.execute(null, TestServerHelper.securityUser("root"),
        new JSONObject().put("reason", "the admission of peer 'arcadedb-3'"));

    assertThat(response.getCode()).isEqualTo(503);
    assertThat(fixture.security.calls("seedSecurityStateClusterWide")).isEmpty();
  }

  /** An up-to-date answer confirms the caller's documents, which copies that are not confirmed themselves cannot do. */
  @Test
  void aCatchUpWithMatchingFingerprintsIsNotAnsweredUpToDateWhileUnconfirmed() {
    final Fixture fixture = new Fixture();
    fixture.sm.getSecurityCatchUp().afterSnapshotInstall(null, null);

    final ExecutionResponse response = fixture.handler.execute(null, TestServerHelper.securityUser("root"),
        catchUpRequest(fingerprintsOf(fixture.security)));

    assertThat(response.getCode()).isEqualTo(503);
    assertThat(new JSONObject(response.getResponse()).getBoolean("upToDate", false)).isFalse();
    assertThat(fixture.security.calls("seedSecurityStateClusterWide")).isEmpty();
  }

  @Test
  void aConfirmedNodeAnswersACatchUpWithMatchingFingerprintsUpToDate() {
    final Fixture fixture = new Fixture();

    final ExecutionResponse response = fixture.handler.execute(null, TestServerHelper.securityUser("root"),
        catchUpRequest(fingerprintsOf(fixture.security)));

    assertThat(response.getCode()).isEqualTo(200);
    assertThat(new JSONObject(response.getResponse()).getBoolean("upToDate", false)).isTrue();
    assertThat(fixture.security.calls("seedSecurityStateClusterWide")).isEmpty();
  }

  @Test
  void aConfirmedNodeSeedsACatchUpWithDifferentFingerprints() {
    final Fixture fixture = new Fixture();
    final SecurityCatchUp catchUp = fixture.sm.getSecurityCatchUp();
    catchUp.afterSnapshotInstall(null, null);
    catchUp.confirmedSince(catchUp.installGeneration());

    final ExecutionResponse response = fixture.handler.execute(null, TestServerHelper.securityUser("root"),
        catchUpRequest(differentFingerprints()));

    assertThat(response.getCode()).isEqualTo(200);
    assertThat(new JSONObject(response.getResponse()).getBoolean("seeded", false)).isTrue();
    assertThat(fixture.security.calls("seedSecurityStateClusterWide")).hasSize(1);
  }

  @Test
  void aNodeThatNeverInstalledASnapshotSeedsACatchUpWithDifferentFingerprints() {
    final Fixture fixture = new Fixture();

    final ExecutionResponse response = fixture.handler.execute(null, TestServerHelper.securityUser("root"),
        catchUpRequest(differentFingerprints()));

    assertThat(response.getCode()).isEqualTo(200);
    assertThat(fixture.security.calls("seedSecurityStateClusterWide")).hasSize(1);
  }

  // -- every other seed goes through the same check ---------------------------------------------------------------

  @Test
  void theLocalSeedOfAnUnconfirmedNodeIsRefusedAndSubmitsNothing() {
    final Fixture fixture = new Fixture();
    fixture.sm.getSecurityCatchUp().afterSnapshotInstall(null, null);

    assertThatThrownBy(() -> fixture.sm.seedSecurityNowAndReport("the admission of peer 'arcadedb-3'", 10_000L, false))
        .isInstanceOf(IllegalStateException.class);
    assertThat(fixture.security.calls("seedSecurityStateClusterWide")).isEmpty();
  }

  // -- the state, its marker and what clears it -------------------------------------------------------------------

  @Test
  void anInstallLeavesTheDocumentsUnconfirmedUntilALeaderAnswers() {
    try (final SecurityCatchUp catchUp = new SecurityCatchUp()) {
      assertThat(catchUp.isUnconfirmedSinceInstall()).isFalse();

      catchUp.afterSnapshotInstall(null, null);
      assertThat(catchUp.isUnconfirmedSinceInstall()).isTrue();

      catchUp.confirmedSince(catchUp.installGeneration());
      assertThat(catchUp.isUnconfirmedSinceInstall()).isFalse();
    }
  }

  @Test
  void anAnswerToARequestMadeBeforeTheLatestInstallConfirmsNothing() {
    try (final SecurityCatchUp catchUp = new SecurityCatchUp()) {
      catchUp.afterSnapshotInstall(null, null);
      final long askedAt = catchUp.installGeneration();

      catchUp.afterSnapshotInstall(null, null);
      catchUp.confirmedSince(askedAt);
      assertThat(catchUp.isUnconfirmedSinceInstall()).as("the second install's documents were not compared").isTrue();
    }
  }

  @Test
  void theUnconfirmedStateSurvivesARestart(@TempDir final Path stateMachineDirectory) {
    final Path marker = stateMachineDirectory.resolve(SecurityCatchUp.UNCONFIRMED_MARKER);

    final ArcadeStateMachine before = stateMachine();
    before.getSecurityCatchUp().keepForcedSeedIn(stateMachineDirectory.toFile());
    before.getSecurityCatchUp().afterSnapshotInstall(null, null);
    assertThat(marker).exists();

    final ArcadeStateMachine restarted = stateMachine();
    restarted.getSecurityCatchUp().keepForcedSeedIn(stateMachineDirectory.toFile());
    assertThat(restarted.hasLeaderServiceGap()).as("restored from the marker").isTrue();
    assertThat(restarted.securitySeedRefusal()).isNotNull();

    final SecurityCatchUp catchUp = restarted.getSecurityCatchUp();
    catchUp.confirmedSince(catchUp.installGeneration());
    assertThat(marker).as("removed once a leader confirmed the documents").doesNotExist();
    assertThat(restarted.hasLeaderServiceGap()).isFalse();
    assertThat(restarted.securitySeedRefusal()).isNull();

    final ArcadeStateMachine again = stateMachine();
    again.getSecurityCatchUp().keepForcedSeedIn(stateMachineDirectory.toFile());
    assertThat(again.hasLeaderServiceGap()).isFalse();
  }

  /**
   * An attempt that outlives its state machine must not clear the marker: after an in-place restart a replacement state
   * machine may have written it for an install of its own.
   */
  @Test
  void aClosedCatchUpDoesNotClearTheMarker(@TempDir final Path stateMachineDirectory) {
    final Path marker = stateMachineDirectory.resolve(SecurityCatchUp.UNCONFIRMED_MARKER);
    final SecurityCatchUp closed = new SecurityCatchUp();
    closed.keepForcedSeedIn(stateMachineDirectory.toFile());
    closed.afterSnapshotInstall(null, null);
    final long askedAt = closed.installGeneration();
    closed.close();

    closed.confirmedSince(askedAt);

    assertThat(marker).exists();
    assertThat(closed.isUnconfirmedSinceInstall()).isTrue();
  }

  /**
   * A follower whose catch-up ran out of attempts asks again while its documents are unconfirmed, paced, and never
   * while it leads or once they are confirmed.
   */
  @Test
  void anUnconfirmedFollowerAsksTheLeaderAgainPaced() {
    final FakeArcadeDBServer server = FakeArcadeDBServer.create();
    final FakeRaftHAServer follower = FakeRaftHAServer.detached(server).leader(false);
    final FakeRaftHAServer leader = FakeRaftHAServer.detached(server).leader(true);
    final long interval = TimeUnit.MILLISECONDS.toNanos(SecurityCatchUp.UNCONFIRMED_RETRY_INTERVAL_MS);

    try (final SecurityCatchUp catchUp = new SecurityCatchUp()) {
      assertThat(catchUp.askAgainIfUnconfirmed(server, follower, 1_000L)).as("confirmed: nothing to ask").isFalse();

      catchUp.afterSnapshotInstall(null, null);
      assertThat(catchUp.askAgainIfUnconfirmed(server, leader, 1_000L)).as("a leader has nobody to ask").isFalse();

      catchUp.takeRequestForTests();
      assertThat(catchUp.askAgainIfUnconfirmed(server, follower, 1_000L)).as("a request in flight answers for it")
          .isFalse();
      catchUp.rearmForTests();

      assertThat(catchUp.askAgainIfUnconfirmed(server, follower, 1_000L)).isTrue();
      // What the submitted attempt does when it settles without having asked anybody (no Raft plugin here)
      catchUp.rearmForTests();
      assertThat(catchUp.askAgainIfUnconfirmed(server, follower, 1_000L + interval - 1)).as("paced").isFalse();
      assertThat(catchUp.askAgainIfUnconfirmed(server, follower, 1_000L + interval)).isTrue();
      catchUp.rearmForTests();

      catchUp.confirmedSince(catchUp.installGeneration());
      assertThat(catchUp.askAgainIfUnconfirmed(server, follower, 1_000L + 4 * interval)).isFalse();
    }
  }

  @Test
  void theStateIsALeaderServiceGapThatTheLogNames() {
    final ArcadeStateMachine sm = stateMachine();
    assertThat(sm.hasLeaderServiceGap()).isFalse();

    sm.getSecurityCatchUp().afterSnapshotInstall(null, null);

    assertThat(sm.hasLeaderServiceGap()).isTrue();
    assertThat(sm.describeLeaderServiceGaps()).hasSize(1);
  }

  // -- helpers ----------------------------------------------------------------------------------------------------

  private static JSONObject catchUpRequest(final JSONObject fingerprints) {
    return new JSONObject().put("reason", "a snapshot install").put("catchUp", true).put("fingerprints", fingerprints);
  }

  private static JSONObject differentFingerprints() {
    return new JSONObject()
        .put(ReplicatedSecurityFingerprintRepository.USERS, "u-other")
        .put(ReplicatedSecurityFingerprintRepository.GROUPS, "g-other")
        .put(ReplicatedSecurityFingerprintRepository.API_TOKENS, "t-other");
  }

  private static JSONObject fingerprintsOf(final FakeServerSecurity security) {
    return new JSONObject()
        .put(ReplicatedSecurityFingerprintRepository.USERS, security.usersFingerprint())
        .put(ReplicatedSecurityFingerprintRepository.GROUPS, security.groupsFingerprint())
        .put(ReplicatedSecurityFingerprintRepository.API_TOKENS, security.apiTokensFingerprint());
  }

  private ArcadeStateMachine stateMachine() {
    final ArcadeStateMachine sm = new ArcadeStateMachine();
    stateMachines.add(sm);
    return sm;
  }

  /** A leader whose seed route, state machine and security store are wired the way production wires them. */
  private final class Fixture {
    final FakeServerSecurity      security = FakeServerSecurity.create();
    final ArcadeStateMachine      sm       = stateMachine();
    final PostSecuritySeedHandler handler;

    Fixture() {
      security.returns("seedSecurityStateClusterWide", List.of());

      final ContextConfiguration configuration = new ContextConfiguration();
      configuration.setValue(GlobalConfiguration.HA_SECURITY_SEED_RETRY_TIMEOUT, 0L);
      final FakeArcadeDBServer server = FakeArcadeDBServer.create(configuration);
      server.security(security);

      final FakeRaftHAServer raft = FakeRaftHAServer.detached(server).leader(true).stateMachine(sm)
          .commitIndex(5L).lastAppliedIndex(5L);
      final RaftHAPlugin plugin = new RaftHAPlugin();
      plugin.setRaftHAServer(raft);
      server.returns("getHA", plugin);

      sm.setServer(server);
      sm.setRaftHAServer(raft);
      handler = new PostSecuritySeedHandler(HTTP_SERVERS.of(server), plugin);
    }
  }
}
