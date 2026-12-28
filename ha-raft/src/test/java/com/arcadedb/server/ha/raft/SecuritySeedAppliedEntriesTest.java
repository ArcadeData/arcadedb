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
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.FakeArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.server.UnstartedHttpServers;
import com.arcadedb.server.http.handler.ExecutionResponse;
import com.arcadedb.server.security.ReplicatedSecurityFingerprintRepository;
import com.arcadedb.server.security.ServerSecurity;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The cluster security seed reads the documents of a leader that is ready and has applied every committed entry. The
 * security store, the state machine, the seeder and the route are the real ones; the leadership and the log positions are
 * the ones {@link FakeRaftHAServer} is told, and the entry still to apply is one that shortens the user list.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SecuritySeedAppliedEntriesTest {
  private static final long   COMMITTED  = 5L;
  private static final String BOTH_USERS = users("first", "second");
  private static final String ONE_USER   = users("first");

  @RegisterExtension
  static final UnstartedHttpServers HTTP_SERVERS = new UnstartedHttpServers();

  private RecordingPlugin    plugin;
  private FakeRaftHAServer   raft;
  private ArcadeStateMachine stateMachine;
  private ServerSecurity     security;
  private FakeArcadeDBServer server;

  @BeforeEach
  void setUp(@TempDir final Path configDirectory) {
    final ContextConfiguration configuration = new ContextConfiguration();
    // One attempt per document
    configuration.setValue(GlobalConfiguration.HA_SECURITY_SEED_RETRY_TIMEOUT, 0L);
    server = FakeArcadeDBServer.create(configuration);
    security = new ServerSecurity(server, configuration, configDirectory.toString());
    security.applyReplicatedUsers(BOTH_USERS);
    server.security(security);

    stateMachine = new ArcadeStateMachine();
    raft = FakeRaftHAServer.detached(server).leader(true).stateMachine(stateMachine).quorumTimeout(300L)
        .commitIndex(COMMITTED).lastAppliedIndex(COMMITTED);
    plugin = new RecordingPlugin();
    plugin.setRaftHAServer(raft);
    server.returns("getHA", plugin);
    stateMachine.setServer(server);
    stateMachine.setRaftHAServer(raft);
  }

  @AfterEach
  void tearDown() throws IOException {
    stateMachine.close();
    security.stopService();
  }

  @Test
  void aSeedWaitsForTheCommittedEntriesAndCarriesTheUserListTheyLeave() {
    raft.quorumTimeout(30_000L);
    applyTheLastEntryAtRead(4);

    assertThat(seed()).isEmpty();

    assertThat(plugin.users).hasSize(1);
    assertThat(namesIn(plugin.users.getFirst())).containsExactly("first");
    assertThat(plugin.groups).hasSize(1);
    assertThat(plugin.apiTokens).hasSize(1);
  }

  @Test
  void aSeedReportsEveryDocumentAsFailedWhenTheEntriesAreNotAppliedInTime() {
    raft.lastAppliedIndex(COMMITTED - 1);

    assertThat(seed()).containsExactly("users", "groups", "API tokens");
    assertNothingSubmitted();
  }

  /** The check is made for each document: the log can move on while the previous one is being submitted. */
  @Test
  void eachDocumentIsCheckedOnItsOwn() {
    plugin.afterUsers = () -> raft.commitIndex(COMMITTED + 1);

    assertThat(seed()).containsExactly("groups", "API tokens");
    assertThat(plugin.users).hasSize(1);
    assertThat(plugin.groups).isEmpty();
    assertThat(plugin.apiTokens).isEmpty();
  }

  @Test
  void aSeedIsNotRunOnALeaderThatIsNotReady() {
    raft.leaderReady(false);

    assertThatThrownBy(this::seed).isInstanceOf(IllegalStateException.class).hasMessageContaining("ready to serve");
    assertNothingSubmitted();
  }

  @Test
  void aSeedWaitsForTheLeaderToBeReady() {
    raft.quorumTimeout(30_000L).leaderReady(false, false, true);

    assertThat(seed()).isEmpty();
    assertThat(plugin.users).hasSize(1);
  }

  @Test
  void aSeedReportsEveryDocumentAsFailedWhenTheCommitIndexCannotBeRead() {
    raft.commitIndex(-1L);

    assertThat(seed()).containsExactly("users", "groups", "API tokens");
    assertNothingSubmitted();
  }

  @Test
  void aSeedIsNotRunOnANodeThatNoLongerLeads() {
    raft.leader(false);

    assertThatThrownBy(this::seed).isInstanceOf(IllegalStateException.class).hasMessageContaining("ready to serve");
    assertNothingSubmitted();
  }

  @Test
  void theRouteAnswersARetryable503WhileTheLeaderIsNotReady() {
    raft.leaderReady(false);
    assertRetryable(request(ONE_USER));
  }

  /** With the same documents too: a match against a list that is about to change confirms nothing. */
  @Test
  void theRouteAnswersARetryable503WhileEntriesAreStillToBeApplied() {
    raft.lastAppliedIndex(COMMITTED - 1);
    assertRetryable(request(ONE_USER));
    assertRetryable(request(BOTH_USERS));
  }

  /** The caller holds the list the last entry leaves: once this leader applied it too, nothing needs to be submitted. */
  @Test
  void theRouteComparesTheDocumentsAfterTheCommittedEntriesAreApplied() {
    raft.quorumTimeout(30_000L).leaderReady(false, false, true);
    applyTheLastEntryAtRead(3);

    final ExecutionResponse response = request(ONE_USER);

    assertThat(response.getCode()).isEqualTo(200);
    assertThat(new JSONObject(response.getResponse()).getBoolean("upToDate", false)).isTrue();
    assertNothingSubmitted();
  }

  /** The state machine can be replaced while the route waits: the answer depends on the one in force at the end. */
  @Test
  void theRouteReadsTheStateMachineInForceAfterTheWait() throws IOException {
    raft.quorumTimeout(30_000L);
    final ArcadeStateMachine replacement = new ArcadeStateMachine();
    try {
      replacement.setServer(server);
      replacement.setRaftHAServer(raft);
      replacement.getSecurityCatchUp().afterSnapshotInstall(null, null);
      final AtomicInteger seen = new AtomicInteger();
      raft.on("getTrustedAppliedIndex", args -> {
        if (seen.incrementAndGet() < 3)
          return COMMITTED - 1;
        raft.stateMachine(replacement);
        return COMMITTED;
      });

      assertRetryable(request(BOTH_USERS));
    } finally {
      replacement.close();
    }
  }

  // -- helpers ----------------------------------------------------------------------------------------------------

  /** The state machine is one entry behind until the applied index has been read {@code reads} times. */
  private void applyTheLastEntryAtRead(final int reads) {
    final AtomicInteger seen = new AtomicInteger();
    raft.on("getTrustedAppliedIndex", args -> {
      final int read = seen.incrementAndGet();
      if (read < reads)
        return COMMITTED - 1;
      if (read == reads)
        security.applyReplicatedUsers(ONE_USER);
      return COMMITTED;
    });
  }

  private List<String> seed() {
    return stateMachine.seedSecurityNowAndReport("the admission of peer 'arcadedb-3'", 60_000L, false);
  }

  /** A catch-up of a node whose user list is {@code usersOfTheCaller} and whose other documents are this node's. */
  private ExecutionResponse request(final String usersOfTheCaller) {
    final String held = security.getUsersJsonPayload();
    security.applyReplicatedUsers(usersOfTheCaller);
    final String callerFingerprint = security.usersFingerprint();
    security.applyReplicatedUsers(held);

    final JSONObject fingerprints = new JSONObject()
        .put(ReplicatedSecurityFingerprintRepository.USERS, callerFingerprint)
        .put(ReplicatedSecurityFingerprintRepository.GROUPS, security.groupsFingerprint())
        .put(ReplicatedSecurityFingerprintRepository.API_TOKENS, security.apiTokensFingerprint());
    return new PostSecuritySeedHandler(HTTP_SERVERS.of(server), plugin).execute(null, TestServerHelper.securityUser("root"),
        new JSONObject().put("reason", "a restart").put("catchUp", true).put("fingerprints", fingerprints));
  }

  private void assertRetryable(final ExecutionResponse response) {
    assertThat(response.getCode()).isEqualTo(503);
    final JSONObject answer = new JSONObject(response.getResponse());
    assertThat(answer.getBoolean("seeded", true)).isFalse();
    assertThat(answer.getBoolean("upToDate", false)).isFalse();
    assertThat(answer.has("failedSeeds")).as("no document list: the caller asks again").isFalse();
    assertNothingSubmitted();
  }

  private void assertNothingSubmitted() {
    assertThat(plugin.users).isEmpty();
    assertThat(plugin.groups).isEmpty();
    assertThat(plugin.apiTokens).isEmpty();
  }

  private static String users(final String... names) {
    final JSONArray users = new JSONArray();
    for (final String name : names)
      users.put(new JSONObject().put("name", name).put("password", "hash-of-" + name).put("databases", new JSONObject()));
    return users.toString();
  }

  private static List<String> namesIn(final String usersDocument) {
    final JSONArray users = new JSONArray(usersDocument);
    final List<String> names = new ArrayList<>(users.length());
    for (int i = 0; i < users.length(); i++)
      names.add(users.getJSONObject(i).getString("name"));
    return names;
  }

  /** The real plugin, recording the documents instead of submitting them to a log. */
  private static final class RecordingPlugin extends RaftHAPlugin {
    final List<String> users      = new ArrayList<>();
    final List<String> groups     = new ArrayList<>();
    final List<String> apiTokens  = new ArrayList<>();
    Runnable           afterUsers = () -> {
    };

    @Override
    public void replicateSecurityUsers(final String usersJsonArray) {
      users.add(usersJsonArray);
      afterUsers.run();
    }

    @Override
    public void replicateSecurityGroups(final String groupsJson) {
      groups.add(groupsJson);
    }

    @Override
    public void replicateSecurityApiTokens(final String apiTokensJson) {
      apiTokens.add(apiTokensJson);
    }
  }
}
