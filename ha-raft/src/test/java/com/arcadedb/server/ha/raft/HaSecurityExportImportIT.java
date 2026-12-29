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
package com.arcadedb.server.ha.raft;

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.LeaderForwardContext;
import com.arcadedb.server.http.HttpAuthSessionManager;
import com.arcadedb.server.security.SecurityImportMode;
import com.arcadedb.server.security.ServerSecurity;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.server.raftlog.RaftLog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Issue #15716: {@code GET /server/security/export} and {@code POST /server/security/import} on a real three-node cluster. The
 * rules of the document and of the two modes are {@code SecurityExportImportTest}'s and {@code SecurityExportImportIT}'s, on one
 * server: here is where a request runs, and that what it changes reaches every node.
 * <p>
 * An import replaces the whole security of the cluster, so every test starts from the security it found and
 * {@link #restoreTheSecurity()} puts it back. An import that loses its quorum moves the leadership, so it has a cluster of its
 * own: {@link HaSecurityImportIsolationIT}.
 *
 * @author Roberto Franchini (r.franchini@arcadedata.com)
 */
@Tag("slow")
class HaSecurityExportImportIT extends SharedClusterRaftHATest {
  private static final String EXPORT   = "/api/v1/server/security/export";
  private static final String IMPORT   = "/api/v1/server/security/import";
  private static final String PASSWORD = "issue15716password";
  private static final String ROOT     = basic("root", DEFAULT_PASSWORD_FOR_TESTS);

  /** #7559's fingerprint, any will do. */
  private static final String FINGERPRINT = "7f".repeat(32);

  private static final HttpClient HTTP = HttpClient.newBuilder()
      .version(HttpClient.Version.HTTP_1_1)
      .connectTimeout(Duration.ofSeconds(10))
      .build();

  private JSONObject          original;
  private Map<String, Object> originalState;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @BeforeEach
  void rememberTheSecurity() {
    final ServerSecurity security = getServer(requireLeaderIndex()).getSecurity();
    original = security.exportSecurity();
    originalState = stateOf(security);
  }

  @AfterEach
  void restoreTheSecurity() {
    resetTheSecurity(requireLeaderIndex());
  }

  @Test
  @Timeout(180)
  void anExportAndAnImportSentToAFollowerRunOnTheLeaderAndReachEveryNode() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    final Principals principals = createPrincipals(leader);

    final HttpResponse<String> exported = send(follower, "GET", EXPORT, null, "Authorization", ROOT);
    assertThat(exported.statusCode()).as(exported.body()).isEqualTo(200);
    assertThat(exported.headers().allValues("Cache-Control")).containsExactly("no-store");
    assertThat(new JSONObject(exported.body()).toMap()).isEqualTo(
        getServer(leader).getSecurity().exportSecurity().toMap());

    // As on a cluster rebuilt from nothing
    resetTheSecurity(leader);

    final HttpResponse<String> imported = send(follower, "POST", IMPORT + "?mode=merge", exported.body(), "Authorization", ROOT);
    assertThat(imported.statusCode()).as(imported.body()).isEqualTo(200);
    assertThat(imported.headers().allValues("Cache-Control")).containsExactly("no-store");
    final JSONObject counts = new JSONObject(imported.body()).getJSONObject("result");
    assertThat(counts.getInt("users")).as("the created one, and not root")
        .isEqualTo(original.getJSONArray("users").length());
    assertThat(counts.getInt("apiTokens")).isEqualTo(original.getJSONObject("apiTokens").getJSONArray("tokens").length() + 1);

    assertUsableOnEveryNode(principals);
  }

  /**
   * One hop: a request that a peer has already forwarded is refused by a node that is not the leader, and not forwarded again, or a
   * wrong leader address would send it round.
   */
  @Test
  @Timeout(180)
  void bothRoutesRefuseOnAFollowerARequestAPeerAlreadyForwarded() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    final Principals principals = createPrincipals(leader);
    final List<Map<String, Object>> before = stateOfEveryNode();

    // It would remove the user, the group and the token
    assertRefusedAsAlreadyForwarded(asPeer(follower, "root", "POST", IMPORT + "?mode=replace&includeRoot=true", original.toString()));
    final HttpResponse<String> exported = asPeer(follower, "root", "GET", EXPORT, null);
    assertRefusedAsAlreadyForwarded(exported);
    assertThat(exported.body()).doesNotContain(getServer(leader).getSecurity().getUser(principals.user()).getPassword());

    waitForAllServers();
    assertThat(stateOfEveryNode()).isEqualTo(before);
  }

  /** The leader does not take the word of the peer for it: the node that forwards could be another version, or be wrong. */
  @Test
  @Timeout(180)
  void theLeaderRefusesAForwardedRequestOfAUserThatIsNotRoot() throws Exception {
    final int leader = requireLeaderIndex();
    final Principals principals = createPrincipals(leader);
    final List<Map<String, Object>> before = stateOfEveryNode();

    final HttpResponse<String> imported = asPeer(leader, principals.user(), "POST", IMPORT + "?mode=replace&includeRoot=true",
        original.toString());
    final HttpResponse<String> exported = asPeer(leader, principals.user(), "GET", EXPORT, null);

    assertThat(imported.statusCode()).as(imported.body()).isEqualTo(403);
    assertThat(exported.statusCode()).as(exported.body()).isEqualTo(403);
    assertThat(exported.body()).doesNotContain(getServer(leader).getSecurity().getUser(principals.user()).getPassword());
    waitForAllServers();
    assertThat(stateOfEveryNode()).isEqualTo(before);

    // The control: it is the user that is refused, and not the forwarded request
    assertThat(asPeer(leader, "root", "GET", EXPORT, null).statusCode()).isEqualTo(200);
    final HttpResponse<String> asRoot = asPeer(leader, "root", "POST", IMPORT + "?mode=replace", original.toString());
    assertThat(asRoot.statusCode()).as(asRoot.body()).isEqualTo(200);
    awaitOnEveryServer(s -> !s.existsUser(principals.user()), "the import of root removes the user");
  }

  /**
   * During a rolling upgrade a node that cannot read the precondition of a security entry gets entries without one, the form every
   * version applies: the import is made of the same three entries as the single changes, in their older form.
   */
  @Test
  @Timeout(240)
  void anImportReachesEveryNodeWhileOneCannotReadThePrecondition() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    final int lagging = otherThan(leader, follower);
    final Principals principals = createPrincipals(leader);
    final String document = getServer(leader).getSecurity().exportSecurity().toString();
    resetTheSecurity(leader);
    awaitPrecondition(leader, true);

    final RaftHAServer laggingRaft = getRaftPlugin(lagging).getRaftHAServer();
    final Set<String> reduced = new HashSet<>(PeerCapabilities.LOCAL);
    assertThat(reduced.remove(PeerCapabilities.SECURITY_PRECONDITION)).isTrue();
    laggingRaft.setAdvertisedCapabilities(Set.copyOf(reduced));
    try {
      // Probed and answered, and not merely unknown, which withholds the precondition too
      final PeerCapabilityRegistry registry = getRaftPlugin(leader).getRaftHAServer().getPeerCapabilityRegistry();
      await().atMost(60, TimeUnit.SECONDS).until(() -> {
        final PeerCapabilityRegistry.Advertisement seen = registry.freshAdvertisementOf(peerIdForIndex(lagging));
        return seen != null && !seen.capabilities().contains(PeerCapabilities.SECURITY_PRECONDITION);
      });
      awaitPrecondition(leader, false);
      final long baseline = lastRaftLogIndex(getRaftPlugin(leader).getRaftHAServer());

      final HttpResponse<String> imported = send(follower, "POST", IMPORT + "?mode=merge", document, "Authorization", ROOT);

      assertThat(imported.statusCode()).as(imported.body()).isEqualTo(200);
      assertUsableOnEveryNode(principals);
      final List<RaftLogEntryCodec.DecodedEntry> entries = securityEntriesAfter(leader, baseline);
      assertThat(entries).extracting(RaftLogEntryCodec.DecodedEntry::type).containsExactly(RaftLogEntryType.SECURITY_GROUPS_ENTRY,
          RaftLogEntryType.SECURITY_USERS_ENTRY, RaftLogEntryType.SECURITY_API_TOKENS_ENTRY);
      assertThat(entries).extracting(RaftLogEntryCodec.DecodedEntry::securityPrecondition).containsOnlyNulls();
    } finally {
      laggingRaft.setAdvertisedCapabilities(PeerCapabilities.LOCAL);
    }
    awaitPrecondition(leader, true);
  }

  @Test
  @Timeout(180)
  void aReplaceThroughAFollowerEndsTheSessionsOnTheOtherNodesOfTheUsersItRemoves() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    // Neither the node that gets the import nor the one that runs it
    final int other = otherThan(leader, follower);

    final Principals kept = createPrincipals(leader);
    final String document = getServer(leader).getSecurity().exportSecurity().toString();
    final Principals removed = createPrincipals(leader);
    final String keptSession = logIn(other, kept.user());
    final String removedSession = logIn(other, removed.user());
    final HttpAuthSessionManager sessions = getServer(other).getHttpServer().getAuthSessionManager();
    assertThat(statusOf(other, "Bearer " + removedSession)).isEqualTo(200);
    assertThat(sessions.getSessionByToken(removedSession)).isNotNull();

    final HttpResponse<String> imported = send(follower, "POST", IMPORT + "?mode=replace", document, "Authorization", ROOT);
    assertThat(imported.statusCode()).as(imported.body()).isEqualTo(200);

    awaitOnEveryServer(s -> !s.existsUser(removed.user()), "user " + removed.user() + " gone");
    // Closed, and not only refused because its user is unknown: it would come back with a new user of the same name
    await().atMost(30, TimeUnit.SECONDS).until(() -> sessions.getSessionByToken(removedSession) == null);
    assertThat(statusOf(other, "Bearer " + removedSession)).isEqualTo(401);
    for (int i = 0; i < getServerCount(); i++) {
      // One failed login for each node: they are rate limited
      assertThat(statusOf(i, basic(removed.user(), PASSWORD))).as("login of the removed user on server %d", i).isEqualTo(401);
      assertThat(statusOf(i, ROOT)).as("root on server %d", i).isEqualTo(200);
    }
    assertThat(statusOf(other, "Bearer " + keptSession)).as("the session of a user the document holds").isEqualTo(200);
    assertUsableOnEveryNode(kept);
  }

  // -----------------------------------------------------------------------------------------------------------

  /** A user who logs in with {@link #PASSWORD}, the group it is in, and an API token in clear text. */
  private record Principals(String user, String group, String token) {
  }

  /** Creates them as root does, and waits until every node holds them. */
  private Principals createPrincipals(final int leader) throws Exception {
    final String user = uniqueName("issue15716user");
    final String group = uniqueName("issue15716group");
    final String tokenName = uniqueName("issue15716token");

    final HttpResponse<String> savedGroup = send(leader, "POST", "/api/v1/server/groups",
        new JSONObject().put("database", getDatabaseName()).put("name", group).toString(), "Authorization", ROOT);
    assertThat(savedGroup.statusCode()).as(savedGroup.body()).isEqualTo(200);
    final HttpResponse<String> createdUser = send(leader, "POST", "/api/v1/server/users",
        new JSONObject().put("name", user).put("password", PASSWORD)
            .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put(group))).toString(), "Authorization", ROOT);
    assertThat(createdUser.statusCode()).as(createdUser.body()).isEqualTo(201);
    final HttpResponse<String> minted = send(leader, "POST", "/api/v1/server/api-tokens",
        new JSONObject().put("name", tokenName).put("database", getDatabaseName()).toString(), "Authorization", ROOT);
    assertThat(minted.statusCode()).as(minted.body()).isEqualTo(201);

    final Principals principals = new Principals(user, group,
        new JSONObject(minted.body()).getJSONObject("result").getString("token"));
    awaitOnEveryServer(s -> holds(s, principals), "the created principals present");
    return principals;
  }

  private boolean holds(final ServerSecurity security, final Principals principals) {
    return security.existsUser(principals.user()) && security.getApiTokenConfiguration().getToken(principals.token()) != null
        && security.groupsToJSON().getJSONObject("databases").getJSONObject(getDatabaseName(), new JSONObject())
        .getJSONObject("groups", new JSONObject()).has(principals.group());
  }

  /** Waits for the documents first, so that no login is tried, and fails, on a node that is only late. */
  private void assertUsableOnEveryNode(final Principals principals) throws Exception {
    awaitOnEveryServer(s -> holds(s, principals), "the imported principals present");
    for (int i = 0; i < getServerCount(); i++) {
      assertThat(statusOf(i, basic(principals.user(), PASSWORD))).as("password login on server %d", i).isEqualTo(200);
      assertThat(statusOf(i, "Bearer " + principals.token())).as("API token on server %d", i).isEqualTo(200);
    }
  }

  private void resetTheSecurity(final int leader) {
    getServer(leader).getSecurity().importSecurityClusterWide(original, SecurityImportMode.REPLACE, true);
    awaitOnEveryServer(s -> stateOf(s).equals(originalState), "the security this test found in force again");
  }

  /** The three documents a node holds, without the order of their entries. */
  private static Map<String, Object> stateOf(final ServerSecurity security) {
    final Set<Object> users = new HashSet<>();
    for (final JSONObject user : security.usersToJSON())
      users.add(user.toMap());
    final Set<Object> tokens = new HashSet<>();
    for (final JSONObject token : security.getApiTokenConfiguration().listTokens())
      tokens.add(token.toMap());
    return Map.of("users", users, "groups", security.groupsToJSON().toMap(), "tokens", tokens);
  }

  private List<Map<String, Object>> stateOfEveryNode() {
    final List<Map<String, Object>> states = new ArrayList<>(getServerCount());
    for (int i = 0; i < getServerCount(); i++)
      states.add(stateOf(getServer(i).getSecurity()));
    return states;
  }

  private void awaitOnEveryServer(final Predicate<ServerSecurity> condition, final String what) {
    await().alias(what).atMost(30, TimeUnit.SECONDS).until(() -> {
      for (int i = 0; i < getServerCount(); i++)
        if (!condition.test(getServer(i).getSecurity()))
          return false;
      return true;
    });
  }

  /** Waits until {@code serverIndex} sends the precondition of a security entry, or until it withholds it. */
  private void awaitPrecondition(final int serverIndex, final boolean sent) {
    await().alias("precondition sent: " + sent).atMost(60, TimeUnit.SECONDS)
        .until(() -> getRaftPlugin(serverIndex).preconditionEveryPeerCanRead(FINGERPRINT) != null == sent);
  }

  private List<RaftLogEntryCodec.DecodedEntry> securityEntriesAfter(final int serverIndex, final long afterIndex) throws Exception {
    final RaftLog log = getRaftPlugin(serverIndex).getRaftHAServer().getRaftDivision().getRaftLog();
    final List<RaftLogEntryCodec.DecodedEntry> found = new ArrayList<>();
    for (final String entry : securityEntriesInLogAfter(getRaftPlugin(serverIndex).getRaftHAServer(), afterIndex)) {
      final LogEntryProto raw = log.get(Long.parseLong(entry.substring(0, entry.indexOf(':'))));
      found.add(RaftLogEntryCodec.decode(raw.getStateMachineLogEntry().getLogData()));
    }
    return found;
  }

  private int otherThan(final int first, final int second) {
    for (int i = 0; i < getServerCount(); i++)
      if (i != first && i != second)
        return i;
    throw new IllegalStateException("no third server");
  }

  private static void assertRefusedAsAlreadyForwarded(final HttpResponse<String> response) {
    assertThat(response.statusCode()).as(response.body()).isEqualTo(503);
    assertThat(response.body()).contains("already forwarded");
  }

  private String logIn(final int serverIndex, final String user) throws Exception {
    final HttpResponse<String> login = send(serverIndex, "POST", "/api/v1/login", null, "Authorization", basic(user, PASSWORD));
    assertThat(login.statusCode()).as(login.body()).isEqualTo(200);
    return new JSONObject(login.body()).getString("token");
  }

  private int statusOf(final int serverIndex, final String authorization) throws Exception {
    return send(serverIndex, "GET", "/api/v1/databases", null, "Authorization", authorization).statusCode();
  }

  /** As a peer sends a request it forwards: the cluster token, the user it authenticated and the one-hop marker. */
  private HttpResponse<String> asPeer(final int serverIndex, final String user, final String method, final String path,
      final String body) throws Exception {
    return send(serverIndex, method, path, body,
        "X-ArcadeDB-Cluster-Token", getRaftPlugin(serverIndex).getRaftHAServer().getClusterToken(),
        "X-ArcadeDB-Forwarded-User", user,
        LeaderForwardContext.FORWARDED_TO_LEADER_HEADER, "true");
  }

  private HttpResponse<String> send(final int serverIndex, final String method, final String path, final String body,
      final String... headers) throws Exception {
    final HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(getServerHttpUrl(serverIndex, path)))
        .timeout(Duration.ofSeconds(60))
        .headers(headers)
        .method(method, body != null ? HttpRequest.BodyPublishers.ofString(body) : HttpRequest.BodyPublishers.noBody());
    return HTTP.send(request.build(), HttpResponse.BodyHandlers.ofString());
  }

  private static String basic(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
  }
}
