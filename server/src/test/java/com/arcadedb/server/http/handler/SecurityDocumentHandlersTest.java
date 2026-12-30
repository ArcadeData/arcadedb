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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.LeaderForwardContext;
import com.arcadedb.server.http.handler.ReplicaForwardedPrincipalHttpTest.ReplicaStub;
import com.arcadedb.server.security.SecurityBackupDocument;
import com.arcadedb.server.security.SecurityGroupsNotMergeableException;
import com.arcadedb.server.security.ServerSecurityException;
import com.arcadedb.server.security.ServerSecurityUser;
import com.sun.net.httpserver.HttpServer;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.Methods;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15716: what the security export and import do before they run: the check of the transport, which a client on 127.0.0.1
 * cannot fail, and the forward to the leader, here a stub that records what it gets.
 */
class SecurityDocumentHandlersTest extends BaseGraphServerTest {
  private static final String EXPORT = "/api/v1/server/security/export";
  private static final String IMPORT = "/api/v1/server/security/import";

  private final List<String> relayed      = Collections.synchronizedList(new ArrayList<>());
  private volatile int       leaderStatus = 200;
  private volatile String    leaderAnswer = "{}";
  private HttpServer         leader;

  @Override
  protected int getServerCount() {
    return 1;
  }

  @BeforeEach
  void becomeAReplica() throws IOException {
    leader = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 4);
    leader.createContext("/", exchange -> {
      relayed.add(exchange.getRequestMethod() + " " + exchange.getRequestURI() + " "
          + new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
      final byte[] answer = leaderAnswer.getBytes(StandardCharsets.UTF_8);
      exchange.sendResponseHeaders(leaderStatus, answer.length);
      exchange.getResponseBody().write(answer);
      exchange.close();
    });
    leader.start();
    getServer(0).setHA(new ReplicaStub("127.0.0.1:" + leader.getAddress().getPort()));
  }

  @AfterEach
  void leaveTheCluster() {
    LeaderForwardContext.clear();
    getServer(0).setHA(null);
    leader.stop(0);
  }

  // ------------------------------------------------------------------------------------------------------------------ TRANSPORT

  /** Also with the setting of the token creation off, its default: that one is off for Studio, which does not call these routes. */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aCleartextRemoteClientIsAlwaysRefusedBeforeAnythingIsForwarded(final boolean requiredForTokens) throws Exception {
    requireSecureTransportForTokens(requiredForTokens);
    final List<String> lines = Collections.synchronizedList(new ArrayList<>());
    final Logger previous = LogManager.instance().getLogger();
    final String exportRefusal;
    final String importRefusal;
    try {
      LogManager.instance().setLogger(new SecurityLines(lines));
      exportRefusal = refusalOf(exporter().execute(exchange("http", remote()), root(), null));
      importRefusal = refusalOf(importer().execute(exchange("http", remote()), root(), new JSONObject()));
    } finally {
      LogManager.instance().setLogger(previous);
    }

    assertThat(exportRefusal).startsWith("The security document can only be exported over HTTPS or from a loopback client");
    assertThat(importRefusal).startsWith("The security document can only be imported over HTTPS or from a loopback client");
    assertThat(List.of(exportRefusal, importRefusal)).allSatisfy(refusal -> assertThat(refusal).doesNotContain("token would")
        .doesNotContain(GlobalConfiguration.SERVER_API_TOKEN_REQUIRE_SECURE_TRANSPORT.getKey())
        .contains(GlobalConfiguration.SERVER_API_TOKEN_TRUSTED_PROXIES.getKey()));
    assertThat(relayed).isEmpty();
    assertThat(lines).hasSize(2);
    assertThat(lines.getFirst()).startsWith("INFO Security export refused (transport): user 'root'").contains("198.51.100.7");
    assertThat(lines.getLast()).startsWith("INFO Security import refused (transport): user 'root'").contains("198.51.100.7");
  }

  @Test
  void aRefusalOfTheHopBetweenTwoNodesNamesTheHop() throws Exception {
    LeaderForwardContext.markAlreadyForwarded();

    final String exportRefusal = refusalOf(exporter().execute(exchange("http", remote()), root(), null));
    final String importRefusal = refusalOf(importer().execute(exchange("http", remote()), root(), new JSONObject()));

    assertThat(exportRefusal).contains("this export reached the cluster leader from another node");
    assertThat(importRefusal).contains("this import reached the cluster leader from another node");
    assertThat(List.of(exportRefusal, importRefusal)).allSatisfy(refusal -> assertThat(refusal)
        .contains("the document would cross the network")
        .doesNotContain(GlobalConfiguration.SERVER_API_TOKEN_REQUIRE_SECURE_TRANSPORT.getKey()));
  }

  /** Refused before the leader is dialed: by the time the leader refuses, the hashes have crossed the network. */
  @Test
  void anImportIsNotSentToTheLeaderOverAnUnsafeConnection() throws Exception {
    // Reserved for documentation (RFC 5737): nothing answers there
    getServer(0).setHA(new ReplicaStub("192.0.2.1:2480"));

    assertThat(refusalOf(importer().execute(exchange("https", remote()), root(), new JSONObject())))
        .contains("this import would be forwarded to the cluster leader").contains("the document would cross the network")
        .doesNotContain(GlobalConfiguration.SERVER_API_TOKEN_REQUIRE_SECURE_TRANSPORT.getKey());
  }

  /** A plain connection to this machine is safe only when it goes there: a proxy of the JVM can be on another one. */
  @Test
  void aForwardToALeaderOnThisMachineDoesNotGoThroughTheProxyOfTheJvm() throws Exception {
    final List<String> proxied = Collections.synchronizedList(new ArrayList<>());
    final HttpServer proxy = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 4);
    proxy.createContext("/", exchange -> {
      proxied.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
      exchange.sendResponseHeaders(200, -1);
      exchange.close();
    });
    proxy.start();
    final Map<String, String> settings = Map.of("http.proxyHost", "127.0.0.1", "http.proxyPort",
        String.valueOf(proxy.getAddress().getPort()), "http.nonProxyHosts", "");
    final Map<String, String> previous = new HashMap<>();
    settings.forEach((key, value) -> previous.put(key, System.setProperty(key, value)));
    try {
      assertThat(importer().execute(exchange("https", remote()), root(), new JSONObject()).getCode()).isEqualTo(200);
      assertThat(exporter().execute(exchange("https", remote()), root(), null).getCode()).isEqualTo(200);
    } finally {
      previous.forEach((key, value) -> {
        if (value == null)
          System.clearProperty(key);
        else
          System.setProperty(key, value);
      });
      proxy.stop(0);
    }

    assertThat(proxied).isEmpty();
    assertThat(relayed).hasSize(2);
  }

  @Test
  void aSafeTransportGoesOn() throws Exception {
    assertThat(importer().execute(exchange("https", remote()), root(), new JSONObject()).getCode()).isEqualTo(200);
    assertThat(exporter().execute(exchange("https", remote()), root(), null).getCode()).isEqualTo(200);
    assertThat(exporter().execute(exchange("http", new InetSocketAddress("127.0.0.1", 51234)), root(), null).getCode())
        .isEqualTo(200);
    assertThat(relayed).hasSize(3);
  }

  /** Whoever is not root learns nothing about the transport, and is not forwarded. */
  @Test
  void rootIsCheckedFirst() {
    final ServerSecurityUser other = getServer(0).getSecurity().createUser(new JSONObject().put("name", "alice")
        .put("password", getServer(0).getSecurity().encodePassword("alice-password")).put("databases", new JSONObject()));
    try {
      assertThatThrownBy(() -> exporter().execute(exchange("http", remote()), other, null))
          .isInstanceOf(ServerSecurityException.class);
      assertThatThrownBy(() -> importer().execute(exchange("http", remote()), other, new JSONObject()))
          .isInstanceOf(ServerSecurityException.class);
      assertThat(relayed).isEmpty();
    } finally {
      getServer(0).setHA(null);
      getServer(0).getSecurity().dropUser("alice");
    }
  }

  // -------------------------------------------------------------------------------------------------------------------- FORWARD

  @Test
  void aReplicaForwardsTheExportAndForbidsStoringTheAnswer() throws Exception {
    leaderAnswer = "{\"version\":1}";

    final HttpResponse<String> answer = send("GET", EXPORT, null);

    assertThat(answer.statusCode()).isEqualTo(200);
    assertThat(answer.body()).isEqualTo(leaderAnswer);
    assertThat(answer.headers().allValues("Cache-Control")).as("the leader's own header is not relayed").containsExactly("no-store");
    assertThat(relayed).containsExactly("GET " + EXPORT + " ");
  }

  @Test
  void aReplicaForwardsTheImportWithItsOptionsAndRelaysAnIncompleteOne() throws Exception {
    leaderStatus = 503;
    leaderAnswer = new JSONObject().put("error", "incomplete").put("applied", new JSONArray().put("groups")).toString();

    final List<String> lines = Collections.synchronizedList(new ArrayList<>());
    final Logger previous = LogManager.instance().getLogger();
    final HttpResponse<String> answer;
    try {
      LogManager.instance().setLogger(new SecurityLines(lines));
      // Not a document: the leader is the one that says so
      answer = send("POST", IMPORT + "?mode=replace&includeRoot=true", "{\"version\":7}");
    } finally {
      LogManager.instance().setLogger(previous);
    }

    assertThat(answer.statusCode()).isEqualTo(503);
    assertThat(answer.body()).isEqualTo(leaderAnswer);
    assertThat(answer.headers().allValues("Cache-Control")).containsExactly("no-store");
    assertThat(relayed).containsExactly("POST " + IMPORT + "?mode=replace&includeRoot=true {\"version\":7}");
    assertThat(lines).singleElement().asString()
        .startsWith("INFO Security import forwarded to the leader (status 503): user 'root'")
        .contains("mode replace").contains("includeRoot true");
  }

  // --------------------------------------------------------------------------------------------------------------------- LEADER

  /** Nothing was submitted, so the answer is the one of a group change refused for the same reason, and not a partial import. */
  @Test
  void anImportTheClusterIsNotReadyForIsAnsweredAsAGroupChange() throws Exception {
    getServer(0).setHA(new NotReadyLeaderStub());
    final String document = getServer(0).getSecurity().exportSecurity().toString();
    final List<String> lines = Collections.synchronizedList(new ArrayList<>());
    final Logger previous = LogManager.instance().getLogger();
    final HttpResponse<String> groupChange = send("POST", "/api/v1/server/groups",
        new JSONObject().put("database", "graph").put("name", "editors").toString());
    final HttpResponse<String> answer;
    try {
      LogManager.instance().setLogger(new SecurityLines(lines));
      answer = send("POST", IMPORT + "?mode=merge", document);
    } finally {
      LogManager.instance().setLogger(previous);
    }

    assertThat(answer.statusCode()).as(answer.body()).isEqualTo(409).isEqualTo(groupChange.statusCode());
    final JSONObject body = new JSONObject(answer.body());
    for (final String field : List.of("error", "detail", "exception", "exceptionArgs"))
      assertThat(body.getString(field)).as(field).isEqualTo(new JSONObject(groupChange.body()).getString(field));
    assertThat(body.getString("exception")).isEqualTo(ClusterCapabilityNotReadyException.class.getName());
    assertThat(body.getString("exceptionArgs")).isEqualTo("security-groups-entry|arcadedb2");
    assertThat(answer.headers().allValues("Cache-Control")).containsExactly("no-store");
    assertThat(lines).hasSize(1);
    assertThat(lines.getFirst()).startsWith("INFO Security import refused (cluster not ready): user 'root'").contains("mode merge");
  }

  /**
   * The groups in force hold, for a database of the document, an entry the merge cannot read. It was a 503 "run the same import
   * again", which failed again: now a 409 that names the database, and nothing is changed.
   */
  // Regression: #16287 a merge the groups in force cannot take is a 409 that names the database, not a retryable 503
  @ParameterizedTest
  @ValueSource(strings = { "[]", "{\"groups\":[]}" })
  void aMergeTheGroupsInForceCannotTakeIsAConflictThatNamesTheDatabase(final String malformed) throws Exception {
    getServer(0).setHA(null);
    final String original = getServer(0).getSecurity().getGroupsJsonPayload();
    final JSONObject document = getServer(0).getSecurity().exportSecurity();
    document.getJSONObject("groups").getJSONObject("databases")
        .put("graph", new JSONObject().put("groups", new JSONObject().put("editors",
            document.getJSONObject("groups").getJSONObject("databases").getJSONObject("*").getJSONObject("groups")
                .getJSONObject("admin").copy())));
    document.getJSONArray("users").put(new JSONObject().put("name", "alice"));
    final JSONObject stored = new JSONObject(original);
    stored.getJSONObject("databases").put("graph", new JSONObject("{\"entry\":" + malformed + "}").get("entry"));

    final List<String> lines = Collections.synchronizedList(new ArrayList<>());
    final Logger previous = LogManager.instance().getLogger();
    try {
      getServer(0).getSecurity().applyReplicatedGroups(stored.toString());
      final String before = getServer(0).getSecurity().exportSecurity().toString();
      LogManager.instance().setLogger(new SecurityLines(lines));

      final HttpResponse<String> answer = send("POST", IMPORT + "?mode=merge", document.toString());

      LogManager.instance().setLogger(previous);
      assertThat(answer.statusCode()).as(answer.body()).isEqualTo(409);
      final JSONObject body = new JSONObject(answer.body());
      assertThat(body.getString("exception")).isEqualTo(SecurityGroupsNotMergeableException.class.getName());
      assertThat(body.getString("detail")).contains("nothing was changed", "server-groups.json", "database 'graph'",
          "not in the imported document");
      assertThat(body.has("applied")).as("not the body of an incomplete import").isFalse();
      assertThat(answer.headers().allValues("Cache-Control")).containsExactly("no-store");
      assertThat(lines).singleElement().asString()
          .startsWith("INFO Security import refused (groups in force not mergeable): user 'root'").contains("mode merge");
      assertThat(getServer(0).getSecurity().exportSecurity().toString()).isEqualTo(before);
      assertThat(getServer(0).getSecurity().existsUser("alice")).isFalse();

      // A replace does not read the groups in force
      final HttpResponse<String> replaced = send("POST", IMPORT + "?mode=replace", document.toString());
      assertThat(replaced.statusCode()).as(replaced.body()).isEqualTo(200);
      assertThat(getServer(0).getSecurity().existsUser("alice")).isTrue();
    } finally {
      LogManager.instance().setLogger(previous);
      getServer(0).getSecurity().applyReplicatedGroups(original);
      if (getServer(0).getSecurity().existsUser("alice"))
        getServer(0).getSecurity().dropUser("alice");
    }
  }

  // Regression: #16287 a follower relays the refusal of the leader as it is, and does not send the import again
  @Test
  void aReplicaRelaysTheRefusalOfAMergeOnce() throws Exception {
    leaderStatus = 409;
    leaderAnswer = new JSONObject().put("error", "The groups in force on this server cannot be merged with the security document")
        .put("exception", SecurityGroupsNotMergeableException.class.getName()).toString();

    final HttpResponse<String> answer = send("POST", IMPORT + "?mode=merge", "{\"version\":1}");

    assertThat(answer.statusCode()).isEqualTo(409);
    assertThat(answer.body()).isEqualTo(leaderAnswer);
    assertThat(relayed).as("sent to the leader once").hasSize(1);
  }

  /** The leader of a cluster with a peer that has not proved it can decode the group entry. */
  private static final class NotReadyLeaderStub extends ReplicaStub {
    private NotReadyLeaderStub() {
      super(null);
    }

    @Override
    public boolean isLeader() {
      return true;
    }

    @Override
    public boolean replicateSecurityGroups(final String groupsJson, final String expectedFingerprint) {
      throw new ClusterCapabilityNotReadyException("peer(s) [arcadedb2] have not advertised the capability",
          "security-groups-entry", List.of("arcadedb2"));
    }
  }

  // --------------------------------------------------------------------------------------------------------------------- EXPORT

  /** The loader of the groups file accepts these entries: the warning names them, and what counts the groups must not fail on them. */
  @Test
  void anExportWithGroupEntriesThatAreNotObjectsSucceedsAndNamesThem() throws Exception {
    getServer(0).setHA(null);
    final String original = getServer(0).getSecurity().getGroupsJsonPayload();
    final JSONObject stored = new JSONObject(original);
    final int groups = SecurityBackupDocument.countGroups(stored);
    stored.getJSONObject("databases").put("anArray", new JSONArray()).put("aText", "x")
        .put("groupsArray", new JSONObject().put("groups", new JSONArray().put("y")))
        .put("oneOfTwo", new JSONObject().put("groups", new JSONObject().put("good", new JSONObject()).put("bad", new JSONArray())));
    final List<String> lines = Collections.synchronizedList(new ArrayList<>());
    final Logger previous = LogManager.instance().getLogger();
    try {
      getServer(0).getSecurity().applyReplicatedGroups(stored.toString());
      LogManager.instance().setLogger(new SecurityLines(lines));

      final ExecutionResponse answer = exporter().execute(exchange("https", remote()), root(), null);

      assertThat(answer.getCode()).isEqualTo(200);
      assertThat(new JSONObject(answer.getResponse()).getJSONObject("groups").getJSONObject("databases").toMap())
          .isEqualTo(stored.getJSONObject("databases").toMap());
    } finally {
      LogManager.instance().setLogger(previous);
      getServer(0).getSecurity().applyReplicatedGroups(original);
    }

    assertThat(lines).hasSize(2);
    assertThat(lines.getFirst()).startsWith("WARNING The exported security document holds entries that an import refuses")
        .contains("'anArray'", "'aText'", "'groupsArray'", "'oneOfTwo' group 'bad'");
    assertThat(lines.getLast()).startsWith("INFO Security export completed").contains("groups " + (groups + 1) + ",");
  }

  /** The audit lines and the warning of the export, each after its level. */
  private record SecurityLines(List<String> lines) implements Logger {
    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable e, final String context,
        final Object a1, final Object a2, final Object a3, final Object a4, final Object a5, final Object a6, final Object a7,
        final Object a8, final Object a9, final Object a10, final Object a11, final Object a12, final Object a13, final Object a14,
        final Object a15, final Object a16, final Object a17) {
      log(requester, level, message, e, context, new Object[] { a1, a2, a3, a4, a5, a6, a7, a8 });
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable e, final String context,
        final Object... args) {
      if (message.startsWith("Security %s ") || message.startsWith("The exported security document"))
        lines.add(level + " " + message.formatted(args));
    }

    @Override
    public void flush() {
    }
  }

  private HttpResponse<String> send(final String method, final String path, final String body) throws Exception {
    try (final HttpClient client = HttpClient.newHttpClient()) {
      return client.send(HttpRequest.newBuilder(URI.create(getServerHttpUrl(0, path)))
          .header("Authorization", "Basic " + Base64.getEncoder()
              .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
          .method(method, body != null ? HttpRequest.BodyPublishers.ofString(body) : HttpRequest.BodyPublishers.noBody())
          .build(), HttpResponse.BodyHandlers.ofString());
    }
  }

  private GetSecurityExportHandler exporter() {
    return new GetSecurityExportHandler(getServer(0).getHttpServer());
  }

  private PostSecurityImportHandler importer() {
    return new PostSecurityImportHandler(getServer(0).getHttpServer());
  }

  private ServerSecurityUser root() {
    return getServer(0).getSecurity().getUser("root");
  }

  private void requireSecureTransportForTokens(final boolean required) {
    getServer(0).getConfiguration().setValue(GlobalConfiguration.SERVER_API_TOKEN_REQUIRE_SECURE_TRANSPORT, required);
  }

  private static String refusalOf(final ExecutionResponse response) {
    assertThat(response).isNotNull();
    assertThat(response.getCode()).isEqualTo(412);
    return new JSONObject(response.getResponse()).getString("error");
  }

  private static HttpServerExchange exchange(final String scheme, final InetSocketAddress peer) {
    final HttpServerExchange exchange = new HttpServerExchange(null);
    exchange.setRequestMethod(Methods.GET);
    exchange.setRequestScheme(scheme);
    exchange.setSourceAddress(peer);
    exchange.setRequestPath(EXPORT);
    return exchange;
  }

  private static InetSocketAddress remote() {
    return new InetSocketAddress("198.51.100.7", 51234);
  }
}
