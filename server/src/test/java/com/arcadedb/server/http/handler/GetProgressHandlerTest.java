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

import com.arcadedb.engine.OperationProgress;
import com.arcadedb.engine.OperationProgressRegistry;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.FakeArcadeDBServer;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.server.UnstartedHttpServers;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.security.ServerSecurityUser;
import org.junit.jupiter.api.extension.RegisterExtension;

import io.undertow.server.HttpServerExchange;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The progress endpoint (issue #5372) returns the running maintenance operations of a database and enforces
 * the per-database authorization model.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class GetProgressHandlerTest {
  @RegisterExtension
  static final UnstartedHttpServers HTTP_SERVERS = new UnstartedHttpServers();

  /**
   * A mocked {@link HttpServer} that also answers {@link HttpServer#getServer()}. The base handler's
   * {@code checkAuthorizationOnDatabase} binds the authenticated principal onto the database's
   * {@code DatabaseContext} so the engine's per-type ACL layer enforces on the ungated handlers
   * (GHSA-c23x-pqcj-7hfm), and that binding reaches through to the server. This fixture owns no database, so
   * {@code existsDatabase} answers false and the binding is correctly skipped; the progress registry these
   * tests drive is server-independent. The binding itself is covered end-to-end, against a real server, by
   * {@code UngatedHandlerPerTypeAclIT}.
   */
  private HttpServer httpServer() {
    final FakeArcadeDBServer server = FakeArcadeDBServer.create();
    server.returns("existsDatabase", false);
    return HTTP_SERVERS.of(server);
  }

  private HttpServerExchange exchangeFor(final String databaseName) {
    final HttpServerExchange exchange = mock(HttpServerExchange.class);
    final Map<String, Deque<String>> params = new HashMap<>();
    if (databaseName != null) {
      final Deque<String> db = new ArrayDeque<>();
      db.add(databaseName);
      params.put("database", db);
    }
    when(exchange.getQueryParameters()).thenReturn(params);
    return exchange;
  }

  private ServerSecurityUser userAuthorizedOn(final String... databases) {
    return TestServerHelper.securityUser("user", databases);
  }

  @Test
  void returnsRunningOperationsForServerAdministrator() {
    final JSONObject json = runningOperationAsSeenBy(TestServerHelper.securityUser("root", "*"));

    assertThat(json.getString("operation", "")).isEqualTo("check database fix");
    assertThat(json.getString("stepName", "")).isEqualTo("Checking vertices 'Account'");
    assertThat(json.getInt("stepIndex", -1)).isEqualTo(3);
    assertThat(json.getInt("totalSteps", -1)).isEqualTo(9);
    assertThat(json.getInt("percentage", -1)).isEqualTo(42);
  }

  /** This fixture holds no open database, so the types a user other than the administrator may read cannot be asked. */
  @Test
  void omitsStepDetailWhenTheReadableTypesAreUnknown() {
    final JSONObject json = runningOperationAsSeenBy(userAuthorizedOn("progressdb"));

    assertThat(json.getString("operation", "")).isEqualTo("check database fix");
    assertThat(json.getString("stepName", "")).isEmpty();
    assertThat(json.getInt("done", -1)).isZero();
    assertThat(json.getInt("total", 0)).isEqualTo(-1);
    assertThat(json.getInt("percentage", 0)).isEqualTo(-1);
    assertThat(json.getInt("stepIndex", -1)).isEqualTo(3);
    assertThat(json.getInt("totalSteps", -1)).isEqualTo(9);
  }

  private JSONObject runningOperationAsSeenBy(final ServerSecurityUser user) {
    final GetProgressHandler handler = new GetProgressHandler(httpServer());

    final OperationProgress op = OperationProgressRegistry.instance().register("progressdb", "check database fix");
    try {
      op.onProgress("Checking vertices 'Account'", 3, 9, 42, 100);

      final ExecutionResponse response = handler.execute(exchangeFor("progressdb"), user, null);

      assertThat(response.getCode()).isEqualTo(200);
      final JSONArray result = new JSONObject(response.getResponse()).getJSONArray("result");
      assertThat(result.length()).isEqualTo(1);
      return result.getJSONObject(0);
    } finally {
      OperationProgressRegistry.instance().unregister(op);
    }
  }

  @Test
  void emptyResultWhenNothingIsRunning() {
    final GetProgressHandler handler = new GetProgressHandler(httpServer());

    final ExecutionResponse response = handler.execute(exchangeFor("idledb"), userAuthorizedOn("*"), null);

    assertThat(response.getCode()).isEqualTo(200);
    assertThat(new JSONObject(response.getResponse()).getJSONArray("result").length()).isEqualTo(0);
  }

  @Test
  void unauthorizedDatabaseIsRejected() {
    final GetProgressHandler handler = new GetProgressHandler(httpServer());

    // The consolidated checkAuthorizationOnDatabase gate throws SecurityException, mapped to HTTP 403 by the
    // base handler's catch chain.
    assertThatThrownBy(() -> handler.execute(exchangeFor("someoneelsesdb"), userAuthorizedOn("progressdb"), null))
        .isInstanceOf(SecurityException.class);
  }

  @Test
  void missingDatabaseParameterIsRejected() {
    final GetProgressHandler handler = new GetProgressHandler(httpServer());

    // A missing database name throws IllegalArgumentException, mapped to HTTP 400 by the base handler.
    assertThatThrownBy(() -> handler.execute(exchangeFor(null), userAuthorizedOn("*"), null))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
