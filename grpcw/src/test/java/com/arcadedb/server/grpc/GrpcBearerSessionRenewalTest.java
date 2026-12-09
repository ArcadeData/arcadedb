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
package com.arcadedb.server.grpc;

import com.arcadedb.server.FakeArcadeDBServer;
import com.arcadedb.server.FakeServerSecurity;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.server.http.ClusterAuthSessionResolver;
import com.arcadedb.server.http.HttpAuthSession;
import com.arcadedb.server.http.HttpAuthSessionManager;
import com.arcadedb.server.http.ScriptedAuthSessionPeer;
import com.arcadedb.server.security.ServerSecurityUser;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A session token issued by another node of a cluster is served here through a local copy that its issuer confirms
 * every renewal interval and that is dropped once the issuer no longer holds the session. This checks that the gRPC
 * endpoint applies those lease rules to the copies it finds in the shared session manager, as the HTTP endpoint does.
 * <p>
 * Real objects throughout: a session manager, a cluster resolver, an unstarted server whose peer answers as the test
 * scripts it, and the interceptor under test. A copy is installed the way an HTTP request installs it, by resolving the
 * token through the resolver.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GrpcBearerSessionRenewalTest {
  private static final Metadata.Key<String> AUTHORIZATION = Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
  private static final String               TOKEN_FROM_A  = "AU-node-a-2af64e60-8455-423a-bc64-ed0e19729f04";

  private final ScriptedAuthSessionPeer peer = new ScriptedAuthSessionPeer();

  private ServerSecurityUser         alice;
  private FakeServerSecurity         security;
  private FakeArcadeDBServer         server;
  private HttpAuthSessionManager     sessions;
  private ClusterAuthSessionResolver resolver;
  private GrpcAuthInterceptor        interceptor;

  /** A session manager whose copies are due for confirmation with their issuer on every call. */
  private static final class AlwaysDueSessions extends HttpAuthSessionManager {
    AlwaysDueSessions() {
      super(60_000L, 0L, 0, 0, "node-b");
    }

    @Override
    public long getRemoteRenewalIntervalMs() {
      return 0L;
    }
  }

  @BeforeEach
  void setUp() {
    alice = TestServerHelper.securityUser("alice");
    security = FakeServerSecurity.create();
    security.returns("getUsers", Set.of("alice"));
    security.on("getUser", args -> "alice".equals(args[0]) ? alice : null);
    server = FakeArcadeDBServer.create().security(security);
    server.setHA(peer);
  }

  @AfterEach
  void tearDown() {
    sessions.close();
  }

  private void withSessions(final HttpAuthSessionManager manager) {
    sessions = manager;
    resolver = new ClusterAuthSessionResolver(server, sessions);
    interceptor = new GrpcAuthInterceptor(security, sessions, resolver);
  }

  @Test
  void aCopyWhoseIssuerNoLongerHoldsTheSessionIsRefusedAndDropped() {
    withSessions(new AlwaysDueSessions());
    peer.vouchesFor("alice");
    assertThat(resolver.resolve(TOKEN_FROM_A)).as("the copy an HTTP request installed").isNotNull();
    assertThat(callWith(TOKEN_FROM_A).served).as("the issuer still holds it").isTrue();

    peer.refuses();
    final Outcome refused = callWith(TOKEN_FROM_A);

    assertThat(refused.served).isFalse();
    assertThat(refused.status.getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
    assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).as("the copy is dropped").isNull();

    final int lookups = peer.lookups().size();
    final Outcome again = callWith(TOKEN_FROM_A);
    assertThat(again.served).isFalse();
    assertThat(again.status.getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
    assertThat(peer.lookups()).as("nothing left to ask about").hasSize(lookups);
  }

  @Test
  void aCopyWhoseIssuerStillHoldsTheSessionIsServedAfterBeingConfirmed() {
    withSessions(new AlwaysDueSessions());
    peer.vouchesFor("alice");
    final HttpAuthSession copy = resolver.resolve(TOKEN_FROM_A);
    final int lookups = peer.lookups().size();

    final Outcome outcome = callWith(TOKEN_FROM_A);

    assertThat(outcome.served).isTrue();
    assertThat(outcome.status).isNull();
    assertThat(peer.lookups()).as("the due lease was confirmed with the issuer").hasSize(lookups + 1);
    assertThat(peer.lookups().get(peer.lookups().size() - 1).issuer()).isEqualTo("node-a");
    assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).isSameAs(copy);
  }

  @Test
  void aCopyInsideItsLeaseIsServedWithoutAskingTheIssuer() {
    withSessions(new HttpAuthSessionManager(60_000L, 0L, 0, 0, "node-b"));
    peer.vouchesFor("alice");
    assertThat(resolver.resolve(TOKEN_FROM_A)).isNotNull();
    final int lookups = peer.lookups().size();

    // The issuer would refuse it, but the lease holds for a third of the idle timeout: nobody is asked yet
    peer.refuses();
    final Outcome outcome = callWith(TOKEN_FROM_A);

    assertThat(outcome.served).isTrue();
    assertThat(peer.lookups()).hasSize(lookups);
  }

  @Test
  void aTokenThisNodeHoldsNoCopyOfIsRefusedWithoutAskingAPeer() {
    withSessions(new AlwaysDueSessions());
    peer.vouchesFor("alice");

    final Outcome outcome = callWith(TOKEN_FROM_A);

    assertThat(outcome.served).isFalse();
    assertThat(outcome.status.getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
    assertThat(peer.lookups()).as("this endpoint only serves sessions the node already holds").isEmpty();
    assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).isNull();
  }

  @Test
  void aSessionIssuedHereIsServedWithoutAskingAPeer() {
    withSessions(new AlwaysDueSessions());
    final HttpAuthSession local = sessions.createSession(alice);

    final Outcome outcome = callWith(local.getToken());

    assertThat(outcome.served).isTrue();
    assertThat(peer.lookups()).isEmpty();
  }

  @Test
  void theSessionManagerAndTheResolverAreRequiredTogether() {
    withSessions(new AlwaysDueSessions());

    assertThatThrownBy(() -> new GrpcAuthInterceptor(security, sessions, null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new GrpcAuthInterceptor(security, null, resolver)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void aSessionWhosePrincipalWasDroppedIsStillRefusedAndRemoved() {
    withSessions(new AlwaysDueSessions());
    final String token = sessions.createSession(alice).getToken();
    security.on("getUser", args -> null);

    final Outcome outcome = callWith(token);

    assertThat(outcome.served).isFalse();
    assertThat(outcome.status.getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
    assertThat(sessions.getSessionByToken(token)).isNull();
  }

  private Outcome callWith(final String token) {
    final RecordingCall call = new RecordingCall();
    final Metadata headers = new Metadata();
    headers.put(AUTHORIZATION, "Bearer " + token);
    final boolean[] served = { false };

    interceptor.interceptCall(call, headers, (c, h) -> {
      served[0] = true;
      return new ServerCall.Listener<>() {
      };
    });
    return new Outcome(served[0], call.status);
  }

  private record Outcome(boolean served, Status status) {
  }

  private static final class RecordingCall extends ServerCall<ExecuteQueryRequest, ExecuteQueryResponse> {
    private Status status;

    @Override
    public void request(final int numMessages) {
    }

    @Override
    public void sendHeaders(final Metadata headers) {
    }

    @Override
    public void sendMessage(final ExecuteQueryResponse message) {
    }

    @Override
    public void close(final Status status, final Metadata trailers) {
      this.status = status;
    }

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public MethodDescriptor<ExecuteQueryRequest, ExecuteQueryResponse> getMethodDescriptor() {
      return ArcadeDbServiceGrpc.getExecuteQueryMethod();
    }
  }
}
