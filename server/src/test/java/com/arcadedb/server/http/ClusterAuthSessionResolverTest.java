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
package com.arcadedb.server.http;

import com.arcadedb.server.FakeArcadeDBServer;
import com.arcadedb.server.FakeServerSecurity;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.server.security.ServerSecurityUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link ClusterAuthSessionResolver}: what a node does with a token it does not hold, how a
 * copy's lease is renewed, and how a logout reaches the other nodes (issue #7424). The peer is a scripted
 * {@link HAServerPlugin}; the HTTP leg is covered by {@code PostClusterAuthSessionHandlerTest} and the
 * three-node run by {@code ClusterAuthSessionTokenIT} in ha-raft. {@code WouldDial} pins whether a lookup will dial the issuer
 * before it does (issue #9864).
 */
class ClusterAuthSessionResolverTest {
  private static final String TOKEN_FROM_A = "AU-node-a-2af64e60-8455-423a-bc64-ed0e19729f04";

  private volatile long          fakeNow;
  private HttpAuthSessionManager sessions;
  private ScriptedPeer           peer;
  private FakeArcadeDBServer     server;
  private ServerSecurityUser     alice;

  /** A peer whose answers the test scripts: a session, "unknown" (null), or "unreachable" (throws). */
  private static final class ScriptedPeer {
    final AtomicReference<Object> answer  = new AtomicReference<>();
    final List<String>            lookups = new ArrayList<>();
    final List<String>            revoked = new ArrayList<>();

    HAServerPlugin asPlugin() throws IOException {
      final HAServerPlugin plugin = mock(HAServerPlugin.class);
      // doAnswer, not when(): when() would run the interface's default method for real while stubbing.
      doAnswer(invocation -> {
        lookups.add(invocation.getArgument(0) + ":" + invocation.getArgument(1));
        final Object a = answer.get();
        if (a instanceof IOException e)
          throw e;
        return a;
      }).when(plugin).lookupAuthSession(anyString(), anyString());
      doAnswer(invocation -> {
        revoked.add(invocation.getArgument(0));
        return true;
      }).when(plugin).revokeAuthSession(anyString());
      return plugin;
    }
  }

  @BeforeEach
  void setUp() throws IOException {
    fakeNow = 1_000_000L;
    sessions = new HttpAuthSessionManager(30_000L, 0L, 0, 0, "node-b", () -> fakeNow);
    peer = new ScriptedPeer();
    alice = TestServerHelper.securityUser("alice");
    final FakeServerSecurity security = FakeServerSecurity.create();
    security.on("getUser", args -> "alice".equals(args[0]) ? alice : null);
    // Built before the stubbing below opens: a mock created inside thenReturn(...) is a nested stubbing.
    final HAServerPlugin plugin = peer.asPlugin();
    server = FakeArcadeDBServer.create().security(security);
    server.setHA(plugin);
  }

  @AfterEach
  void tearDown() {
    sessions.close();
  }

  private ClusterAuthSessionResolver resolver() {
    return new ClusterAuthSessionResolver(server, sessions);
  }

  @Test
  void tokenVouchedForByItsIssuerBecomesALocalCopy() {
    peer.answer.set(new HAServerPlugin.PeerAuthSession("alice", 900_000L));

    final HttpAuthSession copy = resolver().resolve(TOKEN_FROM_A);

    assertThat(copy).isNotNull();
    assertThat(copy.isRemote()).isTrue();
    assertThat(copy.getIssuer()).isEqualTo("node-a");
    assertThat(copy.getUser()).isSameAs(alice);
    assertThat(copy.getCreatedAt()).isEqualTo(900_000L);
    assertThat(peer.lookups).containsExactly("node-a:" + TOKEN_FROM_A);
    assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).as("the next request hits locally").isSameAs(copy);
  }

  @Test
  void tokenNamingNoIssuerOrThisNodeOrNoClusterIsRefusedWithoutAsking() {
    peer.answer.set(new HAServerPlugin.PeerAuthSession("alice", 0L));
    final ClusterAuthSessionResolver resolver = resolver();

    assertThat(resolver.resolve("AU-2af64e60-8455-423a-bc64-ed0e19729f04")).as("legacy token").isNull();
    assertThat(resolver.resolve("AU-node-b-2af64e60-8455-423a-bc64-ed0e19729f04")).as("own token, so expired").isNull();
    assertThat(peer.lookups).isEmpty();

    server.setHA(null);
    assertThat(resolver.resolve(TOKEN_FROM_A)).as("not clustered").isNull();
    assertThat(peer.lookups).isEmpty();
  }

  @Test
  void issuerThatDoesNotKnowTheTokenIsRememberedSoARepeatCostsNoCall() {
    peer.answer.set(null);
    final ClusterAuthSessionResolver resolver = resolver();

    assertThat(resolver.resolve(TOKEN_FROM_A)).isNull();
    assertThat(resolver.resolve(TOKEN_FROM_A)).isNull();
    assertThat(peer.lookups).as("second miss served from the refusal cache").hasSize(1);
  }

  @Test
  void unreachableIssuerRefusesTheTokenForNow() {
    peer.answer.set(new IOException("connection refused"));

    assertThat(resolver().resolve(TOKEN_FROM_A)).isNull();
    assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).isNull();
  }

  @Test
  void principalTheIssuerNamesMustStillExistHere() {
    peer.answer.set(new HAServerPlugin.PeerAuthSession("dropped-user", 0L));

    assertThat(resolver().resolve(TOKEN_FROM_A)).isNull();
  }

  @Test
  void copyIsServedWithoutAskingUntilTheRenewalIntervalPasses() {
    peer.answer.set(new HAServerPlugin.PeerAuthSession("alice", 0L));
    final ClusterAuthSessionResolver resolver = resolver();
    final HttpAuthSession copy = resolver.resolve(TOKEN_FROM_A);
    peer.lookups.clear();

    fakeNow += sessions.getRemoteRenewalIntervalMs() - 1;
    assertThat(resolver.renew(copy)).isTrue();
    assertThat(peer.lookups).isEmpty();

    fakeNow += 1;
    assertThat(resolver.renew(copy)).isTrue();
    assertThat(peer.lookups).as("lease renewed with the issuer").hasSize(1);
    assertThat(copy.elapsedFromConfirmation()).isZero();
  }

  @Test
  void localSessionNeverAsksAnyone() {
    final HttpAuthSession local = sessions.createSession(alice);
    fakeNow += 10 * sessions.getRemoteRenewalIntervalMs();

    assertThat(resolver().renew(local)).isTrue();
    assertThat(peer.lookups).isEmpty();
  }

  @Test
  void copyIsDroppedWhenTheIssuerNoLongerHoldsTheSession() {
    peer.answer.set(new HAServerPlugin.PeerAuthSession("alice", 0L));
    final ClusterAuthSessionResolver resolver = resolver();
    final HttpAuthSession copy = resolver.resolve(TOKEN_FROM_A);

    peer.answer.set(null);
    fakeNow += sessions.getRemoteRenewalIntervalMs();
    assertThat(resolver.renew(copy)).isFalse();
    assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).isNull();
  }

  @Test
  void copyOutlivesAnUnreachableIssuerForOneIdleTimeoutOnly() {
    peer.answer.set(new HAServerPlugin.PeerAuthSession("alice", 0L));
    final ClusterAuthSessionResolver resolver = resolver();
    final HttpAuthSession copy = resolver.resolve(TOKEN_FROM_A);

    peer.answer.set(new IOException("connection refused"));
    fakeNow += sessions.getRemoteRenewalIntervalMs();
    assertThat(resolver.renew(copy)).as("a blip does not log the user out").isTrue();
    assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).isSameAs(copy);

    fakeNow += sessions.getSessionTimeoutInMs();
    assertThat(resolver.renew(copy)).as("unconfirmed for a whole idle timeout").isFalse();
    assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).isNull();
  }

  @Test
  void sessionForServesAHeldCopyOnlyWhileItsIssuerStillVouchesForIt() {
    peer.answer.set(new HAServerPlugin.PeerAuthSession("alice", 0L));
    final ClusterAuthSessionResolver resolver = resolver();
    final HttpAuthSession copy = resolver.resolve(TOKEN_FROM_A);
    peer.lookups.clear();

    fakeNow += sessions.getRemoteRenewalIntervalMs() - 1;
    assertThat(resolver.sessionFor(TOKEN_FROM_A, false, true)).as("inside its lease").isSameAs(copy);
    assertThat(peer.lookups).isEmpty();

    peer.answer.set(null);
    fakeNow += 1;
    assertThat(resolver.sessionFor(TOKEN_FROM_A, false, true)).as("lease due, the issuer no longer holds it").isNull();
    assertThat(peer.lookups).hasSize(1);
    assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).as("the copy is dropped").isNull();
  }

  @Test
  void sessionForAsksAboutATokenItHoldsNoCopyOfOnlyWhenTheCallerAllowsIt() {
    peer.answer.set(new HAServerPlugin.PeerAuthSession("alice", 0L));
    final ClusterAuthSessionResolver resolver = resolver();

    assertThat(resolver.sessionFor(TOKEN_FROM_A, false, true)).isNull();
    assertThat(peer.lookups).as("a caller that only serves copies already held never asks a peer").isEmpty();
    assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).isNull();

    final HttpAuthSession copy = resolver.sessionFor(TOKEN_FROM_A, true, true);
    assertThat(copy).isNotNull();
    assertThat(copy.isRemote()).isTrue();
    assertThat(peer.lookups).hasSize(1);
  }

  @Test
  void sessionForServesALeaseThatFellDueAsItStandsWhenTheCallerMayNotWaitOnAPeer() {
    peer.answer.set(new HAServerPlugin.PeerAuthSession("alice", 0L));
    final ClusterAuthSessionResolver resolver = resolver();
    final HttpAuthSession copy = resolver.resolve(TOKEN_FROM_A);
    peer.lookups.clear();

    peer.answer.set(null);
    fakeNow += sessions.getRemoteRenewalIntervalMs();
    assertThat(resolver.sessionFor(TOKEN_FROM_A, false, false)).isSameAs(copy);
    assertThat(peer.lookups).isEmpty();
  }

  @Test
  void sessionForServesALocalSessionWithoutAskingAnyone() {
    final HttpAuthSession local = sessions.createSession(alice);
    // Past the renewal interval, still inside the idle limit
    fakeNow += 2 * sessions.getRemoteRenewalIntervalMs();

    assertThat(resolver().sessionFor(local.getToken(), false, true)).isSameAs(local);
    assertThat(peer.lookups).isEmpty();
  }

  @Test
  void logoutFansOutOnlyForClusterAwareTokens() {
    final ClusterAuthSessionResolver resolver = resolver();

    resolver.revoke(TOKEN_FROM_A);
    resolver.revoke("AU-2af64e60-8455-423a-bc64-ed0e19729f04");

    assertThat(peer.revoked).containsExactly(TOKEN_FROM_A);
  }

  // Regression: #9864
  // Authenticating a cluster-issued session token asks the node that issued it - a synchronous HTTP call
  // bounded only by the peer connect timeout - when this node does not hold the session, and again whenever the lease
  // of the copy it holds is due. The HTTP layer has to know that BEFORE the call, to move the request off the Undertow
  // IO thread, and has to know it exactly, or every token-authenticated request pays a thread hand-off.
  // <p>
  // This pins {@link ClusterAuthSessionResolver#wouldDial(String)} against what {@code resolve} and {@code renew}
  // really do, case by case, on a scripted clock: it answers {@code true} exactly when the peer is then asked. It also
  // pins what the two do for a caller that may not dial. The thread the call is made on, through a running server, is
  // {@code ClusterSessionTokenWorkerThreadDispatchTest}.
  @Nested
  class WouldDial {
    private static final String TOKEN_FROM_A = "AU-node-a-2af64e60-8455-423a-bc64-ed0e19729f04";

    private volatile long              fakeNow;
    private HttpAuthSessionManager     sessions;
    private ScriptedAuthSessionPeer    peer;
    private FakeArcadeDBServer         server;
    private ServerSecurityUser         alice;
    private ClusterAuthSessionResolver resolver;

    @BeforeEach
    void setUp() {
      fakeNow = 1_000_000L;
      sessions = new HttpAuthSessionManager(30_000L, 0L, 0, 0, "node-b", () -> fakeNow);
      peer = new ScriptedAuthSessionPeer().vouchesFor("alice");
      alice = TestServerHelper.securityUser("alice");
      final FakeServerSecurity security = FakeServerSecurity.create();
      security.on("getUser", args -> "alice".equals(args[0]) ? alice : null);
      server = FakeArcadeDBServer.create().security(security);
      server.setHA(peer);
      resolver = new ClusterAuthSessionResolver(server, sessions);
    }

    @AfterEach
    void tearDown() {
      sessions.close();
    }

    @Test
    void aTokenAnotherNodeIssuedAndThisNodeDoesNotHoldWouldDial() {
      assertThat(resolver.wouldDial(TOKEN_FROM_A)).isTrue();
      assertThat(peer.lookups()).as("asking whether it would dial must not dial").isEmpty();

      assertThat(resolver.resolve(TOKEN_FROM_A)).isNotNull();
      assertThat(peer.lookups()).as("and it did dial").hasSize(1);
    }

    @Test
    void aTokenThatNamesNoPeerWouldNotDial() {
      final String legacy = "AU-2af64e60-8455-423a-bc64-ed0e19729f04";
      final String ownExpired = "AU-node-b-2af64e60-8455-423a-bc64-ed0e19729f04";

      assertThat(resolver.wouldDial(legacy)).as("a legacy token names no issuer").isFalse();
      assertThat(resolver.wouldDial(ownExpired)).as("this node issued it and no longer holds it").isFalse();
      assertThat(resolver.wouldDial("not-a-token")).isFalse();

      assertThat(resolver.resolve(legacy)).isNull();
      assertThat(resolver.resolve(ownExpired)).isNull();
      assertThat(peer.lookups()).isEmpty();
    }

    @Test
    void nothingWouldDialOnAServerThatIsNotClustered() {
      final HttpAuthSession copy = resolver.resolve(TOKEN_FROM_A);
      fakeNow += sessions.getRemoteRenewalIntervalMs();
      peer.lookups().clear();

      server.setHA(null);

      assertThat(resolver.wouldDial(TOKEN_FROM_A)).as("a copy whose lease is due").isFalse();
      assertThat(resolver.wouldDial("AU-node-c-2af64e60-8455-423a-bc64-ed0e19729f04")).as("an unknown token").isFalse();
      assertThat(resolver.renew(copy)).isTrue();
      assertThat(resolver.resolve("AU-node-c-2af64e60-8455-423a-bc64-ed0e19729f04")).isNull();
      assertThat(peer.lookups()).isEmpty();
    }

    @Test
    void aTokenTheIssuerJustRefusedWouldNotDialAgain() {
      peer.refuses();
      assertThat(resolver.wouldDial(TOKEN_FROM_A)).isTrue();
      assertThat(resolver.resolve(TOKEN_FROM_A)).isNull();

      assertThat(resolver.wouldDial(TOKEN_FROM_A)).as("the refusal is remembered, so a repeat is answered here").isFalse();
      assertThat(resolver.resolve(TOKEN_FROM_A)).isNull();
      assertThat(peer.lookups()).hasSize(1);
    }

    @Test
    void aSessionThisNodeIssuedNeverWouldDial() {
      final HttpAuthSession local = sessions.createSession(alice);
      fakeNow += 10 * sessions.getRemoteRenewalIntervalMs();

      assertThat(resolver.wouldDial(local.token)).isFalse();
      assertThat(resolver.renew(local)).isTrue();
      assertThat(peer.lookups()).isEmpty();
    }

    @Test
    void aCopyWouldDialOnlyOnceItsLeaseIsDue() {
      final HttpAuthSession copy = resolver.resolve(TOKEN_FROM_A);
      peer.lookups().clear();

      fakeNow += sessions.getRemoteRenewalIntervalMs() - 1;
      assertThat(resolver.wouldDial(TOKEN_FROM_A)).as("inside its lease").isFalse();
      assertThat(resolver.renew(copy)).isTrue();
      assertThat(peer.lookups()).isEmpty();

      fakeNow += 1;
      assertThat(resolver.wouldDial(TOKEN_FROM_A)).as("the lease is due").isTrue();
      assertThat(peer.lookups()).as("asking whether it would dial must not dial").isEmpty();
      assertThat(resolver.renew(copy)).isTrue();
      assertThat(peer.lookups()).as("and it did dial").hasSize(1);

      assertThat(resolver.wouldDial(TOKEN_FROM_A)).as("renewed, so inside its lease again").isFalse();
    }

    /**
     * The request that slipped past the hand-off - its lease fell due between the check and the renewal - is served on
     * the lease it has, as it is when the lookups are saturated, and the renewal is left to the next request.
     */
    @Test
    void aLeaseDueOnAThreadThatMayNotDialIsServedAsItStandsAndStaysDue() {
      final HttpAuthSession copy = resolver.resolve(TOKEN_FROM_A);
      peer.lookups().clear();
      fakeNow += sessions.getRemoteRenewalIntervalMs();
      // The issuer no longer holds it: had the renewal run, the copy would have been dropped.
      peer.refuses();

      assertThat(resolver.renew(copy, false)).isTrue();
      assertThat(peer.lookups()).isEmpty();
      assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).isSameAs(copy);
      assertThat(resolver.wouldDial(TOKEN_FROM_A)).as("still due: the next request is handed off and renews it").isTrue();

      assertThat(resolver.renew(copy, true)).as("which is when the revocation lands").isFalse();
      assertThat(sessions.getSessionByToken(TOKEN_FROM_A)).isNull();
    }

    /**
     * The same for a token this node does not hold: refused without asking, and NOT remembered as refused, so the
     * retry - which is handed off - is the one the issuer answers.
     */
    @Test
    void anUnknownTokenOnAThreadThatMayNotDialIsNotJudgedNorRemembered() {
      assertThatThrownBy(() -> resolver.resolve(TOKEN_FROM_A, false)).isInstanceOf(RetryLaterException.class);
      assertThat(peer.lookups()).isEmpty();
      assertThat(resolver.wouldDial(TOKEN_FROM_A)).as("not cached as a refusal").isTrue();

      assertThat(resolver.resolve(TOKEN_FROM_A, true)).isNotNull();
      assertThat(peer.lookups()).hasSize(1);
    }
  }
}
