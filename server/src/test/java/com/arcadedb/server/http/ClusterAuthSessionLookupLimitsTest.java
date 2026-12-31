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
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.server.security.ServerSecurityUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * How many questions to the node that issued a token can be in flight at once, what a token that finds no room is
 * answered, and when a logout of another node's session counts as done. Lookups are kept in flight by asking the next
 * one from inside the previous one, on the calling thread, so every case is deterministic.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ClusterAuthSessionLookupLimitsTest {
  private volatile long              fakeNow;
  private HttpAuthSessionManager     sessions;
  private ScriptedAuthSessionPeer    peer;
  private ServerSecurityUser         alice;
  private ClusterAuthSessionResolver resolver;

  /** One lookup: which issuer the token names and who asks. */
  private record Request(String issuer, String client) {
  }

  @BeforeEach
  void setUp() {
    fakeNow = 1_000_000L;
    sessions = new HttpAuthSessionManager(30_000L, 0L, 0, 0, "node-b", () -> fakeNow);
    peer = new ScriptedAuthSessionPeer().vouchesFor("alice");
    alice = TestServerHelper.securityUser("alice");
    final FakeServerSecurity security = FakeServerSecurity.create();
    security.on("getUser", args -> "alice".equals(args[0]) ? alice : null);
    final FakeArcadeDBServer server = FakeArcadeDBServer.create().security(security);
    server.setHA(peer);
    resolver = new ClusterAuthSessionResolver(server, sessions);
  }

  @AfterEach
  void tearDown() {
    sessions.close();
  }

  @Test
  void oneIssuerGetsOnlyPartOfTheRoom() {
    assertThat(heldUntilRefused(i -> new Request("node-a", "client-" + i)))
        .isEqualTo(ClusterAuthSessionResolver.MAX_LOOKUPS_PER_ISSUER);
  }

  @Test
  void oneClientGetsOnlyPartOfTheRoomOfAnIssuer() {
    assertThat(heldUntilRefused(i -> new Request("node-a", "client")))
        .isEqualTo(ClusterAuthSessionResolver.MAX_LOOKUPS_PER_CLIENT_AND_ISSUER);
  }

  @Test
  void oneClientGetsOnlyPartOfTheRoomAcrossIssuers() {
    assertThat(heldUntilRefused(i -> new Request("node-" + i, "client")))
        .isEqualTo(ClusterAuthSessionResolver.MAX_LOOKUPS_PER_CLIENT);
  }

  @Test
  void theTotalStaysLimited() {
    assertThat(heldUntilRefused(i -> new Request("node-" + i, "client-" + i)))
        .isEqualTo(ClusterAuthSessionResolver.MAX_CONCURRENT_LOOKUPS);
  }

  @Test
  void aFullIssuerLeavesRoomForTheOthersAndATokenRefusedForRoomIsNotRemembered() {
    final String waiting = token("node-a");
    whileIssuerRoomIsFull("node-a", () -> {
      assertThatThrownBy(() -> resolver.resolve(waiting, true, "other"))
          .isInstanceOfSatisfying(RetryLaterException.class, e -> assertThat(e.getRetryAfterSeconds()).isPositive());
      assertThat(resolver.resolve(token("node-c"), true, "other")).isNotNull();
    });

    assertThat(resolver.resolve(waiting, true, "other")).isNotNull();
  }

  @Test
  void firstLookupsDoNotTakeTheRoomOfRenewals() {
    final HttpAuthSession copy = resolver.resolve(token("node-a"));
    fakeNow += sessions.getRemoteRenewalIntervalMs();

    whileIssuerRoomIsFull("node-a", () -> {
      peer.lookups().clear();
      assertThat(resolver.renew(copy)).isTrue();
      assertThat(peer.lookups()).as("the issuer was asked").hasSize(1);
    });
  }

  @Test
  void aCopyThatCannotBeRenewedForWantOfRoomIsNotServedPastTheIdleLimit() {
    final List<HttpAuthSession> copies = new ArrayList<>();
    for (int i = 0; i <= ClusterAuthSessionResolver.MAX_LOOKUPS_PER_ISSUER; i++)
      copies.add(resolver.resolve(token("node-a")));
    fakeNow += sessions.getRemoteRenewalIntervalMs();

    final HttpAuthSession last = copies.removeLast();
    final boolean[] checked = new boolean[1];
    peer.whenAsked(new Runnable() {
      @Override
      public void run() {
        if (!copies.isEmpty()) {
          resolver.renew(copies.removeLast());
          return;
        }
        peer.whenAsked(null);
        assertThat(resolver.renew(last)).as("inside the idle limit the copy is served as it stands").isTrue();
        fakeNow += sessions.getSessionTimeoutInMs();
        assertThatThrownBy(() -> resolver.renew(last)).isInstanceOf(RetryLaterException.class);
        checked[0] = true;
      }
    });
    resolver.renew(copies.removeLast());

    assertThat(checked[0]).isTrue();
  }

  @Test
  void aLogoutTheIssuerDidNotConfirmKeepsTheCopySoItCanBeRepeated() {
    final String token = token("node-a");
    final HttpAuthSession copy = resolver.resolve(token);
    peer.confirmsLogout(false);

    assertThat(resolver.revoke(token)).isFalse();
    assertThat(sessions.getSessionByToken(token)).isSameAs(copy);

    peer.confirmsLogout(true);
    assertThat(resolver.revoke(token)).isTrue();
    assertThat(sessions.getSessionByToken(token)).isNull();
    assertThat(peer.revocations()).containsExactly(token, token);
  }

  @Test
  void aLogoutOfASessionIssuedHereNeedsNoConfirmation() {
    final String token = sessions.createSession(alice).token;
    peer.confirmsLogout(false);

    assertThat(resolver.revoke(token)).isTrue();
    assertThat(sessions.getSessionByToken(token)).isNull();
  }

  /** Runs {@code action} while the lookups addressed to {@code issuer} take all the room that issuer has. */
  private void whileIssuerRoomIsFull(final String issuer, final Runnable action) {
    final int[] held = new int[1];
    final boolean[] ran = new boolean[1];
    peer.whenAsked(new Runnable() {
      @Override
      public void run() {
        if (++held[0] < ClusterAuthSessionResolver.MAX_LOOKUPS_PER_ISSUER)
          resolver.resolve(token(issuer), true, "client-" + held[0]);
        else {
          peer.whenAsked(null);
          action.run();
          ran[0] = true;
        }
      }
    });
    resolver.resolve(token(issuer), true, "client-0");
    assertThat(ran[0]).isTrue();
  }

  /** How many of the requests are in flight together before one is turned away. */
  private int heldUntilRefused(final IntFunction<Request> requests) {
    final int[] held = new int[1];
    peer.whenAsked(() -> {
      final Request next = requests.apply(++held[0]);
      resolver.resolve(token(next.issuer()), true, next.client());
    });
    final Request first = requests.apply(0);
    assertThatThrownBy(() -> resolver.resolve(token(first.issuer()), true, first.client()))
        .isInstanceOf(RetryLaterException.class);
    peer.whenAsked(null);
    return held[0];
  }

  private static String token(final String issuer) {
    return "AU-" + issuer + "-" + UUID.randomUUID();
  }
}
