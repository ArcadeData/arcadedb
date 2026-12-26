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
package com.arcadedb.server;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The one builder every peer-to-peer dial starts its request from (code review on PR #7854, issue #9999).
 * <p>
 * Issue #7837 was one dial spelling the credential out by hand and spelling it wrong, and issue #9999 found the sites
 * the first two helpers never reached drifting in three ways. The shape is pinned here once, in both request forms the
 * dials use: the two headers travel together or not at all, a cluster with no token sends neither, and a plain URL on
 * an SSL cluster is said - once per JVM, whichever dial is first.
 */
class PeerRequestTest {

  private static final String PLAIN_URL     = "http://arcadedb-1:2480/api/v1/cluster/capabilities";
  private static final String ENCRYPTED_URL = "https://arcadedb-1:2490/api/v1/cluster/capabilities";

  @BeforeEach
  @AfterEach
  void rearmTheNotice() {
    PeerRequest.rearmForTests();
  }

  private static HttpRequest build(final String clusterToken) {
    return PeerRequest.newRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", clusterToken).GET().build();
  }

  /** The pair a peer authenticates: the token proves the hop, the forwarded user names the principal. */
  @Test
  void aTokenTravelsWithThePrincipalItAuthorizes() {
    final HttpRequest built = build("s3cr3t");

    assertThat(built.uri().toString()).isEqualTo(PLAIN_URL);
    assertThat(built.headers().firstValue(PeerRequest.CLUSTER_TOKEN_HEADER)).hasValue("s3cr3t");
    assertThat(built.headers().firstValue(PeerRequest.FORWARDED_USER_HEADER)).hasValue(PeerRequest.FORWARDED_ROOT_USER);
    assertThat(built.headers().firstValue("Authorization"))
        .as("a cluster token is not a credential that scheme can carry - this is issue #7837")
        .isEmpty();
  }

  /** The header names are the ones AbstractServerHttpHandler reads: a constant that drifted would authenticate nothing. */
  @Test
  void theHeaderNamesAreTheOnesTheReceivingHandlerReads() {
    assertThat(PeerRequest.CLUSTER_TOKEN_HEADER).isEqualTo("X-ArcadeDB-Cluster-Token");
    assertThat(PeerRequest.FORWARDED_USER_HEADER).isEqualTo("X-ArcadeDB-Forwarded-User");
  }

  /** A cluster with no token sends no credentials at all, rather than an unverifiable claim about who. */
  @Test
  void noTokenMeansNeitherHeader() {
    for (final String noToken : new String[] { null, "", "   " }) {
      final HttpRequest built = build(noToken);

      assertThat(built.headers().firstValue(PeerRequest.CLUSTER_TOKEN_HEADER)).isEmpty();
      assertThat(built.headers().firstValue(PeerRequest.FORWARDED_USER_HEADER))
          .as("a principal with no proof of the hop is worth nothing to the handler that reads it")
          .isEmpty();
      assertThat(PeerRequest.hasToken(noToken)).isFalse();
    }
    assertThat(PeerRequest.hasToken("s3cr3t")).isTrue();
  }

  /** The dials that relay the caller's own identity rather than acting for the cluster: the follower's write forward,
   * its termination relay and the verify fan-out (issue #9999 found the overload for this with no production caller). */
  @Test
  void aRelayedIdentityTravelsUnderTheSamePair() {
    final HttpRequest built = PeerRequest.newRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t", "reader")
        .GET().build();

    assertThat(built.headers().firstValue(PeerRequest.CLUSTER_TOKEN_HEADER)).hasValue("s3cr3t");
    assertThat(built.headers().firstValue(PeerRequest.FORWARDED_USER_HEADER)).hasValue("reader");
  }

  /**
   * The {@link HttpURLConnection} form the snapshot download, the resync order and the verify fan-out use. The snapshot
   * download sent the token with no principal (issue #9999, drift 1): the pair is now the same in both forms.
   */
  @Test
  void theConnectionFormCarriesThePairOrNothing() throws Exception {
    final HttpURLConnection withToken = PeerRequest.openConnection(PLAIN_URL, false, PeerRequestTest.class, "testing",
        "s3cr3t", PeerRequest.FORWARDED_ROOT_USER);
    try {
      assertThat(withToken.getRequestProperty(PeerRequest.CLUSTER_TOKEN_HEADER)).isEqualTo("s3cr3t");
      assertThat(withToken.getRequestProperty(PeerRequest.FORWARDED_USER_HEADER)).isEqualTo(PeerRequest.FORWARDED_ROOT_USER);
    } finally {
      withToken.disconnect();
    }

    for (final String noToken : new String[] { null, "", "   " }) {
      final HttpURLConnection without = PeerRequest.openConnection(PLAIN_URL, false, PeerRequestTest.class, "testing",
          noToken, "reader");
      try {
        assertThat(without.getRequestProperty(PeerRequest.CLUSTER_TOKEN_HEADER)).isNull();
        assertThat(without.getRequestProperty(PeerRequest.FORWARDED_USER_HEADER)).isNull();
      } finally {
        without.disconnect();
      }
    }
  }

  /** A plain URL on an SSL cluster is the fallback the notice exists for, in the builder form. */
  @Test
  void aPlainRequestOnAnSslClusterSaysTheNotice() {
    PeerRequest.newRequest(PLAIN_URL, true, PeerRequestTest.class, "testing", "s3cr3t");

    assertThat(PeerRequest.saidForTests()).isTrue();
    assertThat(PeerRequest.sayOnce(PeerRequestTest.class, "testing"))
        .as("said once per JVM, whichever dial was first")
        .isFalse();
  }

  /** And in the connection form, which the dials the old notice never reached use (issue #9999). */
  @Test
  void aPlainConnectionOnAnSslClusterSaysTheNotice() throws Exception {
    PeerRequest.openConnection(PLAIN_URL, true, PeerRequestTest.class, "testing", "s3cr3t", "root").disconnect();

    assertThat(PeerRequest.saidForTests()).isTrue();
  }

  /**
   * A token with no principal is refused, never sent as half a pair nor patched up as root: a dial relaying a caller's
   * identity that lost it must fail rather than act with more authority (PR #10069 review). Without a token the user is
   * not sent at all, so its absence is not an error.
   */
  @Test
  void aTokenWithNoPrincipalIsRefused() throws Exception {
    for (final String noUser : new String[] { null, "", "   " }) {
      assertThatThrownBy(() -> PeerRequest.newRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t", noUser))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("principal");
      assertThatThrownBy(() -> PeerRequest.openConnection(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t", noUser))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("principal");

      final HttpRequest built = PeerRequest.newRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", null, noUser)
          .GET().build();
      assertThat(built.headers().firstValue(PeerRequest.FORWARDED_USER_HEADER)).isEmpty();
    }
  }

  /** The notice is about the token on the wire: a plain dial with no token has none to leak (PR #10069 review). */
  @Test
  void aPlainDialWithNoTokenSaysNothing() throws Exception {
    PeerRequest.newRequest(PLAIN_URL, true, PeerRequestTest.class, "testing", null);
    PeerRequest.openConnection(PLAIN_URL, true, PeerRequestTest.class, "testing", "  ", "root").disconnect();

    assertThat(PeerRequest.saidForTests()).isFalse();
  }

  /** Nothing to say when the dial is encrypted, or when the cluster never asked for SSL. */
  @Test
  void noFallbackNoNotice() throws Exception {
    PeerRequest.newRequest(ENCRYPTED_URL, true, PeerRequestTest.class, "testing", "s3cr3t");
    PeerRequest.newRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t");
    PeerRequest.openConnection(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t", "root").disconnect();

    assertThat(PeerRequest.saidForTests()).isFalse();
  }

  // ------------------------------------------------------------------ the one other shape: a forward that relays the client's own credential

  /**
   * The forward of a Basic or API-token request (issue #7516): the token proves the hop and the client's own header is relayed
   * unchanged, so the leader validates what the client actually sent. The principal header is deliberately absent - asserting a
   * name would make the leader resolve the user by name and silently discard an API token's scopes.
   */
  @Test
  void aRelayedClientCredentialTravelsWithTheHopProofAndNoPrincipal() {
    final HttpRequest built = PeerRequest.newRelayRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t",
        "Basic cm9vdDpwYXNz").GET().build();

    assertThat(built.headers().firstValue(PeerRequest.CLUSTER_TOKEN_HEADER)).hasValue("s3cr3t");
    assertThat(built.headers().firstValue("Authorization")).hasValue("Basic cm9vdDpwYXNz");
    assertThat(built.headers().firstValue(PeerRequest.FORWARDED_USER_HEADER))
        .as("the client's own credential carries the identity, so no principal is asserted beside it").isEmpty();
  }

  /** Without a token there is no hop to prove: only what the client sent goes, and with nothing to relay, nothing. */
  @Test
  void aRelayWithoutATokenCarriesOnlyTheClientCredential() {
    for (final String noToken : new String[] { null, "", "   " }) {
      final HttpRequest relayed = PeerRequest.newRelayRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", noToken,
          "Bearer abc").GET().build();
      assertThat(relayed.headers().firstValue(PeerRequest.CLUSTER_TOKEN_HEADER)).isEmpty();
      assertThat(relayed.headers().firstValue("Authorization")).hasValue("Bearer abc");

      final HttpRequest bare = PeerRequest.newRelayRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", noToken, null)
          .GET().build();
      assertThat(bare.headers().map()).as("nothing to prove and nothing to relay").isEmpty();
    }
  }

  /**
   * The relay is a plain dial like any other: on an SSL cluster it says the notice, once, when it puts the token OR the client's own
   * credential on the wire in clear text. A Basic header relayed with no cluster token configured is just as exposed.
   */
  @Test
  void aPlainRelayOnAnSslClusterSaysTheNotice() {
    PeerRequest.newRelayRequest(ENCRYPTED_URL, true, PeerRequestTest.class, "testing", "s3cr3t", "Basic x");
    assertThat(PeerRequest.saidForTests()).as("encrypted: nothing in clear").isFalse();

    PeerRequest.newRelayRequest(PLAIN_URL, true, PeerRequestTest.class, "testing", null, null);
    assertThat(PeerRequest.saidForTests()).as("neither a token nor a credential: nothing to leak").isFalse();

    PeerRequest.newRelayRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t", "Basic x");
    assertThat(PeerRequest.saidForTests()).as("the cluster never asked for SSL").isFalse();

    PeerRequest.newRelayRequest(PLAIN_URL, true, PeerRequestTest.class, "testing", null, "Basic x");
    assertThat(PeerRequest.saidForTests()).as("no token, but the client's credential goes out in clear").isTrue();

    PeerRequest.rearmForTests();
    PeerRequest.newRelayRequest(PLAIN_URL, true, PeerRequestTest.class, "testing", "s3cr3t", null);
    assertThat(PeerRequest.saidForTests()).as("the token alone").isTrue();
  }

  // ------------------------------------------------------------------ the characters a principal name may have

  /**
   * Names no user can be created under: whitespace at either end or in a run, a control character, a surrogate with no pair. With
   * and without a character outside printable ASCII, so the encoded form is shown not to be a way round the rule.
   */
  private static final String[] NAMES_A_PEER_REQUEST_REFUSES = { "reader ", " reader", "reader  ", "re  ader", "reader\t", "re\tader",
      "reader\n", "reader\r", "re\u0000ader", "re\u007fader", "re\u0085ader", " ", "Zo\u00eb ", "\u00a0Zo\u00eb", "Zo\u00eb\u00a0\u00a0x",
      "Zo\u00eb\n", "re\ud83dader", "reader\ude80" };

  /** Storable names a header cannot carry as written: they travel encoded (issue #13941). */
  private static final String[] NAMES_CARRIED_ENCODED = { "Zo\u00eb", "Jos\u00e9", "Jo\u00e3o", "M\u00fcller", "\u0418\u0432\u0430\u043d",
      "user\u00a0name", "re\u20acader", "\u30e6\u30fc\u30b6\u30fc", "dev\ud83d\ude80ops" };

  /** Names a header carries as written: printable ASCII, a single inner space included. */
  private static final String[] NAMES_A_HEADER_CARRIES = { "reader", "John Smith", "jane.doe@example.com", "o'brien",
      "a-b_c", "~!@#$%^&*()_+{}|:\"<>?" };

  /**
   * A principal name with whitespace at either end or in a run, a control character or a surrogate with no pair is refused where
   * the request is built: a forward that cannot name its principal fails.
   */
  @Test
  void aPrincipalNameWithUnsupportedCharactersIsRefused() {
    for (final String name : NAMES_A_PEER_REQUEST_REFUSES) {
      assertThatThrownBy(() -> PeerRequest.newRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t", name))
          .as("builder form of '%s'", printable(name)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("principal");
      assertThatThrownBy(() -> PeerRequest.openConnection(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t", name))
          .as("connection form of '%s'", printable(name)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("principal");
    }
  }

  @Test
  void aPrincipalNameWithSupportedCharactersIsCarried() throws Exception {
    for (final String name : NAMES_A_HEADER_CARRIES) {
      final HttpRequest built = PeerRequest.newRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t", name).GET()
          .build();
      assertThat(built.headers().firstValue(PeerRequest.FORWARDED_USER_HEADER)).as(printable(name)).hasValue(name);
      assertThat(built.headers().firstValue(PeerRequest.FORWARDED_USER_ENCODED_HEADER)).as(printable(name)).isEmpty();

      final HttpURLConnection connection = PeerRequest.openConnection(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t",
          name);
      try {
        assertThat(connection.getRequestProperty(PeerRequest.FORWARDED_USER_HEADER)).as(printable(name)).isEqualTo(name);
        assertThat(connection.getRequestProperty(PeerRequest.FORWARDED_USER_ENCODED_HEADER)).as(printable(name)).isNull();
      } finally {
        connection.disconnect();
      }
    }
  }

  /**
   * A storable name a header cannot carry as written travels in the encoded header alone, in both request forms, as printable
   * ASCII that reads back as the name (issue #13941). The plain header is absent, so a node that does not know the encoded form
   * finds no principal at all rather than another one.
   */
  @Test
  void aStorableNameAHeaderCannotCarryTravelsEncoded() throws Exception {
    for (final String name : NAMES_CARRIED_ENCODED) {
      final HttpRequest built = PeerRequest.newRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t", name).GET()
          .build();
      assertThat(built.headers().firstValue(PeerRequest.CLUSTER_TOKEN_HEADER)).as(printable(name)).hasValue("s3cr3t");
      assertThat(built.headers().firstValue(PeerRequest.FORWARDED_USER_HEADER)).as(printable(name)).isEmpty();
      final String encoded = built.headers().firstValue(PeerRequest.FORWARDED_USER_ENCODED_HEADER).orElseThrow();
      assertThat(encoded).as(printable(name)).matches("[A-Za-z0-9_-]+");
      assertThat(PeerRequest.forwardedUserOf(null, encoded)).as(printable(name)).isEqualTo(name);

      final HttpURLConnection connection = PeerRequest.openConnection(PLAIN_URL, false, PeerRequestTest.class, "testing", "s3cr3t",
          name);
      try {
        assertThat(connection.getRequestProperty(PeerRequest.FORWARDED_USER_HEADER)).as(printable(name)).isNull();
        assertThat(connection.getRequestProperty(PeerRequest.FORWARDED_USER_ENCODED_HEADER)).as(printable(name)).isEqualTo(encoded);
      } finally {
        connection.disconnect();
      }
    }
  }

  /** What the receiving node reads: the plain header as it is, the encoded one decoded, and nothing it would have to guess. */
  @Test
  void theReceivingSideReadsOneFormOrRefuses() {
    assertThat(PeerRequest.forwardedUserOf(null, null)).isNull();
    assertThat(PeerRequest.forwardedUserOf("reader", null)).isEqualTo("reader");
    // A plain value is never decoded, whatever it looks like
    assertThat(PeerRequest.forwardedUserOf("Wm_Dqw", null)).isEqualTo("Wm_Dqw");
    assertThat(PeerRequest.forwardedUserOf(null, "Wm_Dqw")).isEqualTo("Zo\u00eb");

    final String zoe = Base64.getUrlEncoder().withoutPadding().encodeToString("Zo\u00eb".getBytes(StandardCharsets.UTF_8));
    assertThatThrownBy(() -> PeerRequest.forwardedUserOf("root", zoe)).as("both headers")
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("twice");
    assertThatThrownBy(() -> PeerRequest.forwardedUserOf(null, "Zo\u00eb")).as("not Base64url")
        .isInstanceOf(IllegalArgumentException.class).hasMessageNotContaining("Zo");
    assertThatThrownBy(() -> PeerRequest.forwardedUserOf(null, "")).as("empty").isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> PeerRequest.forwardedUserOf(null,
        Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] { 'Z', (byte) 0xc3 }))).as("not UTF-8")
        .isInstanceOf(IllegalArgumentException.class);
    // An overlong encoding of '/' is not UTF-8 text either
    assertThatThrownBy(() -> PeerRequest.forwardedUserOf(null,
        Base64.getUrlEncoder().withoutPadding().encodeToString(new byte[] { (byte) 0xc0, (byte) 0xaf }))).as("overlong")
        .isInstanceOf(IllegalArgumentException.class);
  }

  /** Without a token the principal is not sent at all, so there is nothing for the receiving node to read differently. */
  @Test
  void aPrincipalNameIsNotCheckedWhenNoCredentialIsSent() throws Exception {
    final HttpRequest built = PeerRequest.newRequest(PLAIN_URL, false, PeerRequestTest.class, "testing", null, "reader ").GET().build();
    assertThat(built.headers().firstValue(PeerRequest.FORWARDED_USER_HEADER)).isEmpty();
  }

  /**
   * Issue #15630: a database name goes into the path of a peer dial as one segment. Whatever the server accepts as a name comes
   * back whole from the path as a peer decodes it, the URL is one a request can be built from, and a name that needs no encoding
   * is written as it always was.
   */
  @Test
  void aDatabaseNameIsOneSegmentOfThePath() {
    for (final String name : new String[] { "orders", "Orders_2026-v1.2", "a b", "a+b", "a#b", "a;b", "a?b", "x%20y", "100%",
        "it's \"quoted\"", "a&b=c", "caffè", "数据库" }) {
      final String segment = PeerRequest.pathSegment(name);
      assertThat(segment).as(name).doesNotContain("/", " ", "+", "#", ";", "?", "\"");

      final HttpRequest built = PeerRequest.newRequest("http://arcadedb-1:2480/api/v1/command/" + segment, false,
          PeerRequestTest.class, "testing", "s3cr3t").GET().build();
      assertThat(built.uri().getPath()).as(name).isEqualTo("/api/v1/command/" + name);
      assertThat(built.uri().getRawQuery()).as(name).isNull();
      assertThat(built.uri().getRawFragment()).as(name).isNull();
    }
    assertThat(PeerRequest.pathSegment("orders")).isEqualTo("orders");
    assertThat(PeerRequest.pathSegment("Orders_2026-v1.2")).isEqualTo("Orders_2026-v1.2");
    assertThat(PeerRequest.pathSegment("a b")).isEqualTo("a%20b");
    assertThat(PeerRequest.pathSegment("x%20y")).isEqualTo("x%2520y");
  }

  static String printable(final String name) {
    final StringBuilder printable = new StringBuilder();
    for (int i = 0; i < name.length(); i++) {
      final char c = name.charAt(i);
      printable.append(c == ' ' ? '_' : c < 0x20 || c > 0x7e ? String.format("\\u%04x", (int) c) : String.valueOf(c));
    }
    return printable.toString();
  }
}
