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
package com.arcadedb.server;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.log.LogManager;
import com.arcadedb.remote.RemoteHttpComponent;
import com.arcadedb.server.security.UserNameCheck;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpRequest;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;

/**
 * The one way a peer-to-peer dial starts its request (issues #9999, #10068): the credential it presents and the notice it owes the
 * operator when it goes out in clear text, in one place. It serves the dials of the {@code ha-raft} module and the ones of this
 * module (the follower-to-leader forwards of a command and of a batch, the support peer query) alike, which is why it lives here:
 * {@code ha-raft} depends on {@code server} and not the other way round.
 * <p>
 * <b>The credential.</b> Two headers that only mean anything together. {@value #CLUSTER_TOKEN_HEADER} proves the HOP - it is the
 * shared secret only cluster members hold - and that is all it proves; {@value #FORWARDED_USER_HEADER} names the principal, and
 * {@code AbstractServerHttpHandler} reads it only inside the branch a valid token opens. Sent apart, the first is a hop with no
 * identity and the second is a claim with no proof. A blank or absent token attaches NEITHER: the correct request for a cluster
 * configured without one carries no credentials at all, which a server that does not require authentication accepts and one that
 * does refuses.
 * <p>
 * <b>The two forms of the principal</b> (issue #13941). A header value is read back as it was written only when it is printable
 * ASCII: anything else arrives as another string, or cannot be sent at all. A name made of printable ASCII travels as it is in
 * {@value #FORWARDED_USER_HEADER}, the form every release reads. Any other name a user can be stored under travels in
 * {@value #FORWARDED_USER_ENCODED_HEADER} as the unpadded Base64url of its UTF-8 bytes, and {@link #forwardedUserOf} gives the
 * receiving node the name back. A header of its own, rather than a marker inside the first one, is what keeps a cluster safe
 * while it is upgraded node by node: a node that predates the encoded form does not read that header, finds a token with no
 * principal and refuses the request, where a marker would have been looked up as a user name. Exactly one of the two is sent.
 * <p>
 * <b>The one other shape</b> is {@link #newRelayRequest}: a forward that relays the CLIENT's own {@code Authorization} header
 * (Basic or an API token) instead of asserting a principal by name, because the leader can check those itself and an API token
 * carries scopes that resolving the user by name would silently discard (issue #7516). There the token proves the hop and the
 * relayed header carries the identity, so the principal header is deliberately absent. It is a method of its own, with its own
 * contract, rather than a way to attach half of the pair to a request built here. It is for a caller that HAS such a header: a
 * caller the forwarding node authenticated without one, by a session token or by the pair itself, is named with
 * {@link #newRequest}, because a relay of nothing is the token alone, which the receiving node refuses (issue #15642).
 * <p>
 * <b>The notice.</b> When {@code arcadedb.ssl.enabled} is set and a dial still has to go out over the plain listener, because no
 * {@code https} endpoint resolves for the peer it is reaching, the cluster token goes on the wire in clear text. Falling back rather
 * than refusing is deliberate and is the cluster-wide rule: the plain listener is the one that is always bound, and an SSL cluster
 * that never declared the optional 5th field of {@code arcadedb.ha.serverList} would otherwise be unable to bootstrap, resync or be
 * administered at all. But silence is not part of that rule: an operator who believes the cluster is encrypted end to end has no
 * other way to discover the gap (issues #7546, #7563). One latch for the whole family, not one per dial: every dial says the same
 * thing and is fixed by the same setting, so several copies would only push the first out of the operator's scrollback.
 * <p>
 * <b>Why one builder rather than two helpers.</b> Issue #7837 was one dial spelling the credential by hand and spelling it wrong.
 * The two helpers extracted after it - one for the headers, one for the notice - were adopted by a minority of the dials each, and
 * the sites left alone drifted (a dial with the token and no principal, one with the principal spelled as a literal, most of them
 * silent on the fallback). Every dial now builds its request here, and {@code PeerDialsGoThroughOneBuilderCensusTest} (census
 * module, over the compiled classes of {@code server} and {@code ha-raft}) fails the build when a request is started, or either
 * header is attached, anywhere else.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class PeerRequest {

  /** Proves the hop: the shared secret only cluster members hold. */
  public static final String CLUSTER_TOKEN_HEADER  = "X-ArcadeDB-Cluster-Token";
  /** Names the principal the hop acts for; read by the receiving node only under a valid {@link #CLUSTER_TOKEN_HEADER}. */
  public static final String FORWARDED_USER_HEADER = "X-ArcadeDB-Forwarded-User";
  /**
   * Names the principal as {@link #FORWARDED_USER_HEADER} does, for a name that header cannot carry as it is written: the unpadded
   * Base64url of the UTF-8 bytes of the name. Sent in place of {@link #FORWARDED_USER_HEADER}, never with it.
   */
  public static final String FORWARDED_USER_ENCODED_HEADER = "X-ArcadeDB-Forwarded-User-Encoded";
  /** The principal every cluster-internal RPC that acts for the cluster itself, rather than for a caller, names. */
  public static final String FORWARDED_ROOT_USER   = "root";

  private static final AtomicBoolean WARNED = new AtomicBoolean(false);

  private PeerRequest() {
  }

  /**
   * A request to {@code url} presenting the cluster credential as the root principal every cluster-internal RPC acts as, and saying
   * the fallback notice if this dial is the first to go out in clear text on an SSL cluster.
   *
   * @param url          the full URL the dial chose, scheme included
   * @param sslEnabled   whether this node has {@code arcadedb.ssl.enabled} set
   * @param dial         the class of the dial, so the notice is attributed where it happened
   * @param what         what the dial is doing, phrased to follow "no HTTPS address is known for a peer; " - e.g.
   *                     {@code "probing its bootstrap-state"}
   * @param clusterToken this node's cluster token, or {@code null}/blank when the cluster has none
   */
  public static HttpRequest.Builder newRequest(final String url, final boolean sslEnabled, final Class<?> dial, final String what,
      final String clusterToken) {
    return newRequest(url, sslEnabled, dial, what, clusterToken, FORWARDED_ROOT_USER);
  }

  /**
   * {@link #newRequest(String, boolean, Class, String, String)} naming a principal other than root, for a dial that relays the
   * caller's own identity rather than acting for the cluster.
   */
  public static HttpRequest.Builder newRequest(final String url, final boolean sslEnabled, final Class<?> dial, final String what,
      final String clusterToken, final String forwardedUser) {
    final URI uri = URI.create(url);
    final boolean credentials = carriesCredentials(clusterToken, forwardedUser, url);
    final String encodedUser = credentials ? encodedFormOf(forwardedUser) : null;
    noticePlainFallback(sslEnabled, credentials, uri, dial, what);
    final HttpRequest.Builder builder = HttpRequest.newBuilder().uri(uri);
    if (credentials) {
      builder.header(CLUSTER_TOKEN_HEADER, clusterToken);
      if (encodedUser == null)
        builder.header(FORWARDED_USER_HEADER, forwardedUser);
      else
        builder.header(FORWARDED_USER_ENCODED_HEADER, encodedUser);
    }
    return builder;
  }

  /**
   * A request that proves the hop with the cluster token and carries the CLIENT's own credential as it received it, for the forward
   * that must let the leader validate what the client actually sent (issue #7516): a Basic or API-token {@code Authorization}
   * header is stateless and the leader can check it itself, and an API token carries scopes that resolving the user by name on the
   * leader would silently discard. No principal header is attached, deliberately; see the class note.
   * <p>
   * The same notice as {@link #newRequest} when the dial is plain HTTP on an SSL cluster and the token or the relayed credential
   * goes out with it.
   *
   * @param clusterToken        this node's cluster token, or {@code null}/blank when the cluster has none (then only the relayed
   *                            credential, if any, is attached)
   * @param clientAuthorization the {@code Authorization} header value to relay unchanged, or {@code null} to relay none
   */
  public static HttpRequest.Builder newRelayRequest(final String url, final boolean sslEnabled, final Class<?> dial,
      final String what, final String clusterToken, final String clientAuthorization) {
    final URI uri = URI.create(url);
    final boolean hasToken = hasToken(clusterToken);
    // The token OR the client's own credential: either one goes out in clear text over a plain dial on an SSL cluster
    noticePlainFallback(sslEnabled, hasToken || clientAuthorization != null, uri, dial, what);
    final HttpRequest.Builder builder = HttpRequest.newBuilder().uri(uri);
    if (hasToken)
      builder.header(CLUSTER_TOKEN_HEADER, clusterToken);
    if (clientAuthorization != null)
      builder.header("Authorization", clientAuthorization);
    return builder;
  }

  /**
   * The {@link HttpURLConnection} form of {@link #newRequest(String, boolean, Class, String, String, String)}, for the dials that
   * stream a body ({@code SnapshotInstaller}) or predate {@code HttpClient}: opened, not connected, with the credential attached
   * and the notice said. The caller still installs the SSL socket factory and the method.
   */
  public static HttpURLConnection openConnection(final String url, final boolean sslEnabled, final Class<?> dial,
      final String what, final String clusterToken, final String forwardedUser) throws IOException {
    final URI uri;
    try {
      uri = new URI(url);
    } catch (final URISyntaxException e) {
      throw new IOException("Invalid peer URL: " + url, e);
    }
    final boolean credentials = carriesCredentials(clusterToken, forwardedUser, url);
    final String encodedUser = credentials ? encodedFormOf(forwardedUser) : null;
    noticePlainFallback(sslEnabled, credentials, uri, dial, what);
    final HttpURLConnection connection = (HttpURLConnection) uri.toURL().openConnection();
    if (credentials) {
      connection.setRequestProperty(CLUSTER_TOKEN_HEADER, clusterToken);
      if (encodedUser == null)
        connection.setRequestProperty(FORWARDED_USER_HEADER, forwardedUser);
      else
        connection.setRequestProperty(FORWARDED_USER_ENCODED_HEADER, encodedUser);
    }
    return connection;
  }

  /**
   * A database name as one segment of the path of a peer dial (issue #15630). The server accepts a name with a space, a quote,
   * a '#', a ';' or a '%' in it, and written into the path as it is such a name makes the URL invalid, ends the path early
   * ({@code a#b} is served by the peer for the database {@code a}) or is decoded by the peer into another name ({@code x%20y}
   * into {@code x y}). The encoding of a query string is not a substitute: it writes a space as a '+', which a peer reads in a
   * path as a plus sign.
   * <p>
   * The encoding is the one the remote client uses for the same segment. A peer of any release decodes the path before it reads
   * the name, and a name that needs no encoding is written as it always was, so nothing changes on the wire for the names that
   * worked before.
   */
  public static String pathSegment(final String databaseName) {
    return RemoteHttpComponent.pathSegment(databaseName);
  }

  /** Whether a request built here carries the credential: what gates any header a peer honors only under the token. */
  public static boolean hasToken(final String clusterToken) {
    return clusterToken != null && !clusterToken.isBlank();
  }

  /**
   * Whether the request carries the pair. A token with no principal is refused rather than sent as half a pair or patched up as
   * root: a dial that relays a caller's identity and lost it must fail, never act with more authority. So is a principal whose
   * name no user can be created under (see {@link UserNameCheck#storedNameProblem}): this is the one place every forwarded
   * principal passes through. Every name a user can be created under is carried, in one of the two forms of the class note.
   */
  private static boolean carriesCredentials(final String clusterToken, final String forwardedUser, final String url) {
    if (!hasToken(clusterToken))
      return false;
    if (forwardedUser == null || forwardedUser.isBlank())
      throw new IllegalArgumentException("A peer request carrying the cluster token must name the principal it acts for (" + url + ")");
    final String problem = UserNameCheck.storedNameProblem(forwardedUser);
    if (problem != null)
      throw new IllegalArgumentException(
          "The principal a peer request acts for cannot be named in a header: the user name " + problem);
    return true;
  }

  /**
   * The value of {@link #FORWARDED_USER_ENCODED_HEADER} for a name {@link #FORWARDED_USER_HEADER} cannot carry as it is written,
   * or {@code null} for a name that travels as it is. A name that is not well-formed Unicode text (a surrogate with no pair) is
   * refused: encoding it would put another name on the wire.
   */
  private static String encodedFormOf(final String forwardedUser) {
    if (UserNameCheck.carriedNameProblem(forwardedUser) == null)
      return null;
    final ByteBuffer utf8;
    try {
      utf8 = StandardCharsets.UTF_8.newEncoder().onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT).encode(CharBuffer.wrap(forwardedUser));
    } catch (final CharacterCodingException e) {
      throw new IllegalArgumentException(
          "The principal a peer request acts for cannot be named in a header: the user name is not well-formed Unicode text");
    }
    final byte[] bytes = new byte[utf8.remaining()];
    utf8.get(bytes);
    return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
  }

  /**
   * The principal a peer request names, from the two headers it can be named in: the receiving side of the two forms of the class
   * note. To be called only for a request whose cluster token has been checked.
   *
   * @param plain   the value of {@link #FORWARDED_USER_HEADER}, or {@code null} when the request has none
   * @param encoded the value of {@link #FORWARDED_USER_ENCODED_HEADER}, or {@code null} when the request has none
   *
   * @return the name, or {@code null} when the request names no principal
   *
   * @throws IllegalArgumentException when both headers are present, or the encoded one is not the Base64url of well-formed UTF-8
   *                                  text; the message never quotes a header
   */
  public static String forwardedUserOf(final String plain, final String encoded) {
    if (encoded == null)
      return plain;
    if (plain != null)
      throw new IllegalArgumentException("The principal of a peer request is named twice");
    final byte[] bytes;
    try {
      bytes = Base64.getUrlDecoder().decode(encoded.strip());
    } catch (final IllegalArgumentException e) {
      throw new IllegalArgumentException("The encoded principal of a peer request is not Base64url");
    }
    if (bytes.length == 0)
      throw new IllegalArgumentException("The encoded principal of a peer request is empty");
    try {
      return StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
    } catch (final CharacterCodingException e) {
      throw new IllegalArgumentException("The encoded principal of a peer request is not UTF-8 text");
    }
  }

  /** Said only when there is a token to leak: a plain dial with no credentials puts no shared secret on the wire. */
  private static void noticePlainFallback(final boolean sslEnabled, final boolean credentials, final URI uri, final Class<?> dial,
      final String what) {
    if (sslEnabled && credentials && "http".equalsIgnoreCase(uri.getScheme()))
      // Host and port only: never the authority, which would carry any user-info a URL held
      sayOnce(dial, what + " (peer at " + uri.getHost() + ":" + uri.getPort() + ")");
  }

  /**
   * Says the fallback notice, if it has not been said yet in this JVM.
   *
   * @return {@code true} when this call was the one that logged it, {@code false} when it had already been said
   */
  public static boolean sayOnce(final Class<?> dial, final String what) {
    if (!WARNED.compareAndSet(false, true))
      return false;
    LogManager.instance().log(dial, Level.WARNING,
        "SSL is enabled but no HTTPS address is known for a peer; %s over plain HTTP, which puts the cluster token (or the "
            + "credential a forward relays for its client) on the wire in clear text. Declare each node's 'https' port in %s "
            + "to avoid it. This notice is logged once per JVM, and covers every peer-to-peer dial that falls back the same way.",
        what, GlobalConfiguration.HA_SERVER_LIST.getKey());
    return true;
  }

  /** Whether the notice has been said in this JVM. Test-only. */
  // @VisibleForTesting
  public static boolean saidForTests() {
    return WARNED.get();
  }

  /** Re-arms the latch. Test-only: a static latch outlives the test that tripped it. */
  // @VisibleForTesting
  public static void rearmForTests() {
    WARNED.set(false);
  }
}
