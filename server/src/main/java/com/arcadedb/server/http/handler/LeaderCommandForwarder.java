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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.log.LogManager;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ForwardedRequestIdContext;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.LeaderForwardContext;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.server.http.HttpAuthSessionManager;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.IdempotencyCache;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.server.HttpServerExchange;
import io.undertow.util.HeaderValues;
import io.undertow.util.Headers;
import io.undertow.util.HttpString;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.logging.Level;

/**
 * Sends an administrative write that arrived on an HA follower to the cluster leader instead, and relays
 * the leader's answer back to the client unchanged.
 * <p>
 * This is the HTTP control plane's answer to "this operation may only run on the leader". It used to be a
 * private method of {@link PostServerCommandHandler}, reachable only by the commands of
 * {@code POST /api/v1/server}, which left the REST routes that perform the same operations - {@code POST},
 * {@code PUT} and {@code DELETE /api/v1/server/users} - running {@code ServerSecurity.*ClusterWide} on
 * whichever node served the request, and from there submitting a Raft entry from a follower (issue #7380).
 * One HTTP API cannot answer the same request two ways depending on which route the client picked, so the
 * forwarding moved here and all four call sites share it. The group and API-token routes -
 * {@code POST}/{@code DELETE /api/v1/server/groups} and {@code /api/v1/server/api-tokens} - joined them in issue
 * #8109, so every HTTP security mutation runs on the leader.
 * <p>
 * gRPC refuses these calls rather than forwarding them ({@code ArcadeDbGrpcAdminService.requireLeader},
 * issues #7304 and #7309). That is not a different policy: gRPC has no request proxy, so a refusal that
 * names the leader is the closest it can get.
 * <p>
 * <b>This class performs no authorization.</b> The caller checks it first - every current call site runs
 * {@code AbstractServerHttpHandler.checkRootUser} before asking to forward.
 * <p>
 * <b>Every forward is bounded.</b> {@code forwardIfReplica} runs on an Undertow worker thread - every call
 * site returns {@code true} from {@code mustExecuteOnWorkerThread()} - so a leader that accepts the connection
 * and then never answers would hold that worker until the OS tore the socket down, and enough of them would
 * stop the follower serving anything (issue #7507). {@link Transport} therefore gives the client a connect
 * timeout and every request a response deadline, and turns a blown deadline into an HTTP 504 rather than a
 * parked thread.
 */
public final class LeaderCommandForwarder {
  /**
   * What {@link #forwardIfReplica(HttpServerExchange, ServerSecurityUser, String, String, boolean, boolean)} returns
   * once it has relayed the leader's progress stream to the client itself: the response is already on the wire, so
   * the caller answers nothing more and returns {@code null} to its handler loop. Never sent, and never cached - the
   * handler loop never sees it.
   */
  public static final ExecutionResponse STREAMED = new ExecutionResponse(200, "");

  static final         String     ACCEPT_HEADER     = "Accept";
  static final         String     EVENT_STREAM      = "text/event-stream";
  private static final HttpString X_ACCEL_BUFFERING = new HttpString("X-Accel-Buffering");

  /**
   * The response headers of the leader's answer that a follower relays to its client along with the status and the
   * body (issue #8343). An allow-list, the mirror of the request headers {@code relayHeader} copies onto the forward:
   * the leader's other response headers describe the leader's own connection and exchange - its content length, its
   * correlation id, its session - and must not be passed off as this node's.
   * <p>
   * {@code Retry-After} is the machine-readable back-off of the answers that ask the client to come back later: the
   * {@code 409} for a retry whose {@code X-Request-Id} twin is still executing (issue #8324) and the {@code 503}
   * during a snapshot install. A client that reached the leader through a follower used to see the status and the
   * body that says "retry later", but not the back-off a client talking to the leader gets.
   */
  static final String[] RELAYED_RESPONSE_HEADERS = { "Retry-After" };

  /** The exception class name the error pipeline puts in the body of a "not the leader" refusal (issue #8486). */
  private static final String NOT_THE_LEADER_EXCEPTION = ServerIsNotTheLeaderException.class.getName();

  /** How often {@link #holdUnnamedNotTheLeaderRefusal} re-reads this node's leader view: RaftReplicatedDatabase's rate. */
  static final long LEADER_VIEW_POLL_INTERVAL_MS = 100L;

  private final HttpServer httpServer;
  private final Transport  transport;

  /** Builds the target a relayed progress stream is written to. Package-private and swappable for tests only. */
  Function<HttpServerExchange, StreamTarget> streamTargetFactory = this::exchangeTarget;

  /**
   * Emits the "a peer forwarded a request here and this node is not the leader either" notice only once
   * (issue #6191). One instance per {@link HttpServer}, so each server in an in-process cluster says it
   * once no matter which route the request came in on.
   */
  private final AtomicBoolean forwardedAgainWarned = new AtomicBoolean(false);

  public LeaderCommandForwarder(final HttpServer httpServer) {
    this.httpServer = httpServer;
    this.transport = new Transport(httpServer.getServer().getConfiguration());
  }

  /**
   * Releases the HTTP client this forwarder dials the leader with. Called when the {@link HttpServer} stops.
   */
  public void close() {
    transport.close();
  }

  /** Whether the one-shot "the leader address names the wrong node" warning has been logged. For tests. */
  boolean misconfigurationWarned() {
    return forwardedAgainWarned.get();
  }

  /** The bounded transport this forwarder sends through. Package-private, for tests. */
  Transport transport() {
    return transport;
  }

  /**
   * The path plus query string of the request being served, which is what a forward of that same request
   * has to dial on the leader. {@code getRequestPath()} keeps the {@code /api/v1} prefix that
   * {@code PathHandler} resolved away from {@code getRelativePath()}.
   */
  public static String currentPathWithQuery(final HttpServerExchange exchange) {
    final String query = exchange.getQueryString();
    return query == null || query.isEmpty() ? exchange.getRequestPath() : exchange.getRequestPath() + "?" + query;
  }

  /**
   * If this node is an HA replica, forwards the request to the leader and returns its response.
   *
   * @param exchange   the exchange being served, read for the request method and the caller's credentials
   * @param user       the authenticated principal, used to name the caller when the leader cannot check its
   *                   credentials itself: a per-node session token, or the cluster token with a forwarded user
   * @param targetPath path (with query string) to dial on the leader, e.g. {@code /api/v1/server/users?name=bob}
   * @param body       request body to relay, or null for a request that has none
   *
   * @return the leader's response, or null when this node is the leader or HA is not enabled - in which
   * case the caller executes the operation locally
   */
  public ExecutionResponse forwardIfReplica(final HttpServerExchange exchange, final ServerSecurityUser user,
      final String targetPath, final String body) throws IOException {
    return forwardIfReplica(exchange, user, targetPath, body, false);
  }

  /**
   * As {@link #forwardIfReplica(HttpServerExchange, ServerSecurityUser, String, String)}, for a request whose {@code body} carries
   * the secret of {@code operation}: when that operation requires a safe transport, the body is not sent to the leader
   * over a connection that is not, and the refusal is the answer (issue #15716).
   */
  ExecutionResponse forwardSecretIfReplica(final HttpServerExchange exchange, final ServerSecurityUser user,
      final String targetPath, final String body, final SecretOperation operation) throws IOException {
    return forwardIfReplica(exchange, user, targetPath, body, false, false, operation);
  }

  /**
   * As {@link #forwardIfReplica(HttpServerExchange, ServerSecurityUser, String, String)}, choosing which of the
   * two response deadlines the forward is given.
   *
   * @param longRunningCommand true for a forwarded command that legitimately runs for minutes - {@code restore
   *                           backup}, {@code restore database}, {@code import database} - which is given
   *                           {@link GlobalConfiguration#HA_PROXY_LONG_COMMAND_TIMEOUT} instead of
   *                           {@link GlobalConfiguration#HA_PROXY_READ_TIMEOUT}. Applying the short deadline to
   *                           those would abort exactly the operations that most need to reach the leader
   *                           (issue #7507); both deadlines are finite, because either way it is a worker
   *                           thread that waits.
   */
  public ExecutionResponse forwardIfReplica(final HttpServerExchange exchange, final ServerSecurityUser user,
      final String targetPath, final String body, final boolean longRunningCommand) throws IOException {
    return forwardIfReplica(exchange, user, targetPath, body, longRunningCommand, false);
  }

  /**
   * As {@link #forwardIfReplica(HttpServerExchange, ServerSecurityUser, String, String, boolean)}, optionally
   * relaying a Server-Sent Events progress stream as it arrives instead of buffering it (issue #7603).
   *
   * @param relayEventStream true for a caller whose route can answer {@code Accept: text/event-stream} with a
   *                         progress stream - {@code POST /api/v1/server}'s restore and import commands. When the
   *                         client asked for one and the leader answers with one, the stream is written straight
   *                         to {@code exchange} as each event arrives and {@link #STREAMED} is returned: the
   *                         caller must then answer nothing more, and must return {@code null} to its own
   *                         handler loop. A route that cannot stream passes false, and is never handed
   *                         {@link #STREAMED}
   */
  public ExecutionResponse forwardIfReplica(final HttpServerExchange exchange, final ServerSecurityUser user,
      final String targetPath, final String body, final boolean longRunningCommand, final boolean relayEventStream)
      throws IOException {
    return forwardIfReplica(exchange, user, targetPath, body, longRunningCommand, relayEventStream, null);
  }

  /** @param secretBody the operation whose secret {@code body} carries, or null when it carries none */
  private ExecutionResponse forwardIfReplica(final HttpServerExchange exchange, final ServerSecurityUser user,
      final String targetPath, final String body, final boolean longRunningCommand, final boolean relayEventStream,
      final SecretOperation secretBody) throws IOException {
    final HAServerPlugin ha = httpServer.getServer().getHA();
    if (ha == null || ha.isLeader())
      return null;

    // A peer already forwarded this request to what it believed was the leader and it arrived here, on a node
    // that is not the leader either. Forwarding it on would send it round the cycle that wrong address
    // created; refuse in one hop with the typed error instead (issue #6191).
    if (LeaderForwardContext.isAlreadyForwarded()) {
      // That refusal has two causes, and they need opposite answers (issue #7603). The peer says which node it meant
      // to reach; if that is this node, the address was right and this node simply stopped being the leader while
      // the request travelled - an ordinary election, which the same request retried gets past. Answered 503 by
      // leaving the leader address out of the exception (AbstractServerHttpHandler maps an unnamed refusal to the
      // retryable arm), and without touching the warning latch below: a routine election must not use up the one
      // notice the genuine misconfiguration gets.
      //
      // A refusal nobody can classify is answered the same way (issue #8393). The peer names no leader when leadership
      // changed while it resolved the address, or when it runs a build that predates the header - a rolling upgrade,
      // which is when leadership moves most. Both are elections far more often than configuration faults, and the
      // asymmetry decides it: a 503 costs a misconfigured cluster one retry per request, while a 400 tells every
      // client to give up on something that clears in milliseconds. Only the refusal that proves the address named
      // the wrong node keeps the 400 and the notice.
      final LeaderForwardContext.Refusal refusal = LeaderForwardContext.classifyRefusal(ha.getLocalPeerId());
      if (refusal != LeaderForwardContext.Refusal.ADDRESS_DOES_NOT_IDENTIFY_LEADER) {
        final String currentLeader = ha.getLeaderName();
        final String nowLeads = currentLeader != null ? " (the leader is now " + currentLeader + ")" : "";
        if (refusal == LeaderForwardContext.Refusal.LEADERSHIP_MOVED)
          throw new ServerIsNotTheLeaderException(
              "A cluster peer forwarded this server command here as the leader, and leadership moved away from this "
                  + "node while the request was in flight" + nowLeads + ". The command was not executed: retry it", null);

        LogManager.instance().log(this, Level.FINE,
            "A cluster peer forwarded a server command to this node as the leader without saying which node it meant "
                + "to reach, and this node is not the leader: refused as retryable");
        throw new ServerIsNotTheLeaderException(
            "A cluster peer already forwarded this server command to the leader and it arrived on this node, which is "
                + "not the leader" + nowLeads + ". Leadership most likely moved while the request was in flight: the "
                + "command was not executed, retry it. If this persists, the HTTP address that peer resolved for the "
                + "leader may not identify it, which declaring every node's HTTP port ('host:raftPort:httpPort') in "
                + GlobalConfiguration.HA_SERVER_LIST.getKey() + " prevents", null);
      }

      // Also said once in this node's log: the refusal goes back to the peer and from there to the client, so
      // otherwise the only node that can name the misconfiguration never mentions it.
      if (forwardedAgainWarned.compareAndSet(false, true))
        LogManager.instance().log(this, Level.WARNING,
            "A cluster peer forwarded a server command to this node as the leader, but this node is not the leader. "
                + "That peer meant to reach another node, so the HTTP address that peer resolved for the leader does "
                + "not identify it: declare every node's HTTP port explicitly with the 'host:raftPort:httpPort' syntax "
                + "in %s. The command is refused rather than forwarded on. This notice is logged only once.",
            GlobalConfiguration.HA_SERVER_LIST.getKey());
      throw new ServerIsNotTheLeaderException(
          "Refusing to forward a server command that a cluster peer already forwarded to the leader: it arrived on "
              + "this node, which is neither the leader nor the node that peer meant to reach, so the HTTP address that "
              + "peer resolved for the leader does not identify it. Declaring every node's HTTP port "
              + "('host:raftPort:httpPort') in " + GlobalConfiguration.HA_SERVER_LIST.getKey() + " prevents this",
          ha.getLeaderName());
    }

    // Where to dial the leader and on which scheme: the HTTPS endpoint when the cluster has one for it,
    // the plain-HTTP one otherwise (issue #7508). On an SSL cluster the plain branch would relay the
    // credentials below in cleartext.
    //
    // The leader's peer id is read on both sides of that resolution, so the id this forward names below is the one
    // the address was resolved for - or, when leadership changed in between, no id at all (issue #7603).
    final String leaderIdBeforeDial = ha.getLeaderPeerId();
    final LeaderDial dial = LeaderDial.resolve(ha, transport.client());
    final String leaderIdAfterDial = ha.getLeaderPeerId();
    final String intendedLeaderId = LeaderForwardContext.stableLeaderId(leaderIdBeforeDial, leaderIdAfterDial);
    if (dial == null)
      throw new ServerIsNotTheLeaderException("Leader address is unknown", ha.getLeaderName());

    // The cluster named an HTTPS endpoint for the leader and this node cannot reach it. Downgrading to the plain
    // listener would put the Authorization header relayed below on the wire in clear, which is the failure this
    // whole change exists to end - so the command is refused instead (issue #7508).
    if (dial.refused())
      throw new ServerIsNotTheLeaderException("Cannot forward the server command: " + dial.refusal(),
          ha.getLeaderName());

    // Dialing an address that resolves to this node comes straight back here, and this node is not the
    // leader. That is what the derive fallback produces when the peers share a host and no HTTP port is
    // declared: it pairs the leader's Raft host with THIS node's HTTP port (issue #6191). Asked only of the
    // plain-HTTP branch: isOwnHttpAddress compares against this node's HTTP listener and cannot answer for an
    // HTTPS endpoint, which the plugin withholds when it is this node's own instead.
    if (!dial.https() && ha.isOwnHttpAddress(dial.address()))
      throw new ServerIsNotTheLeaderException(
          "Cannot forward the server command: the HTTP address resolved for the leader (" + dial.address()
              + ") is this node's own, and this node is not the leader. Declare every node's HTTP port explicitly with "
              + "the 'host:raftPort:httpPort' syntax in " + GlobalConfiguration.HA_SERVER_LIST.getKey(),
          ha.getLeaderName());

    final HeaderValues authValues = exchange.getRequestHeaders().get("Authorization");
    final String authHeader = authValues != null ? authValues.getFirst() : null;

    final URI leaderUri;
    try {
      leaderUri = URI.create(dial.url(targetPath));
    } catch (final IllegalArgumentException e) {
      // URI.create is the one call on this path that throws an UNCHECKED exception, so without this it
      // would leave as a 500 - a server fault - for a request target that is simply not a URI.
      //
      // Defence in depth, not a fix for a path anyone has reached: Undertow's request-line parser rejects
      // every character RFC 3986 forbids before a handler runs, because ArcadeDB never sets
      // UndertowOptions.ALLOW_UNESCAPED_CHARACTERS_IN_URL and it defaults to false (verified against a live
      // 26.10.1 server: '?x=a{b}' is answered 400 by the parser, and URI.create rejects the same string).
      // What is guarded is the gap between those two allowances drifting apart - an Undertow upgrade, that
      // option being turned on, or an HTTP/2 ':path' that does not travel through the same parser.
      // Nothing has exercised this arm: it guards the gap between two allowances drifting apart, not a reachable
      // input (issue #7528).
      return new ExecutionResponse(400, new JSONObject()
          .put("error", "The request target cannot be forwarded to the cluster leader: " + e.getMessage())
          .toString());
    }

    HttpClient client = dial.client();
    if (secretBody != null && !dial.https()) {
      if (leaderUri.getHost() != null && PostApiTokenHandler.isTransportSafeForSecrets(leaderUri.getScheme(),
          new InetSocketAddress(leaderUri.getHost(), Math.max(0, leaderUri.getPort()))))
        // Safe because the leader is on this machine, which a proxy of the JVM may not be
        client = transport.directClient();
      else if (secretBody.requiresSafeTransport(httpServer.getServer().getConfiguration()))
        return PostApiTokenHandler.unsafeForwardRefusal(secretBody);
    }

    // The secret cluster members authenticate to each other with, and the only thing that makes the one-hop
    // marker below believable on the far end. Resolved through the shared helper the receiving node uses, so
    // the two ends of the same hop cannot read different values - this used to read the raw
    // arcadedb.ha.clusterToken setting, which is empty on every cluster that did not declare a token
    // explicitly, while the receiver checked the token derived at startup (issue #7516).
    final String clusterToken = HAServerPlugin.effectiveClusterToken(httpServer.getServer());

    // The credential goes through PeerRequest, the one place every peer dial spells it (issue #10068), in the only two shapes this
    // forward has. A caller with no credential the leader could check is named by this node instead, and the cluster token is
    // what makes that substitution believable: the pair. There are two such callers. One holds a per-node session token
    // ("Bearer AU-"), which means nothing to the leader. The other was itself authenticated here by the pair, the cluster token
    // with a forwarded user (issue #15642): it has no Authorization header this node read, and until that issue its forward
    // carried the token alone, which the leader answers 401 "Missing forwarded user". Which caller is the second kind is what
    // AbstractServerHttpHandler recorded after it validated the token, never what the request's own headers say here.
    // Basic auth or an API token is stateless and the leader can check it itself, so it is relayed unchanged rather than swapped
    // for a forwarded-user assertion - an API token carries scopes that resolving the user by name on the leader would silently
    // discard - with the token proving the hop and deliberately no principal beside it, which is what keeps the leader
    // validating what the client actually sent (issue #7516).
    final boolean sessionToken = carriesSessionToken(authHeader);
    // An Authorization header beside the pair was never checked on this node, so it is not relayed either
    final boolean namedByThisNode =
        sessionToken || exchange.getAttachment(AbstractServerHttpHandler.PRINCIPAL_NAMED_UNDER_CLUSTER_TOKEN) != null;
    final String namedUser = namedByThisNode && user != null ? user.getName() : null;
    final String principal = namedUser != null && !namedUser.isBlank() ? namedUser : null;
    // Only for a user this node names: a credential relayed as it is, is checked by the leader
    final String forwardRefusal = principal != null ? ha.getForwardRefusal() : null;
    if (forwardRefusal != null)
      throw new NeedRetryException("Cannot forward the server command to the leader: " + forwardRefusal);

    final boolean sslEnabled = httpServer.getServer().getConfiguration().getValueAsBoolean(GlobalConfiguration.NETWORK_USE_SSL);
    final HttpRequest.Builder start = principal != null ?
        PeerRequest.newRequest(leaderUri.toString(), sslEnabled, LeaderCommandForwarder.class,
            "forwarding a server command to the leader", clusterToken, principal) :
        PeerRequest.newRelayRequest(leaderUri.toString(), sslEnabled, LeaderCommandForwarder.class,
            "forwarding a server command to the leader", clusterToken, namedByThisNode ? null : authHeader);

    // Transport.newRequest is the only way this class turns that start into a request, and it attaches the response deadline
    // unconditionally - so no call site can end up issuing an unbounded forward (issue #7507).
    final HttpRequest.Builder builder = transport.newRequest(start, exchange.getRequestMethod().toString(), body,
        longRunningCommand);

    if (PeerRequest.hasToken(clusterToken)) {
      // One hop only: whichever node this address really names refuses the command if it is not the leader,
      // instead of resolving the same address and forwarding it again (issue #6191). Set here, beside the
      // token and never without it, because that is the only form in which the receiving node trusts it - a
      // marker from an ordinary client would let any caller turn its own transparent forward into a refusal
      // (see LeaderForwardContext). Until issue #7516 it travelled with the session-token branch alone, which
      // left a Basic/API-token forward with no bound at all when two peers name each other as the leader: the
      // dial-side self-address check does not fire there, because each node is dialling the OTHER one.
      builder.header(LeaderForwardContext.FORWARDED_TO_LEADER_HEADER, "true");
      // Which node this forward means to reach, so a node that has to refuse the hop can tell a leadership change
      // in flight from an address that names the wrong node (issue #7603). Same gate as the marker.
      if (intendedLeaderId != null)
        builder.header(LeaderForwardContext.FORWARDED_LEADER_ID_HEADER, intendedLeaderId);
    }

    // The client's request id, so the leader runs the command inside its own idempotency cache (issue #7603). This
    // node reserves the id too, but it caches only what the leader answered: without the relay a retry after a
    // 504 - the outcome that most invites one - executed on the leader again, because nothing there had seen the id.
    relayHeader(exchange, builder, IdempotencyCache.HEADER_REQUEST_ID);
    // With it the key the client's request has on this node (issue #8347). The body relayed above is the payload
    // re-serialized, not the client's bytes, so the leader keys this forward differently from a retry the client sends
    // it directly; the leader claims this key too, and that retry then finds the forward's entry. This forward is the
    // client's whole request, answered by the same handler on the leader, so the entry is the answer the retry would
    // have got. Published only for a request this node itself treats as idempotent, and sent only beside the cluster
    // token, the one form in which the leader honors it.
    final String clientKey = ForwardedRequestIdContext.clientKey();
    if (clientKey != null && clusterToken != null && !clusterToken.isBlank())
      builder.header(ForwardedRequestIdContext.CLIENT_KEY_HEADER, clientKey);
    // The encoding the client negotiated, so the leader streams a restore's or an import's progress when it was
    // asked to rather than answering one buffered object at the end (issue #7603).
    relayHeader(exchange, builder, ACCEPT_HEADER);
    // The answer goes to the client as the leader gives it, so the leader has to know what the client reads (issue #15819)
    relayHeader(exchange, builder, DatabaseAbstractHandler.LINKED_RIDS_HEADER);
    // The label the client gave the work, so the leader lists the statement it runs under it too (issue #9680)
    relayHeader(exchange, builder, AbstractServerHttpHandler.QUERY_TAG_HEADER);

    // Sent on the client the dial chose - the plugin's trust-carrying one on an HTTPS cluster, this
    // transport's own bounded client otherwise - while the deadline and the 504 translation stay here, so
    // neither scheme can produce an unbounded forward (issues #7507 and #7508).
    final HttpRequest request = builder.build();
    final ExecutionResponse response = relayEventStream && isEventStreamRequested(exchange) ?
        transport.stream(client, request, dial.address(), longRunningCommand, streamTargetFactory.apply(exchange)) :
        transport.send(client, request, dial.address(), longRunningCommand);
    final String holdLeaderId = LeaderForwardContext.holdLeaderId(intendedLeaderId, leaderIdBeforeDial, leaderIdAfterDial);
    return holdUnnamedNotTheLeaderRefusal(response, ha, holdLeaderId,
        httpServer.getServer().getConfiguration());
  }

  /**
   * Whether an {@code Authorization} header value carries a per-node session token ({@code Bearer AU-...}). The scheme is read
   * as the handler that authenticated the request read it, in any case ({@code RFC 9110 11.1}, issue #14600): a session token
   * sent as {@code bearer AU-...} is accepted on this node, and relayed raw it would be one the leader has never heard of.
   */
  static boolean carriesSessionToken(final String authHeader) {
    if (!AbstractServerHttpHandler.hasAuthorizationScheme(authHeader, AbstractServerHttpHandler.AUTHORIZATION_BEARER))
      return false;
    // The token is read exactly as the Bearer branch of AbstractServerHttpHandler reads it
    return authHeader.substring(AbstractServerHttpHandler.AUTHORIZATION_BEARER.length()).trim()
        .startsWith(HttpAuthSessionManager.TOKEN_PREFIX);
  }

  /**
   * Holds back the one refusal a client's retry would otherwise send straight back where it came from, then returns
   * {@code response} unchanged (issue #8486).
   * <p>
   * When the node this forward dialled as the leader answers "not the leader" without naming one - a leader that just
   * stepped down, or lost leadership, while this node's view still names it - relaying that 503 at once hands the
   * client a retry that this node routes to the very same node, through the very same stale view. A client that
   * retries without back-off was refused that way hundreds of times a second for a whole election timeout (the #8480
   * measurements). So the answer is held until this node's view stops naming the refusing node - a new leader, or none
   * while the election runs - bounded by {@link GlobalConfiguration#HA_FORWARD_LEADER_WAIT_TIMEOUT_MS}, the wait
   * {@code RaftReplicatedDatabase} gives a forwarded SQL write in the same situation (issue #8480).
   * <p>
   * Every other answer is returned at once: a refusal that names the leader tells the client where to go, and no other
   * status says anything about who leads. So is a forward without a stable {@code intendedLeaderId}, which cannot say
   * which node the view has to move away from (the callers fall back to the id read before the dial, issue #8709).
   * Shared by this class and {@link PostBatchHandler}, the two forwarders of this module.
   *
   * @param intendedLeaderId the Raft peer id the forward was dialled for, or null when it has none
   */
  static ExecutionResponse holdUnnamedNotTheLeaderRefusal(final ExecutionResponse response, final HAServerPlugin ha,
      final String intendedLeaderId, final ContextConfiguration configuration) {
    if (intendedLeaderId == null || !isUnnamedNotTheLeaderRefusal(response))
      return response;
    // 0 restores the fail-fast relay, as it does for the leaderless wait the same setting bounds.
    final long waitMs = configuration.getValueAsLong(GlobalConfiguration.HA_FORWARD_LEADER_WAIT_TIMEOUT_MS);
    if (waitMs > 0)
      LeaderForwardContext.awaitLeaderViewMovedFrom(ha::getLeaderPeerId, intendedLeaderId, waitMs,
          LEADER_VIEW_POLL_INTERVAL_MS);
    return response;
  }

  /**
   * Whether {@code response} is a relayed "not the leader, and no leader to name": a 503 whose body carries
   * {@code exception = ServerIsNotTheLeaderException} and no {@code exceptionArgs} - the shape the error pipeline gives
   * a {@link ServerIsNotTheLeaderException} with no leader address (a named one is answered 400 with the address in
   * {@code exceptionArgs}). Only the status and a substring are looked at before the body is parsed, so the answers
   * this is not about cost no JSON parse.
   */
  static boolean isUnnamedNotTheLeaderRefusal(final ExecutionResponse response) {
    if (response == null || response.getCode() != 503)
      return false;
    final String body = response.getResponse();
    if (body == null || !body.contains(NOT_THE_LEADER_EXCEPTION))
      return false;
    try {
      final JSONObject json = new JSONObject(body);
      if (!NOT_THE_LEADER_EXCEPTION.equals(json.getString("exception", null)))
        return false;
      final String leaderAddress = json.getString("exceptionArgs", null);
      return leaderAddress == null || leaderAddress.isBlank();
    } catch (final RuntimeException e) {
      return false;
    }
  }

  /**
   * Copies one request header onto the forward, as the client sent it. A value the JDK client refuses to put on
   * the wire is left off rather than failing the whole forward with an unchecked exception: none of the headers this
   * relays is needed for the command to run, only for how its answer is delivered or how the work is labelled.
   */
  private static void relayHeader(final HttpServerExchange exchange, final HttpRequest.Builder builder,
      final String name) {
    final String value = exchange.getRequestHeaders().getFirst(name);
    if (value == null || value.isBlank())
      return;
    try {
      builder.header(name, value);
    } catch (final IllegalArgumentException e) {
      LogManager.instance().log(LeaderCommandForwarder.class, Level.FINE,
          "Header %s is not relayed to the leader: the HTTP client refuses its value (%s)", name, e.getMessage());
    }
  }

  /**
   * The leader's answer as this node relays it: its status, its body and the {@link #RELAYED_RESPONSE_HEADERS} it
   * carries. The one place a relayed answer is built, so the buffered, the non-stream and the batch relays cannot
   * disagree about which headers cross the hop.
   */
  static ExecutionResponse relayedResponse(final int statusCode, final String body, final HttpHeaders leaderHeaders) {
    final ExecutionResponse response = new ExecutionResponse(statusCode, body);
    for (final String name : RELAYED_RESPONSE_HEADERS)
      leaderHeaders.firstValue(name).ifPresent(value -> response.setHeader(name, value));
    return response;
  }

  static boolean isEventStreamRequested(final HttpServerExchange exchange) {
    final String accept = exchange.getRequestHeaders().getFirst(ACCEPT_HEADER);
    return accept != null && accept.toLowerCase(Locale.ROOT).contains(EVENT_STREAM);
  }

  /**
   * Where a relayed progress stream is written. The production target is the exchange being served; tests hand in
   * their own, since a bare {@link HttpServerExchange} has no connection to write to.
   */
  interface StreamTarget {
    /**
     * Starts the response - status 200 and the leader's content type - and returns the stream the events are
     * written to. Called once, and only when the leader has answered with a stream.
     */
    OutputStream open(String contentType) throws IOException;
  }

  /**
   * The production {@link StreamTarget}: the client's own exchange, set up the way the leader set up its stream.
   * Every write is bounded (issue #7806) exactly like the leader's own stream: a follower relaying to a client that
   * stopped reading blocks in the same write, and holds one of ITS worker threads while it does.
   */
  StreamTarget exchangeTarget(final HttpServerExchange exchange) {
    return contentType -> {
      exchange.getResponseHeaders().put(Headers.CONTENT_TYPE, contentType);
      exchange.getResponseHeaders().put(Headers.CACHE_CONTROL, "no-cache");
      exchange.getResponseHeaders().put(X_ACCEL_BUFFERING, "no");
      exchange.setStatusCode(200);
      return WriteBoundedOutputStream.of(exchange, WriteBoundedOutputStream.budgetMs(httpServer),
          () -> "the relayed progress stream of a command forwarded to the leader");
    };
  }

  /**
   * The bounded HTTP call to the leader: an {@link HttpClient} that cannot wait forever to connect, a response
   * deadline on every request, and HTTP 504 in place of a parked worker thread when the deadline blows
   * (issue #7507).
   * <p>
   * Package-private so the bounds can be asserted without standing up a cluster.
   */
  static final class Transport {
    /**
     * A {@code Duration} of zero or less is rejected by both {@code HttpClient.Builder.connectTimeout} and
     * {@code HttpRequest.Builder.timeout}. Clamping to 1 ms rather than falling back to the default is
     * deliberate: 0 must not become a back door to the unbounded behaviour this class exists to remove.
     */
    private static final long MIN_TIMEOUT_MS = 1L;

    private final ContextConfiguration configuration;
    /**
     * Which settings have already had their clamp reported. Per setting rather than one flag for the three:
     * misconfiguring two of them at once is not less confusing than misconfiguring one, and a shared flag would
     * report only whichever clamped first.
     */
    private final Set<GlobalConfiguration> clampWarned = ConcurrentHashMap.newKeySet();
    private final HttpClient               client;
    /** See {@link #directClient()}: null until the first use. Guarded by this. */
    private       HttpClient               directClient;
    private       boolean                  closed;

    Transport(final ContextConfiguration configuration) {
      this.configuration = configuration;
      // An HttpClient's connect timeout is fixed at build time, so this one is read once. The response
      // deadlines below are read per request instead, so SET SERVER SETTING moves them without a restart.
      this.client = newClientBuilder().build();
    }

    private HttpClient.Builder newClientBuilder() {
      return HttpClient.newBuilder()
          // HTTP/1.1, not the default HTTP/2: see LeaderDial.FORWARD_HTTP_VERSION (issue #12442)
          .version(LeaderDial.FORWARD_HTTP_VERSION)
          .connectTimeout(bounded(GlobalConfiguration.HA_PROXY_CONNECT_TIMEOUT,
              configuration.getValueAsLong(GlobalConfiguration.HA_PROXY_CONNECT_TIMEOUT)));
    }

    HttpClient client() {
      return client;
    }

    /**
     * As {@link #client()}, which follows the proxy settings of the JVM, but always connected to the address itself (issue
     * #15716). Built on the first use: only a secret forwarded to a leader on this machine needs it.
     */
    synchronized HttpClient directClient() {
      if (directClient == null) {
        if (closed)
          return client;
        directClient = newClientBuilder().proxy(HttpClient.Builder.NO_PROXY).build();
      }
      return directClient;
    }

    /**
     * The deadline a forward of this kind gets, re-read from the configuration on every call.
     */
    Duration responseTimeout(final boolean longRunningCommand) {
      final GlobalConfiguration setting = deadlineSetting(longRunningCommand);
      return bounded(setting, configuration.getValueAsLong(setting));
    }

    /**
     * Builds the request to send to the leader, with the response deadline already attached.
     *
     * @param start  the request as {@link PeerRequest} started it: the leader's URL and the credential (issue #10068)
     * @param method the HTTP method of the request being forwarded
     * @param body   the body to relay, or null for a request that has none
     */
    HttpRequest.Builder newRequest(final HttpRequest.Builder start, final String method, final String body,
        final boolean longRunningCommand) {
      final HttpRequest.Builder builder = start.timeout(responseTimeout(longRunningCommand));

      if (body != null) {
        builder.header("Content-Type", "application/json");
        builder.method(method, HttpRequest.BodyPublishers.ofString(body));
      } else
        builder.method(method, HttpRequest.BodyPublishers.noBody());

      return builder;
    }

    /**
     * Sends the request and relays the leader's answer, giving up after the deadline the request carries.
     * <p>
     * The wait is bounded twice over, and it has to be. {@code HttpRequest.timeout} bounds only the wait for the
     * response <b>headers</b>: a peer that answers {@code 200 OK} with a {@code Content-Length} and then stops
     * writing leaves {@code HttpClient.send} blocked for as long as it holds the socket open, deadline or no
     * deadline (measured against a socket that sent headers plus five bytes of a declared hundred - the send did
     * not return). So the exchange is issued asynchronously and awaited with the same deadline applied to the
     * whole of it, body included, and the future is cancelled when that expires. The request-level timeout is
     * kept because it aborts the exchange at the JDK level rather than only releasing this thread.
     * <p>
     * A blown deadline - either one, plus the connect timeout arriving as {@code HttpConnectTimeoutException} -
     * comes back as HTTP 504 naming the leader and the setting that bounds the wait, instead of falling through
     * to the generic 500 an {@link IOException} would produce.
     */
    ExecutionResponse send(final HttpClient dialClient, final HttpRequest request, final String leaderHttpAddress,
        final boolean longRunningCommand) throws IOException {
      // The deadline that actually applied, taken from the request rather than re-read, so the message cannot
      // quote a number the forward was never given.
      final long deadlineMs = deadlineOf(request, longRunningCommand);

      final Awaited<String> awaited = await(dialClient,
          dialClient.sendAsync(request, HttpResponse.BodyHandlers.ofString()), leaderHttpAddress, deadlineMs,
          longRunningCommand);
      if (awaited.answer() != null)
        return awaited.answer();
      return relayedResponse(awaited.response().statusCode(), awaited.response().body(), awaited.response().headers());
    }

    /**
     * As {@link #send}, for a client that asked for a Server-Sent Events progress stream (issue #7603). The leader's
     * events are written to {@code target} as each one arrives, instead of being read whole with
     * {@code BodyHandlers.ofString()} and handed to the client at the end - which, for a restore that takes minutes,
     * turned the progress stream the client asked for into an open socket and one JSON object.
     * <p>
     * Bounded exactly as {@link #send} is, by the same deadline over the whole exchange, body included: the body is
     * consumed through {@link RelaySubscriber}, whose every wait is a timed poll, so a leader that stops writing
     * mid-stream cannot park this worker thread past the deadline (issue #7507). Once the stream has begun there is
     * no status left to change, so a deadline that expires then, or a leader connection that breaks, is reported as
     * an SSE {@code error} frame - the same frame the leader itself writes when a restore fails part-way.
     * <p>
     * A leader that answers with anything but a stream - a refusal issued before the operation started, which is a
     * status-carrying error response, or an older node - is relayed as the buffered answer it is, so this node never
     * invents a stream the leader did not send.
     *
     * @return {@link #STREAMED} when the stream was relayed, otherwise the leader's buffered answer or a 504
     */
    ExecutionResponse stream(final HttpClient dialClient, final HttpRequest request, final String leaderHttpAddress,
        final boolean longRunningCommand, final StreamTarget target) throws IOException {
      final long deadlineMs = deadlineOf(request, longRunningCommand);
      // Captured BEFORE the wait for the headers on purpose: the headers and the body share this one budget, as they
      // do in send(). Taking it after await() would hand the body a second full deadline.
      final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(deadlineMs);

      final Awaited<Flow.Publisher<List<ByteBuffer>>> awaited = await(dialClient,
          dialClient.sendAsync(request, HttpResponse.BodyHandlers.ofPublisher()), leaderHttpAddress, deadlineMs,
          longRunningCommand);
      if (awaited.answer() != null)
        return awaited.answer();

      final HttpResponse<Flow.Publisher<List<ByteBuffer>>> response = awaited.response();
      final RelaySubscriber relay = new RelaySubscriber();
      response.body().subscribe(relay);

      final String contentType = response.headers().firstValue("Content-Type").orElse("");
      if (response.statusCode() != 200 || !contentType.toLowerCase(Locale.ROOT).contains(EVENT_STREAM)) {
        // Not a stream: read it whole, under what is left of the deadline, and answer it the way every other
        // forwarded response is answered.
        final ByteArrayOutputStream whole = new ByteArrayOutputStream();
        try {
          if (!relay.drainTo(whole, deadlineNanos))
            return gaveUp(leaderHttpAddress, deadlineMs, longRunningCommand);
        } catch (final InterruptedException e) {
          relay.cancel();
          Thread.currentThread().interrupt();
          throw new IOException("Interrupted while forwarding server command to leader at " + leaderHttpAddress, e);
        }
        return relayedResponse(response.statusCode(), whole.toString(StandardCharsets.UTF_8), response.headers());
      }

      final OutputStream out;
      try {
        out = target.open(contentType);
      } catch (final IOException | RuntimeException e) {
        // Nothing reached the client, so the failure can still become a status code - but the leader's side of the
        // relay is already subscribed and must not be left holding its connection until the deadline.
        relay.cancel();
        throw e;
      }
      try {
        final String failure = relay.drainTo(out, deadlineNanos) ?
            null :
            gaveUpMessage(leaderHttpAddress, deadlineMs, longRunningCommand);
        if (failure != null) {
          logGaveUp(leaderHttpAddress, deadlineMs, longRunningCommand);
          writeErrorEvent(out, failure);
        }
      } catch (final RelaySubscriber.UpstreamFailure e) {
        // The leader's side of the relay broke after the stream began: the connection dropped, or the leader
        // closed it without a terminal event. Say so in the stream, which is the only place left to say it.
        LogManager.instance().log(this, Level.WARNING,
            "The progress stream relayed from the cluster leader at %s broke: %s", leaderHttpAddress,
            e.getCause() != null ? e.getCause().toString() : e.getMessage());
        writeErrorEvent(out, "The connection to the cluster leader at " + leaderHttpAddress + " broke while relaying "
            + "the progress of the forwarded server command. It may still be running on the leader: check there before "
            + "retrying");
      } catch (final InterruptedException e) {
        relay.cancel();
        Thread.currentThread().interrupt();
      } catch (final IOException e) {
        // The client went away: nothing is left to write to, and the leader's side must not be left open for it.
        relay.cancel();
      } finally {
        try {
          out.close();
        } catch (final IOException ignored) {
          // Client disconnected
        }
      }
      return STREAMED;
    }

    /**
     * Writes the SSE {@code error} frame this node owes the client when a relayed stream ends badly. In the shape
     * the leader's own error frame has, so a client reads one kind of failure frame whichever node wrote it.
     */
    private static void writeErrorEvent(final OutputStream out, final String message) {
      try {
        out.write(("data: " + new JSONObject().put("status", "error").put("message", message) + "\n\n")
            .getBytes(StandardCharsets.UTF_8));
        out.flush();
      } catch (final IOException ignored) {
        // Client disconnected
      }
    }

    private long deadlineOf(final HttpRequest request, final boolean longRunningCommand) {
      return request.timeout().orElseGet(() -> responseTimeout(longRunningCommand)).toMillis();
    }

    /** The leader's response, or - when there is none to relay - the answer this node gives instead. */
    private record Awaited<T>(HttpResponse<T> response, ExecutionResponse answer) {
    }

    /**
     * Waits for the leader's response under the deadline, turning a blown deadline or a failure to connect into the
     * 504 that names it. Shared by {@link #send} and {@link #stream}; the former's documentation says why the wait is
     * bounded here and not only by {@code HttpRequest.timeout}.
     */
    private <T> Awaited<T> await(final HttpClient dialClient, final CompletableFuture<HttpResponse<T>> pending,
        final String leaderHttpAddress, final long deadlineMs, final boolean longRunningCommand) throws IOException {
      try {
        return new Awaited<>(pending.get(deadlineMs, TimeUnit.MILLISECONDS), null);
      } catch (final TimeoutException e) {
        pending.cancel(true);
        return new Awaited<>(null, gaveUp(leaderHttpAddress, deadlineMs, longRunningCommand));
      } catch (final ExecutionException e) {
        final Throwable cause = e.getCause();
        // ORDER IS LOAD-BEARING: HttpConnectTimeoutException is a SUBCLASS of HttpTimeoutException, so this arm
        // has to come first or it is dead code and every failure to connect reports itself as "the leader did
        // not answer within proxyReadTimeout" - the wrong knob, and the wrong story about whether the command
        // ran. Swapping the two arms is caught only by
        // LeaderForwardTimeoutTest.CommandForwardTimeout#aLeaderThatCannotBeConnectedToIsAnsweredWithItsOwnGatewayTimeout.
        if (cause instanceof HttpConnectTimeoutException)
          return new Awaited<>(null, couldNotConnect(dialClient, leaderHttpAddress));
        if (cause instanceof HttpTimeoutException)
          return new Awaited<>(null, gaveUp(leaderHttpAddress, deadlineMs, longRunningCommand));
        if (cause instanceof IOException io)
          throw io;
        if (cause instanceof RuntimeException runtime)
          throw runtime;
        throw new IOException("Error forwarding server command to leader at " + leaderHttpAddress, cause);
      } catch (final InterruptedException e) {
        pending.cancel(true);
        Thread.currentThread().interrupt();
        throw new IOException("Interrupted while forwarding server command to leader at " + leaderHttpAddress, e);
      }
    }

    /**
     * The answer to a forward that ran out of time. 504 rather than 500: this node is acting as a gateway and it
     * is the gateway's peer that did not answer.
     */
    private ExecutionResponse gaveUp(final String leaderHttpAddress, final long deadlineMs,
        final boolean longRunningCommand) {
      logGaveUp(leaderHttpAddress, deadlineMs, longRunningCommand);
      return new ExecutionResponse(504, new JSONObject()
          .put("error", gaveUpMessage(leaderHttpAddress, deadlineMs, longRunningCommand))
          .toString());
    }

    private void logGaveUp(final String leaderHttpAddress, final long deadlineMs, final boolean longRunningCommand) {
      LogManager.instance().log(this, Level.WARNING,
          "Gave up waiting for the cluster leader at %s to answer a forwarded server command after %,d ms. "
              + "The command may still be running there. Raise %s if the operation is legitimately slower than "
              + "that, otherwise the leader is unresponsive.", leaderHttpAddress, deadlineMs,
          deadlineSetting(longRunningCommand).getKey());
    }

    private static String gaveUpMessage(final String leaderHttpAddress, final long deadlineMs,
        final boolean longRunningCommand) {
      final String setting = deadlineSetting(longRunningCommand).getKey();
      return "The cluster leader at " + leaderHttpAddress + " did not answer the forwarded server command within "
          + deadlineMs + " ms (" + setting + "). The command was not executed on this node, but it may still be "
          + "running on the leader: check there before retrying, or raise " + setting + " if the operation is "
          + "legitimately slower than that";
    }

    /**
     * The answer to a forward that never got a connection to the leader at all, within
     * {@link GlobalConfiguration#HA_PROXY_CONNECT_TIMEOUT}. 504 as well - same gateway, earlier failure - but it
     * names the connect timeout and says the command certainly did not run.
     * <p>
     * The JDK reports this as {@code HttpConnectTimeoutException} - a subclass of {@code HttpTimeoutException},
     * carrying a {@code ConnectException} as its own cause - which is why the arm above has to be tested first
     * (measured against a client with an 800 ms connect timeout dialling 192.0.2.1, the RFC 5737 TEST-NET-1
     * address, on a JDK 21 runtime).
     */
    ExecutionResponse couldNotConnect(final HttpClient dialClient, final String leaderHttpAddress) {
      final String setting = GlobalConfiguration.HA_PROXY_CONNECT_TIMEOUT.getKey();
      final long connectMs = dialClient.connectTimeout().map(Duration::toMillis).orElse(0L);
      LogManager.instance().log(this, Level.WARNING,
          "Could not connect to the cluster leader at %s within %,d ms (%s) to forward a server command.",
          leaderHttpAddress, connectMs, setting);
      return new ExecutionResponse(504, new JSONObject()
          .put("error", "Could not connect to the cluster leader at " + leaderHttpAddress + " within " + connectMs
              + " ms (" + setting + ") to forward the server command. The command did not run: retry it, or "
              + "check that the address resolved for the leader is reachable from this node")
          .toString());
    }

    /**
     * Releases the client's selector thread and executor. One client per {@link HttpServer}, so without this an
     * in-process cluster - or a test suite that starts and stops servers - would accumulate them.
     * <p>
     * {@code shutdownNow} rather than {@code close}: the latter waits for in-flight exchanges, and the whole
     * point of the deadlines above is that this node stops waiting on the leader. But {@code shutdownNow} only
     * <em>requests</em> the shutdown - the selector thread unwinds after it returns - so on its own it leaves the
     * caller no way to say the client is released, which is what {@code ForwarderClientLifecycleTest.StopReleasesForwarderClient}
     * asserts and why that test was intermittently red (issue #7677). {@link LeaderDial#releaseBounded} is both
     * halves: cancel now, then wait a few seconds for the termination that follows.
     */
    void close() {
      LeaderDial.releaseBounded(client);
      final HttpClient direct;
      synchronized (this) {
        closed = true;
        direct = directClient;
      }
      if (direct != null)
        LeaderDial.releaseBounded(direct);
    }

    private static GlobalConfiguration deadlineSetting(final boolean longRunningCommand) {
      return longRunningCommand ?
          GlobalConfiguration.HA_PROXY_LONG_COMMAND_TIMEOUT :
          GlobalConfiguration.HA_PROXY_READ_TIMEOUT;
    }

    /**
     * The configured value as a usable {@code Duration}, clamped rather than allowed to be non-positive.
     * <p>
     * 0 conventionally means "no timeout" in some other settings, and here it must not: that is the behaviour
     * this class exists to remove, and both JDK builders reject a non-positive {@code Duration} outright. What an
     * operator who typed 0 will actually see is every forwarded administrative command on this follower failing
     * within a millisecond, so the clamp says so in the log rather than leaving them an unexplained wall of 504s.
     * Once per {@code Transport}: the response deadline is re-read on every forward.
     */
    private Duration bounded(final GlobalConfiguration setting, final long configuredMs) {
      if (configuredMs >= MIN_TIMEOUT_MS)
        return Duration.ofMillis(configuredMs);

      if (clampWarned.add(setting))
        LogManager.instance().log(this, Level.WARNING,
            "%s is set to %,d, which does not switch the bound off - a follower-to-leader forward is never "
                + "unbounded. It is clamped to %,d ms instead, so forwarded administrative commands on this node "
                + "will fail almost immediately. Set a positive value in milliseconds. This notice is logged only "
                + "once per setting.", setting.getKey(), configuredMs, MIN_TIMEOUT_MS);

      return Duration.ofMillis(MIN_TIMEOUT_MS);
    }
  }

  /**
   * The consuming half of a relayed progress stream (issue #7603): a {@link Flow.Subscriber} over the leader's
   * response body whose every wait is a timed poll, so the thread relaying it can always give up at the deadline.
   * {@code BodyHandlers.ofInputStream()} offers no such bound - a read on it blocks for as long as the leader holds
   * the socket open - which is the hazard issue #7507 removed from the buffered path.
   * <p>
   * One body chunk is requested at a time and the next only once the previous one has been written on, so a client
   * that reads slowly slows the leader down through ordinary flow control instead of filling this node's heap.
   */
  static final class RelaySubscriber implements Flow.Subscriber<List<ByteBuffer>> {
    private static final Object COMPLETE = new Object();

    private final    BlockingQueue<Object> signals = new LinkedBlockingQueue<>();
    private volatile Flow.Subscription     subscription;
    private volatile boolean               cancelled;

    /** A failure on the leader's side of the relay, as opposed to one writing to the client. */
    static final class UpstreamFailure extends IOException {
      UpstreamFailure(final Throwable cause) {
        super("The leader's response stream failed", cause);
      }
    }

    @Override
    public void onSubscribe(final Flow.Subscription subscription) {
      this.subscription = subscription;
      if (cancelled)
        subscription.cancel();
      else
        subscription.request(1);
    }

    @Override
    public void onNext(final List<ByteBuffer> item) {
      signals.add(item);
    }

    @Override
    public void onError(final Throwable throwable) {
      signals.add(throwable);
    }

    @Override
    public void onComplete() {
      signals.add(COMPLETE);
    }

    /** Stops the leader's side of the relay: the JDK client aborts the exchange and releases the connection. */
    void cancel() {
      cancelled = true;
      final Flow.Subscription s = subscription;
      if (s != null)
        s.cancel();
    }

    /**
     * Copies the body to {@code out} until it ends or the deadline passes, flushing after every chunk.
     *
     * @return true when the whole body was copied, false when the deadline passed first - in which case the leader's
     * side has already been cancelled
     *
     * @throws UpstreamFailure when the leader's side failed
     * @throws IOException     when writing to {@code out} failed
     */
    @SuppressWarnings("unchecked")
    boolean drainTo(final OutputStream out, final long deadlineNanos) throws IOException, InterruptedException {
      byte[] chunk = null;
      while (true) {
        final long remaining = deadlineNanos - System.nanoTime();
        // Past the deadline, a signal already queued - the leader's last chunk, or its completion - is still taken
        // rather than reported as a timeout: only a wait that would have to BLOCK is refused.
        final Object signal = remaining > 0 ? signals.poll(remaining, TimeUnit.NANOSECONDS) : signals.poll();
        if (signal == null) {
          cancel();
          return false;
        }
        if (signal == COMPLETE)
          return true;
        if (signal instanceof Throwable failure)
          throw new UpstreamFailure(failure);

        for (final ByteBuffer buffer : (List<ByteBuffer>) signal) {
          if (buffer.hasArray()) {
            out.write(buffer.array(), buffer.arrayOffset() + buffer.position(), buffer.remaining());
            buffer.position(buffer.limit());
          } else {
            if (chunk == null)
              chunk = new byte[8192];
            while (buffer.hasRemaining()) {
              final int length = Math.min(chunk.length, buffer.remaining());
              buffer.get(chunk, 0, length);
              out.write(chunk, 0, length);
            }
          }
        }
        out.flush();
        final Flow.Subscription s = subscription;
        if (s != null)
          s.request(1);
      }
    }
  }
}
