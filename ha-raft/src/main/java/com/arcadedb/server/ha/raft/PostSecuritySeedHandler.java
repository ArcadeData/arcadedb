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

import com.arcadedb.exception.ConfigurationException;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.handler.AbstractServerHttpHandler;
import com.arcadedb.server.http.handler.ExecutionResponse;
import com.arcadedb.server.security.ReplicatedSecurityFingerprintRepository;
import com.arcadedb.server.security.ServerSecurity;
import com.arcadedb.server.security.ServerSecurityUser;

import io.undertow.server.HttpServerExchange;
import org.apache.ratis.protocol.RaftPeerId;

import java.util.List;
import java.util.logging.Level;

/**
 * {@code POST /api/v1/cluster/security-seed}: asks the <b>leader</b> to replicate the cluster security documents
 * and answers with what it could not commit.
 * <p>
 * One endpoint serves the two halves of what "who seeds the security documents" turned out to be:
 * <ul>
 * <li><b>the admission report</b> (issue #7834). {@code POST /api/v1/cluster/peer} and {@code connect cluster}
 * used to run a seed of their own on the admitting node, so an admission put up to six entries in the Raft log
 * from two different JVMs - each holding only its own {@code ServerSecurity} monitor, which is the monitor that
 * exists to stop a revocation being undone by the whole document a seed carries (issue #7373). They now call
 * this instead: the leader's {@link MembershipSecuritySeeder} is the single seeder, and the {@code failedSeeds}
 * array issue #7521 made operator-facing comes back from it.</li>
 * <li><b>the re-seed of a node that came back</b> (issue #7833). A pod that restarts while it is still a Raft
 * member issues no configuration change, so no membership hook fires and nothing seeds it. If the entries it
 * missed are still in the leader's log it converges by catch-up; if the log was purged and it catches up by
 * SNAPSHOT INSTALL it does not, because the three documents live under {@code <server-root>/config/} and no
 * snapshot carries them. Such a node calls this with the fingerprints of the documents it holds.</li>
 * </ul>
 *
 * <h2>The fingerprints, and why the common case writes nothing</h2>
 * A re-seed request carries {@code fingerprints}, the caller's own {@code users} / {@code groups} /
 * {@code apiTokens} digests. The leader compares them against its own and, when all three match, answers
 * {@code upToDate} without submitting anything: a rolling restart of a cluster whose security state did not
 * change while the pod was down therefore costs one HTTP round trip per pod and no Raft entries at all. An
 * admission request omits them - the admitting node does not hold the joining peer's documents and has nothing
 * to compare - and is always seeded.
 * <p>
 * The comparison is deliberately against the leader's LIVE documents rather than against its last replicated
 * fingerprints: what the caller must converge on is what the cluster is serving now, and a leader whose live
 * document has drifted from the cluster's should seed that document rather than answer {@code upToDate} against
 * a baseline nobody is serving.
 *
 * <h2>Authentication</h2>
 * Inherited from {@link AbstractServerHttpHandler}: the {@code X-ArcadeDB-Cluster-Token} +
 * {@code X-ArcadeDB-Forwarded-User} pair every peer-to-peer cluster RPC uses, plus the root check below, which
 * that pair satisfies because peers forward as root. Root-only for the obvious reason - this replicates the
 * cluster's credentials - and because the work itself is a Raft round trip an unauthorized caller must not be
 * able to ask for repeatedly.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class PostSecuritySeedHandler extends AbstractServerHttpHandler {

  /** The route this handler is registered at. */
  public static final String ROUTE = "/api/v1/cluster/security-seed";

  /** Request field: the id of the peer an admission request is for, sent with {@link #DECLARED_HTTP_ADDRESS}. */
  public static final String ADMITTED_PEER_ID      = "admittedPeerId";
  /** Request field: the {@code host:port} the admitting node was told the admitted peer's HTTP listener is on. */
  public static final String DECLARED_HTTP_ADDRESS = "declaredHttpAddress";

  /** The HTTP address an admitting node declared for the peer it admitted (issue #8689). */
  record DeclaredPeerHttpAddress(String peerId, String httpAddress) {
  }

  private final RaftHAPlugin plugin;

  public PostSecuritySeedHandler(final HttpServer httpServer, final RaftHAPlugin plugin) {
    super(httpServer);
    this.plugin = plugin;
  }

  @Override
  protected boolean mustExecuteOnWorkerThread() {
    // The seed submits Raft entries and waits for them to commit. Never on an IO thread.
    return true;
  }

  @Override
  public ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
      final JSONObject payload) {
    // Before checkRootUser, which dereferences the user (code review on PR #7854). A request that carries
    // neither credentials nor the cluster-token pair arrives here with a null principal, and an NPE would
    // answer it 500 - this node is broken - for a request that is simply unauthenticated.
    if (user == null)
      return new ExecutionResponse(401,
          new JSONObject().put("error", "This route requires the root user or the cluster token").toString());
    checkRootUser(user);

    // AbstractServerHttpHandler hands a null payload for an absent or blank body, and everything below reads
    // the request (code review on PR #7854). An empty POST is a well-formed request for the whole document
    // set - no reason, no fingerprints - so it is answered rather than refused, and certainly not with the NPE
    // that would have reached the caller as a 500.
    final JSONObject request = payload != null ? payload : new JSONObject();

    final RaftHAServer raftHAServer = plugin.getRaftHAServer();
    if (raftHAServer == null)
      return new ExecutionResponse(400, new JSONObject().put("error", "Raft HA is not enabled").toString());

    if (!plugin.isLeader())
      // 409 rather than a forward: the caller resolved a leader address and this node is no longer it, so the
      // right answer is "ask again", not a second hop that would have to carry the same seed semantics.
      return new ExecutionResponse(409, new JSONObject()
          .put("error", "This node is not the Raft leader; the security seed is issued by the leader")
          .put("leader", String.valueOf(raftHAServer.getLeaderId()))
          .toString());

    final ServerSecurity security = httpServer.getServer().getSecurity();
    if (security == null)
      // `seeded` is required by the schema this route's 503 declares, so it travels even on the answer that
      // carries nothing else (CodeRabbit on PR #7854): a client enforcing the contract would otherwise reject
      // a perfectly valid response.
      return new ExecutionResponse(503, new JSONObject()
          .put("seeded", false)
          .put("error", "This node has no security store to seed from").toString());

    final String reason = request.getString("reason", "a peer request");

    final boolean catchUp = request.getBoolean("catchUp", false);
    final JSONObject fingerprints;
    final DeclaredPeerHttpAddress declared;
    try {
      fingerprints = readFingerprints(request);
      declared = readDeclaredPeerHttpAddress(request);
    } catch (final IllegalArgumentException e) {
      return new ExecutionResponse(400, new JSONObject().put("error", e.getMessage()).toString());
    }

    // A seed publishes THIS node's documents to every node. While they are not confirmed since a snapshot install, or
    // this leader has committed entries still to apply, they can be older than the caller's, so nothing is submitted and
    // the caller is told to retry: a catch-up retries with its own backoff, an admission reports the documents as not
    // seeded. The same checks hold back every other seed this node would run (MembershipSecuritySeeder,
    // ServerSecurity), and the unconfirmed state hands leadership to a peer that is not in it.
    //
    // Before the comparison, not after it: an up-to-date answer is what the caller takes as confirmation of its own
    // documents, and a match against copies that are not confirmed themselves confirms nothing.
    //
    // Waits, for the quorum timeout at most, because a leader that has just been elected is usually ready moments later.
    final String refusal = raftHAServer.getStateMachine().awaitSecuritySeedAllowed();
    if (refusal != null) {
      LogManager.instance().log(this, Level.WARNING, "Security seed requested for %s and not run: %s", reason, refusal);
      return new ExecutionResponse(503, new JSONObject()
          .put("seeded", false)
          .put("error", "The cluster security seed was not run: " + refusal)
          .toString());
    }

    if (fingerprints != null && isUpToDate(security.usersFingerprint(), security.groupsFingerprint(),
        security.apiTokensFingerprint(), fingerprints)) {
      LogManager.instance().log(this, Level.FINE,
          "Security seed requested for %s: the caller already holds every document this node does; nothing submitted",
          reason);
      return new ExecutionResponse(200, new JSONObject()
          .put("upToDate", true)
          .put("seeded", false)
          .put("failedSeeds", new JSONArray())
          .toString());
    }

    LogManager.instance().log(this, Level.INFO, "Seeding the cluster security documents, requested for %s", reason);

    // Issue #8689: an admission served by a follower carries the HTTP address the operator declared for the peer, which
    // only the follower's own map holds. Recorded before the seed is asked for, because the seed's capability gate probes
    // the peer at whatever this node's map holds - and a catch-up is a node repairing itself, with no peer to declare.
    final DeclaredPeerHttpAddress toRecord = declarationToRecord(declared, catchUp);
    final boolean addressRecorded = toRecord != null
        && raftHAServer.recordAdmittedPeerHttpAddress(RaftPeerId.valueOf(toRecord.peerId()), toRecord.httpAddress());
    if (addressRecorded)
      LogManager.instance().log(this, Level.INFO,
          "Recorded HTTP address %s for peer '%s' as declared by the node that admitted it; seeding again so the "
              + "capability probe dials it", toRecord.httpAddress(), toRecord.peerId());

    final List<String> failedSeeds;
    try {
      // Only an admission may be answered by a seed that just finished. A catch-up is a node repairing itself,
      // and answering it from an unrelated recent result would leave it stale (CodeRabbit on PR #7854). The
      // type is read from the request rather than inferred from whether it carried fingerprints: a catch-up on
      // a node with no security store has none to send, and would otherwise pass for an admission.
      //
      // Nor may an admission whose declared address was only recorded just now: the seed the membership change
      // started probed the derived address and is the failure being repaired (issue #8689).
      failedSeeds = addressRecorded
          ? raftHAServer.getStateMachine().seedSecurityAfterInFlightAndReport(reason,
              ClusterSecuritySeedQuery.declaredAdmissionReportTimeoutMs(httpServer.getServer().getConfiguration()))
          : raftHAServer.getStateMachine().seedSecurityNowAndReport(reason, seedReportTimeoutMs(), !catchUp);
    } catch (final IllegalStateException e) {
      // The seed could not be run or its outcome could not be read. Reported as a failure of the REPORT, with
      // the documents unnamed, because that is exactly what is known: answering with an empty failedSeeds array
      // would tell the caller that everything committed.
      return new ExecutionResponse(503, new JSONObject()
          .put("error", "The cluster security seed could not be completed: " + e.getMessage())
          .put("seeded", false)
          .toString());
    }

    return new ExecutionResponse(failedSeeds.isEmpty() ? 200 : 503, new JSONObject()
        .put("upToDate", false)
        .put("seeded", true)
        .put("failedSeeds", new JSONArray(failedSeeds))
        .toString());
  }

  /**
   * Whether the caller already holds every document this node holds. All three or none: a partial match still
   * needs a seed, and seeding all three is what {@code ServerSecurity.seedSecurityStateClusterWide} does - one
   * document out of step is an admin-rate event, not something to build a selective path for.
   */
  // @VisibleForTesting
  static boolean isUpToDate(final String users, final String groups, final String apiTokens,
      final JSONObject fingerprints) {
    // Read with defaults rather than required: a digest that is absent cannot match, which is the answer a
    // caller that sent an incomplete set should get - seed it - and needs no error of its own.
    return users.equals(fingerprints.getString(ReplicatedSecurityFingerprintRepository.USERS, ""))
        && groups.equals(fingerprints.getString(ReplicatedSecurityFingerprintRepository.GROUPS, ""))
        && apiTokens.equals(fingerprints.getString(ReplicatedSecurityFingerprintRepository.API_TOKENS, ""));
  }

  /**
   * The {@code fingerprints} object of a request, or {@code null} when it names none.
   * <p>
   * {@code JSONObject.getJSONObject(name, default)} substitutes the default only for an ABSENT or null field; a
   * field that is present and is not an object throws (code review on PR #7854). Turned into an
   * {@link IllegalArgumentException} here so the caller answers 400 - "your request is wrong" - rather than
   * letting it reach the exchange as a 500, which says this node is.
   * <p>
   * Package-private so both answers can be pinned without an exchange to drive.
   *
   * @throws IllegalArgumentException when the field is present and is not an object
   */
  // @VisibleForTesting
  static JSONObject readFingerprints(final JSONObject payload) {
    final JSONObject fingerprints;
    try {
      fingerprints = payload.getJSONObject("fingerprints", null);
    } catch (final RuntimeException e) {
      throw new IllegalArgumentException(
          "'fingerprints' must be an object of document digests: " + e.getMessage(), e);
    }
    if (fingerprints == null)
      return null;

    // The digests are read here rather than left to isUpToDate, which runs outside the caller's catch: a
    // non-string value there threw out of the handler as a 500 for a request that is merely wrong
    // (CodeRabbit on PR #7854). Only the three recognised members are checked - an unknown property is
    // permitted by the schema and ignored by the comparison, so it is not this route's business.
    for (final String document : new String[] { ReplicatedSecurityFingerprintRepository.USERS,
        ReplicatedSecurityFingerprintRepository.GROUPS, ReplicatedSecurityFingerprintRepository.API_TOKENS })
      try {
        fingerprints.getString(document, "");
      } catch (final RuntimeException e) {
        throw new IllegalArgumentException(
            "'fingerprints." + document + "' must be a document digest: " + e.getMessage(), e);
      }
    return fingerprints;
  }

  /**
   * The peer id and HTTP address an admission request declared, or {@code null} when it declared none (issue #8689).
   * <p>
   * The two fields travel together or not at all, and the address must be a {@code host:port} with a port in range:
   * this node records it in the map its peer-to-peer dials resolve from, so a value that is not an address is refused
   * with 400 here rather than surfacing later as a probe of nonsense. The peer id is checked against the committed
   * configuration by {@link RaftHAServer#recordAdmittedPeerHttpAddress}, not here.
   * <p>
   * Package-private so the refusals can be pinned without an exchange to drive.
   *
   * @throws IllegalArgumentException when only one of the two fields is present, or either is malformed
   */
  // @VisibleForTesting
  static DeclaredPeerHttpAddress readDeclaredPeerHttpAddress(final JSONObject payload) {
    final String peerId;
    final String address;
    try {
      peerId = payload.getString(ADMITTED_PEER_ID, "").trim();
      address = payload.getString(DECLARED_HTTP_ADDRESS, "").trim();
    } catch (final RuntimeException e) {
      throw new IllegalArgumentException("'" + ADMITTED_PEER_ID + "' and '" + DECLARED_HTTP_ADDRESS
          + "' must be strings: " + e.getMessage(), e);
    }
    if (peerId.isEmpty() && address.isEmpty())
      return null;
    if (peerId.isEmpty() || address.isEmpty())
      throw new IllegalArgumentException(
          "'" + ADMITTED_PEER_ID + "' and '" + DECLARED_HTTP_ADDRESS + "' must be sent together");

    try {
      // The same host:port / [ipv6]:port rules every other peer address in this module is held to.
      RaftPeerAddressResolver.validatePeerAddress(address);
    } catch (final ConfigurationException e) {
      throw new IllegalArgumentException("'" + DECLARED_HTTP_ADDRESS + "' is not a peer address: " + e.getMessage(), e);
    }
    // And nothing a URL could read as more than an authority: the address is stored and later dialled with the
    // cluster token attached, so a '/', '@', '?' or whitespace must not get the chance to redirect that dial.
    for (int i = 0; i < address.length(); i++)
      if (!isAddressCharacter(address.charAt(i)))
        throw new IllegalArgumentException("'" + DECLARED_HTTP_ADDRESS + "' contains '" + address.charAt(i)
            + "', which no host:port does: '" + address + "'");
    return new DeclaredPeerHttpAddress(peerId, address);
  }

  /**
   * The declaration this request asks the leader to record: none for a catch-up, which is a node repairing itself and
   * has no admitted peer to speak for, whatever its body carries. Package-private so the rule is pinned directly.
   */
  // @VisibleForTesting
  static DeclaredPeerHttpAddress declarationToRecord(final DeclaredPeerHttpAddress declared, final boolean catchUp) {
    return catchUp ? null : declared;
  }

  /**
   * A host name, an IPv4 or bracketed IPv6 literal, and the port separator. No '%': an IPv6 zone id would have to be
   * written {@code %25} to be a legal URI authority, and anywhere else it is a percent-escape the dial would decode.
   */
  private static boolean isAddressCharacter(final char c) {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-'
        || c == '_' || c == ':' || c == '[' || c == ']';
  }

  /**
   * How long this node waits for the seed before answering. Generously past the seed's own retry budget, so the
   * answer is the seed's outcome rather than a timeout on a seed that was still inside its budget.
   */
  private long seedReportTimeoutMs() {
    return ClusterSecuritySeedQuery.reportTimeoutMs(httpServer.getServer().getConfiguration());
  }
}
