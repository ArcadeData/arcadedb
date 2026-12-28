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

import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Records, for the duration of one HTTP request, that a cluster peer already redirected this request to
 * what it believed to be the leader. A node serving a marked request must execute it or refuse it, never
 * redirect it a second time (issue #6191).
 * <p>
 * Every follower-to-leader redirect resolves the leader's HTTP endpoint, and that endpoint is only as
 * good as the cluster configuration behind it: when {@code arcadedb.ha.serverList} declares no {@code http}
 * port the address is <em>derived</em> from the peer's Raft host plus <em>this</em> node's HTTP port, which
 * on a cluster whose nodes differ by port rather than by host resolves every peer - the leader included - to
 * the address of the node doing the resolving. The redirect then lands back on a follower, which resolves
 * the same wrong address and redirects again. Nothing in the exchange itself says the request has been here
 * before, so the cycle is bounded only by HTTP timeouts and the size of the worker pool.
 * <p>
 * The marker travels as the {@link #FORWARDED_TO_LEADER_HEADER} request header, set by every
 * follower-to-leader redirect. {@code AbstractServerHttpHandler} publishes it onto this thread-local at the
 * request boundary and clears it in a finally block, because one of the redirect decisions is taken deep
 * inside the engine ({@code RaftReplicatedDatabase.command}) where the HTTP exchange is no longer in reach.
 * <p>
 * It is honored <em>only</em> on a request carrying a valid {@code X-ArcadeDB-Cluster-Token}, because the
 * marker is a statement one node makes to another. Trusting it from an ordinary client request would cost
 * nothing in safety - its only possible effect is a refusal, never execution on a node that is not the leader
 * - but it would let any caller (or a proxy that copies unknown {@code X-ArcadeDB-*} headers through) turn
 * its own transparent forward-to-leader into a {@code ServerIsNotTheLeaderException}.
 * <p>
 * That gate is on the cluster token as a <em>proof of hop</em>, not on the token having replaced the caller's
 * identity. The distinction is what issue #7516 turns on: a server command relayed with a client's own
 * Basic-auth or API-token header keeps those headers - resolving the user by name on the leader would discard
 * the scopes an API token carries - and so sends the cluster token beside them rather than instead of them.
 * Before that split it sent no token, and therefore no marker, which left the dial-side self-address check as
 * its only bound. That check catches the reachable misconfiguration of issue #6191 (an undeclared {@code http}
 * port, where every peer derives to this node's own address) but not a hand-written or stale
 * {@code arcadedb.ha.serverList} in which two peers name each other: there each node dials the <em>other</em>
 * one, so no node ever recognizes its own address and the request ping-pongs.
 * <p>
 * The places that enforce the rule are the ones listed above and below, and that list is now complete. It used
 * to name a fourth, {@code LeaderProxy} - a transparent follower-to-leader HTTP proxy that read the exchange
 * directly - and that sentence was what a reader of this design consulted to convince themselves the rule held
 * everywhere. Nothing ever constructed the class, so no request had travelled that path (issue #7528); it has
 * been deleted rather than left standing as a fourth enforcement point that never ran.
 * <p>
 * The rule generalizes past the follower-to-leader direction, and so does the marker: the cluster-verify
 * endpoint's leader-to-peer fan-out sets it too (issue #6221), because a peer address that names the wrong node
 * sends a fan-out back to a leader that fans it out again - the same cycle, multiplying by (N-1) per level
 * instead of by one, with a full CRC of the database at every hop. What the marker states is what every one of
 * these paths needs to know: a cluster peer already relayed this request, so this node answers it or refuses it,
 * and never relays it on.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class LeaderForwardContext {
  /** Request header a node sets when it redirects a request to the leader on a client's behalf. */
  public static final String FORWARDED_TO_LEADER_HEADER = "X-ArcadeDB-Forwarded-To-Leader";

  /**
   * Request header naming the Raft peer id of the node the forwarding peer believed was the leader when it dialled
   * (issue #7603). Travels beside {@link #FORWARDED_TO_LEADER_HEADER} and is honoured under the same cluster-token
   * gate. It is what lets the node that refuses a second hop tell its two causes apart - see {@link Refusal}.
   */
  public static final String FORWARDED_LEADER_ID_HEADER = "X-ArcadeDB-Forwarded-Leader-Id";

  /**
   * Request header carrying the {@code arcadedb.command.timeout} budget, in milliseconds, the forwarding node resolved
   * for the command and waits for (issue #8313). The receiving node enforces it in place of its own database setting,
   * so the two sides of a forward agree on the budget. Honoured under the same cluster-token gate as the headers
   * above: from a client it would let a request lift the budget its database imposes.
   */
  public static final String FORWARDED_COMMAND_TIMEOUT_HEADER = "X-ArcadeDB-Command-Timeout";

  /**
   * Request header carrying the id the forwarded statement has on the forwarding node, in its running-statement
   * registry (issue #9689). The receiving node records it on its own entry ({@code forwardedFrom}), so the statement is
   * found by either id, and a terminate on the forwarding node reaches the work by it. Honoured under the same
   * cluster-token gate as the headers above.
   */
  public static final String FORWARDED_QUERY_HEADER = "X-ArcadeDB-Forwarded-Query";

  /**
   * Request header of a forward whose body the forwarding node built itself: the receiving node does not apply
   * {@code arcadedb.server.httpQueryDefaultLimit}, which is meant for HTTP clients and which the forwarding node applies to
   * its own (issue #16079), and cuts the answer at its own {@code arcadedb.server.httpQueryMaxResultRows} instead (issue #15996). A LIMIT of the
   * command still counts. A header and not a body field, because the body is part of the replay key: a retry through another
   * node must compute the same one. An older node ignores it. Honoured under the same cluster-token gate as the headers above.
   */
  public static final String FORWARDED_NO_DEFAULT_LIMIT_HEADER = "X-ArcadeDB-No-Default-Limit";

  /**
   * Request header of a command that code stored in the database (the body of a JAVASCRIPT or JAVA trigger, or of a js function) ran on
   * the forwarding node: the receiving node runs it as stored code too. The user travels by name, which does not say it. It needs no
   * peer capability: the rest of the request is unchanged, and an older node ignores it and runs the command as it always did.
   * Honoured under the same cluster-token gate as the headers above.
   */
  public static final String FORWARDED_STORED_CODE_HEADER = "X-ArcadeDB-Stored-Code";

  /**
   * Why a request that arrived already forwarded to the leader landed on a node that is not the leader
   * (issue #7603). The one-hop refusal used to answer both causes the same way - HTTP 400 blaming
   * {@code arcadedb.ha.serverList} - which told every client not to retry a routine election.
   */
  public enum Refusal {
    /**
     * The forwarding peer dialled the node it meant to - this one - and this node is no longer the leader:
     * leadership moved while the request was in flight. Transient; the same request retried re-resolves the
     * leader from scratch.
     */
    LEADERSHIP_MOVED,
    /**
     * The forwarding peer meant another node and its address for that node reached this one instead: the HTTP
     * address it resolved for the leader does not identify the leader. A configuration fault, not transient.
     */
    ADDRESS_DOES_NOT_IDENTIFY_LEADER,
    /**
     * Either peer could not say - the forwarding peer sent no leader id (an older node during a rolling upgrade,
     * or leadership changing while it resolved the address) or this node cannot name itself. Answered like
     * {@link #LEADERSHIP_MOVED}, retryable and without the one-shot configuration warning (issue #8393): nothing here
     * proves the address wrong, and an election - the usual cause - clears by itself.
     */
    UNDETERMINED
  }

  /** Ceiling of {@link #awaitLeaderViewMovedFrom}'s wait, however large the configured timeout. */
  private static final long MAX_LEADER_VIEW_WAIT_MS = TimeUnit.DAYS.toMillis(365);

  private static final ThreadLocal<Boolean> ALREADY_FORWARDED  = new ThreadLocal<>();
  private static final ThreadLocal<String>  INTENDED_LEADER_ID = new ThreadLocal<>();

  private LeaderForwardContext() {
  }

  /** Declares that the request being served on this thread was already redirected to the leader by a peer. */
  public static void markAlreadyForwarded() {
    markAlreadyForwarded(null);
  }

  /**
   * As {@link #markAlreadyForwarded()}, also recording which node the forwarding peer believed was the leader.
   *
   * @param intendedLeaderId the Raft peer id the peer dialled as the leader, or null when it did not say
   */
  public static void markAlreadyForwarded(final String intendedLeaderId) {
    ALREADY_FORWARDED.set(Boolean.TRUE);
    if (intendedLeaderId != null && !intendedLeaderId.isBlank())
      INTENDED_LEADER_ID.set(intendedLeaderId.trim());
    else
      INTENDED_LEADER_ID.remove();
  }

  /** The Raft peer id the forwarding peer meant to reach as the leader, or null when it did not say. */
  public static String intendedLeaderId() {
    return INTENDED_LEADER_ID.get();
  }

  /**
   * Why the already-forwarded request being served on this thread cannot be executed here, given this node's own
   * Raft peer id.
   *
   * @param localPeerId this node's Raft peer id, or null when it cannot name itself
   */
  public static Refusal classifyRefusal(final String localPeerId) {
    final String intended = INTENDED_LEADER_ID.get();
    if (intended == null || localPeerId == null || localPeerId.isBlank())
      return Refusal.UNDETERMINED;
    return intended.equals(localPeerId) ? Refusal.LEADERSHIP_MOVED : Refusal.ADDRESS_DOES_NOT_IDENTIFY_LEADER;
  }

  /**
   * The value of {@link #FORWARDED_LEADER_ID_HEADER} a forwarding node can send: the leader's peer id read before
   * and after the leader's address was resolved, when the two agree. When they differ leadership changed in
   * between, so the address and the id may name different nodes, and saying nothing is the only honest answer -
   * the receiver then falls back to {@link Refusal#UNDETERMINED} rather than blaming the configuration.
   */
  public static String stableLeaderId(final String leaderIdBefore, final String leaderIdAfter) {
    if (leaderIdBefore == null || leaderIdBefore.isBlank() || !leaderIdBefore.equals(leaderIdAfter))
      return null;
    return leaderIdBefore;
  }

  /**
   * The leader id a forward's refusal hold is keyed on (issue #8709): {@code stableLeaderId} when there is one, else the
   * id read before the dial, else the one read after it. The stable id governs what a forward NAMES in
   * {@link #FORWARDED_LEADER_ID_HEADER} - saying nothing
   * about a node it is unsure of - but the hold only asks the view to move away from the node that refused, and
   * the id read before the dial is that node when the address resolution found no leader or the same one again. If
   * leadership moved to another node in between (A to B), the address may be either node's: the hold is then keyed on A,
   * the view has already moved from it and {@link #awaitLeaderViewMovedFrom} returns at once, so a refusal from B is
   * relayed without a hold - no worse than before this fallback, which held nothing in that case.
   *
   * @return the id to hold on, or null when the forward had no leader to dial
   */
  public static String holdLeaderId(final String stableLeaderId, final String leaderIdBeforeDial,
      final String leaderIdAfterDial) {
    if (stableLeaderId != null)
      return stableLeaderId;
    if (leaderIdBeforeDial != null && !leaderIdBeforeDial.isBlank())
      return leaderIdBeforeDial;
    // No leader was named before the dial, yet the address was resolved in between: the id read after it is the only one
    // the forward has (issue #8925). Leadership may have moved during the resolution, so it is the best available key,
    // not a guarantee of the node dialled; a mismatch only costs a bounded wait.
    return leaderIdAfterDial == null || leaderIdAfterDial.isBlank() ? null : leaderIdAfterDial;
  }

  /**
   * Waits until {@code leaderIdProbe} stops naming {@code refusingLeaderId} - it names a different leader, or none while
   * an election runs - or {@code timeoutMs} elapses (issue #8486). The {@code server}-module counterpart of the wait
   * {@code RaftReplicatedDatabase} gives a SQL write (issue #8480), for the forwarders that cannot see Raft types: a
   * probe of {@link HAServerPlugin#getLeaderPeerId()} names the leader in the same form the forwards send in
   * {@link #FORWARDED_LEADER_ID_HEADER}.
   * <p>
   * Either outcome returns and the caller relays the refusal regardless: what the wait buys is that the client's
   * retry, when it comes, is routed by a view that no longer names the node that just refused it. A thread
   * interrupted while waiting stops waiting and keeps its interrupt flag.
   *
   * @param timeoutMs      the longest to wait; 0 or less reads the view once and never sleeps
   * @param pollIntervalMs how often to re-read the view
   *
   * @return true when the view moved within the timeout
   */
  public static boolean awaitLeaderViewMovedFrom(final Supplier<String> leaderIdProbe, final String refusingLeaderId,
      final long timeoutMs, final long pollIntervalMs) {
    if (movedFrom(leaderIdProbe.get(), refusingLeaderId))
      return true;
    if (timeoutMs <= 0)
      return false;

    // Capped so that a huge setting cannot overflow the deadline into the past (TimeUnit.toNanos saturates at
    // Long.MAX_VALUE, and adding that to nanoTime() wraps negative): a year is "wait for the view" in any practical sense.
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.min(timeoutMs, MAX_LEADER_VIEW_WAIT_MS));
    for (long remainingNanos = deadline - System.nanoTime(); remainingNanos > 0; remainingNanos = deadline - System.nanoTime()) {
      try {
        Thread.sleep(Math.max(1L, Math.min(pollIntervalMs, remainingNanos / 1_000_000L)));
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }
      if (movedFrom(leaderIdProbe.get(), refusingLeaderId))
        return true;
    }
    return false;
  }

  private static boolean movedFrom(final String currentLeaderId, final String refusingLeaderId) {
    return currentLeaderId == null || !currentLeaderId.equals(refusingLeaderId);
  }

  /**
   * True when the request being served on this thread arrived already redirected to the leader, so
   * redirecting it again would send it round a cycle instead of to a node that can execute it.
   */
  public static boolean isAlreadyForwarded() {
    return Boolean.TRUE.equals(ALREADY_FORWARDED.get());
  }

  /** Clears the marker. Must run in a finally block: HTTP worker threads are pooled and reused. */
  public static void clear() {
    ALREADY_FORWARDED.remove();
    INTENDED_LEADER_ID.remove();
  }
}
