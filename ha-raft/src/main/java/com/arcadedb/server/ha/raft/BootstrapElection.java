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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.BootstrapFingerprint;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.server.http.handler.LeaderDial;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;

/**
 * Drives the offline cluster bootstrap protocol described in issue #4147.
 * <p>
 * Engages once per cluster lifetime when {@code arcadedb.ha.bootstrapFromLocalDatabase=true} and
 * the freshly-elected Raft leader observes an empty Raft log. The protocol:
 * <ol>
 *   <li>Snapshot every local database's {@code (fingerprint, lastTxId)}.</li>
 *   <li>Fan out {@code POST /api/v1/cluster/bootstrap-state} to every peer in
 *       {@code HA_SERVER_LIST} with a bounded timeout
 *       ({@code arcadedb.ha.bootstrapTimeoutMs}).</li>
 *   <li>Elect a SINGLE bootstrap source node for the whole cluster. ArcadeDB runs one Raft group
 *       with one leader for every database, so every write flows through that one leader and the
 *       last leader necessarily holds the freshest copy of <em>all</em> databases at shutdown. We
 *       therefore pick one node - the node that is freshest (highest {@code lastTxId}) for the most
 *       databases (plurality), tie-broken by highest aggregate {@code lastTxId}, then prefer-self,
 *       then lexicographically-lowest peer id - and bootstrap every database from that node.</li>
 *   <li>If the elected source is the local peer, commit one
 *       {@link RaftLogEntryType#BOOTSTRAP_FINGERPRINT_ENTRY} per database via the existing
 *       transaction broker, all from the local copies. If the elected source is a different peer,
 *       transfer Raft leadership to that peer <em>without committing anything</em>; the new leader
 *       re-enters this protocol on its own {@code notifyLeaderChanged} callback, elects itself, and
 *       commits every database then.</li>
 * </ol>
 * <p>
 * The protocol never commits a baseline before transferring leadership, so no <em>application</em>
 * entry is committed until the elected source commits the whole cluster's fingerprints. The
 * leadership transfer itself, however, makes Ratis append internal no-op / configuration entries, so
 * the new leader's raw commit index is <em>not</em> 0 by the time it re-runs (issue #5099). The
 * first-formation gate therefore keys on "the state machine has never applied an application entry"
 * rather than an exact {@code commitIndex == 0}: that signal survives the transfer's internal term
 * bump yet still closes the instant any real data commits, converging in at most one leadership
 * move. See {@link #isFirstFormation(long)}. A database whose freshest copy happens to live on a
 * node <em>other</em> than the elected source (only reachable by an operator manually staging
 * mismatched backups, never by normal single-leader replication) is protected by the
 * {@code localLastTxId > baseline} "refusing to overwrite" guard in
 * {@code ArcadeStateMachine.applyBootstrapFingerprintEntry}, which surfaces a SEVERE for the
 * operator instead of silently discarding the fresher data.
 * <p>
 * The protocol is idempotent across leader changes: each newly-elected leader re-checks the
 * first-formation gate and, if it still holds, re-runs. A leader transfer triggered by a previous
 * bootstrap pass is therefore safe even if the new leader doesn't know it was selected as the
 * source - it picks itself again from its own state.
 * <p>
 * Late joiners (peers that arrive after the bootstrap entry has been committed) skip this path
 * entirely; their {@code BOOTSTRAP_FINGERPRINT_ENTRY} application is the responsibility of
 * {@code ArcadeStateMachine} (Phase 5).
 */
class BootstrapElection {

  /** How long the transfer to the elected source waits for it to be proven reachable (issue #8714). */
  static final long REACHABILITY_WAIT_MS = 2_000L;
  private static final long REACHABILITY_POLL_MS = 100L;

  /**
   * Single attempt outcome. Used by tests; production code only inspects {@link #COMMITTED} vs
   * the rest to know whether the protocol can stop running on subsequent leader changes.
   */
  enum Outcome {
    SKIPPED_DISABLED,           // bootstrapFromLocalDatabase=false
    SKIPPED_NOT_FIRST_FORMATION,// not first formation (application data already committed, or index unknown)
    SKIPPED_NO_DATABASES,       // nothing to bootstrap
    NOT_LEADER,                 // we're not the leader anymore by the time we ran
    TRANSFERRED,                // leadership transferred to the source peer; new leader will retry
    COMMITTED,                  // we committed BOOTSTRAP_FINGERPRINT_ENTRY for at least one DB
    FAILED                      // unexpected error; bootstrap will be re-attempted on next leader change
  }

  /** The shared plain-HTTP client for bootstrap-state probes, reused by {@link UnverifiedClosedCopyCheck} (issue #8605). */
  static final HttpClient HTTP = HttpClient.newBuilder()
      .connectTimeout(Duration.ofSeconds(5))
      .build();

  /** The route both the election fan-out and the divergence probe reach, on whichever scheme was chosen. */
  static final String BOOTSTRAP_STATE_ROUTE = "/api/v1/cluster/bootstrap-state";

  // Issue #8368: what a pass says about itself in the body of the probes it sends, so a follower knows a pass is
  // deciding on its databases before the committed baseline reaches it. Every other caller of the route sends {}.
  static final String PASS_MARKER    = "bootstrapPass";
  static final String PASS_ANNOUNCE  = "announce";
  static final String PASS_CONCLUDE  = "conclude";
  static final String PASS_ID        = "passId";
  static final String PASS_DATABASES = "databases";
  static final String PASS_COMMITTED = "committed";

  /**
   * Member of one database of a {@code /bootstrap-state} answer, beside {@code fingerprint} and {@code lastTxId} (issue
   * #15924): {@code false} when the fingerprint was computed over files that may miss a committed page. Sent only then.
   * Absent from the answer of a node that predates it, and from every settled one, which both read as {@code true}; a
   * reader that predates it ignores it. The two older members mean what they always meant.
   */
  static final String STATE_SETTLED = "settled";

  private final RaftHAServer            haServer;
  private final ArcadeDBServer          server;
  // Tracks per-database whether the bootstrap protocol has been attempted in this leader's
  // lifetime. Used to short-circuit on repeated notifyLeaderChanged callbacks for the same term.
  private final Set<String>             attemptedThisTerm = ConcurrentHashMap.newKeySet();
  // Maximum time to wait for getCommitIndex() to return a definitive (non-negative) value right after
  // this node becomes leader. The notifyLeaderChanged callback fires before the Raft division's log is
  // queryable, so the very first read returns the -1 UNKNOWN sentinel for a brief window (~100 ms in
  // practice); without waiting, the once-per-term bootstrap pass would skip on that transient -1 and
  // never re-run. 10 s is deliberately generous versus the observed ~100 ms readiness gap: the wait
  // ends as soon as the index resolves (or leadership is lost), so the full budget is only ever spent
  // on a genuinely broken read - a rare case that does not warrant an operator-facing config knob.
  // Package-private and non-final so tests can shorten it. See awaitReadableCommitIndex.
  long                                  commitIndexReadinessTimeoutMs = 10_000L;
  // Poll interval while waiting for the division to become readable. Package-private and non-final so
  // tests can set it to 0 and spin without sleeping.
  long                                  commitIndexReadinessPollMs    = 100L;
  // Backoff between bootstrap-state probe rounds. A peer whose HTTP/security stack is still
  // initializing when the probe arrives (common in a parallel cold boot where every pod starts at
  // once) answers 401/403/5xx; treating that as a definitive "no state" could elect a stale baseline
  // (issue #5273). We retry such probes within the overall bootstrap-timeout budget instead. Package-
  // private and non-final so tests can shorten them.
  long                                  probeRetryBackoffMs           = 500L;
  // Per-attempt HTTP timeout ceiling for a single bootstrap-state probe. The overall budget is
  // HA_BOOTSTRAP_TIMEOUT_MS (default 120s); capping each attempt lets an unreachable/slow peer be
  // retried rather than consuming the whole budget in one hung attempt.
  long                                  probeAttemptTimeoutMs         = 5_000L;
  // What the elected source gives its own copies to settle before it commits their baselines, on top of the wait of
  // the sample itself and shared by the databases of one pass (issue #15924). A failed page write is retried every
  // second, so this covers a disk that refused a write once; one that keeps refusing costs the pass this much, once.
  // Package-private and non-final so tests can shorten it.
  long                                  resettleMaxWaitMs             = 2 * BootstrapFingerprint.SETTLE_MAX_WAIT_MILLIS;

  BootstrapElection(final RaftHAServer haServer, final ArcadeDBServer server) {
    this.haServer = haServer;
    this.server = server;
  }

  /**
   * Reset per-term attempt tracking. Called by {@link ArcadeStateMachine} on every leader change so
   * a new term gets a fresh attempt.
   */
  void onLeaderChanged() {
    attemptedThisTerm.clear();
  }

  /**
   * Run the bootstrap protocol if conditions allow. Safe to call from the leader-change callback
   * even when bootstrap shouldn't engage - the method short-circuits and returns the appropriate
   * {@link Outcome}.
   */
  Outcome runIfEligible() {
    final var configuration = server.getConfiguration();
    if (!configuration.getValueAsBoolean(GlobalConfiguration.HA_BOOTSTRAP_FROM_LOCAL_DATABASE))
      return Outcome.SKIPPED_DISABLED;

    if (!haServer.isLeader())
      return Outcome.NOT_LEADER;

    // The bootstrap path is gated on first cluster formation: the cluster has never committed any
    // application data. See section 8 ("Gating") in #4147. A commit index of exactly 0 is the fast,
    // unambiguous case (empty Raft log, no leadership transfer). But a bootstrap that transfers
    // leadership to the elected source makes Ratis append internal no-op / configuration entries, so
    // the new leader's commit index is above 0 even though no application entry has committed (issue
    // #5099); the exact-0 test alone would wrongly reject it. isFirstFormation therefore also accepts
    // a positive commit index when the state machine has never applied an application entry - a signal
    // that survives the internal term bump yet still closes the instant any real data commits, keeping
    // the issue #4800 guarantee that bootstrap never re-engages on a running cluster.
    //
    // The notifyLeaderChanged callback that drives this runs before the freshly-elected leader's Raft
    // division exposes its committed index, so the very first read returns the -1 UNKNOWN sentinel for
    // a brief window. Since bootstrap runs at most once per term, skipping on that transient -1 would
    // leave the baseline uncommitted forever. Wait a bounded time for a definitive reading: a negative
    // value never opens the gate (division not ready / transient IOException, exactly as #4800
    // requires); a non-negative value is then judged by isFirstFormation.
    final long commitIndex = awaitReadableCommitIndex();
    if (!isFirstFormation(commitIndex))
      return Outcome.SKIPPED_NOT_FIRST_FORMATION;

    final List<String> dbNames = collectLocalDatabaseNames();
    if (dbNames.isEmpty())
      return Outcome.SKIPPED_NO_DATABASES;

    // Already attempted this term and we were the source for everything? Don't re-run.
    final List<String> pending = new ArrayList<>();
    for (final String db : dbNames)
      if (attemptedThisTerm.add(db))
        pending.add(db);
    if (pending.isEmpty())
      return Outcome.SKIPPED_NOT_FIRST_FORMATION;

    // Identifies this pass to the followers it holds (issue #8368), so the conclusion of a pass that lost leadership
    // mid-flight cannot release what the next leader's pass holds.
    final String passId = haServer.getLocalPeerId() + "/" + UUID.randomUUID();
    final List<String> committed = new ArrayList<>();
    Outcome outcome = Outcome.FAILED;
    try {
      // Issue #8409: the leader holds its own copies from the start of the pass, like every follower its probe
      // reaches. Until decideAndAct has elected a source it cannot know its copy is the baseline, and it is the only
      // node still serving while its followers are held: a read there may return a copy the pass then rejects, and a
      // write commits an application entry that closes first formation on every node - so after a transfer the
      // elected source's own pass skips and no baseline is ever committed. The common case, where the leader is the
      // source, costs only the collection itself: its conclusion below releases every database it did not commit a
      // baseline for, and the apply of each baseline it did commit releases that one.
      holdOwnCopies(passId, pending);
      final Map<String, List<PeerState>> states = collectStates(pending, passId);
      outcome = decideAndAct(states, pending, passId, committed);
      return outcome;
    } catch (final Throwable t) {
      LogManager.instance().log(this, Level.WARNING,
          "Bootstrap election failed (will retry on next leader change): %s", null, t.getMessage());
      // Allow a retry next term.
      attemptedThisTerm.removeAll(pending);
      return Outcome.FAILED;
    } finally {
      // A transfer hands the pass to the elected source, whose own pass announces and concludes it: concluding here
      // would release the followers for the length of the transfer.
      if (outcome != Outcome.TRANSFERRED)
        concludePass(passId, committed);
    }
  }

  /**
   * The targeted transfer to the elected source, screened and budgeted like the hand-off drivers (issue #8714). While a
   * targeted transfer is pending Ratis refuses every write on this leader, so a source that died after answering the
   * collection must not hold the whole bootstrap timeout: the budget is the slice a hand-off candidate gets
   * ({@link RaftClusterManager#candidateTransferBudgetMs}), and the transfer is only issued once the source is proven
   * reachable by {@link RaftHAServer#followerContactPeers()}, waiting at most {@link #REACHABILITY_WAIT_MS} for the
   * first acknowledgement of this leader's term.
   *
   * @throws IllegalStateException if the source is not proven reachable, so the pass fails and is retried next term
   */
  void transferToElectedSource(final String sourceId, final long timeoutMs) {
    transferToElectedSource(sourceId, timeoutMs, REACHABILITY_WAIT_MS);
  }

  void transferToElectedSource(final String sourceId, final long timeoutMs, final long reachabilityWaitMs) {
    transferToElectedSource(sourceId, timeoutMs, reachabilityWaitMs, () -> {
    });
  }

  /** As above, running {@code beforeTransfer} once the source is proven reachable and just before the transfer is issued. */
  void transferToElectedSource(final String sourceId, final long timeoutMs, final long reachabilityWaitMs,
      final Runnable beforeTransfer) {
    final long budgetMs = RaftClusterManager.candidateTransferBudgetMs(timeoutMs, timeoutMs);
    final long reachabilityDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.min(budgetMs, reachabilityWaitMs));
    // Follower contact only, not the service-gap screen of handoffReachablePeers(): during bootstrap every node may
    // report a gap for a database it has not loaded yet, and the elected source is chosen for its data, not its readiness.
    while (!haServer.followerContactPeers().contains(sourceId)) {
      if (System.nanoTime() - reachabilityDeadline >= 0)
        throw new IllegalStateException("elected source " + sourceId + " is not reachable from this leader");
      try {
        Thread.sleep(REACHABILITY_POLL_MS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("interrupted while waiting for elected source " + sourceId, e);
      }
    }
    beforeTransfer.run();
    haServer.transferLeadership(sourceId, budgetMs);
  }

  /**
   * Holds this node's own copies of {@code dbNames} for the pass {@code passId} it is running (issue #8409), with no
   * deadline at all - see {@link BootstrapPasses#holdOwnBootstrapPass}.
   * <p>
   * A follower's hold needs a deadline because a leader that dies mid-pass sends it no conclusion. This hold is taken
   * by the pass itself, on its own thread, and every way out of {@link #runIfEligible} settles it: the conclusion in
   * its {@code finally} releases it, and a transfer replaces it with a bounded one before leadership moves. A deadline
   * here could only lapse while the pass is still running - in the fingerprinting of the local copies, which reads
   * every file and has no time bound, or in a slow collection - and let a client reach a copy the pass may reject.
   */
  private void holdOwnCopies(final String passId, final Collection<String> dbNames) {
    final ArcadeStateMachine stateMachine = haServer.getStateMachine();
    if (stateMachine != null)
      stateMachine.holdOwnBootstrapPass(passId, dbNames);
  }

  /**
   * The body of the probe a pass sends (issue #8368): it tells the follower a pass is deciding which copy of
   * {@code dbNames} the cluster keeps, which is the only local signal it gets of that before the committed baseline
   * reaches its apply thread. Read by {@code PostBootstrapStateHandler.applyPassMarker}.
   */
  static String announcePassBody(final String passId, final Collection<String> dbNames) {
    return new JSONObject().put(PASS_MARKER, PASS_ANNOUNCE).put(PASS_ID, passId)
        .put(PASS_DATABASES, new JSONArray(new ArrayList<>(dbNames))).toString();
  }

  /**
   * The body of the conclusion a pass sends when it has finished (issue #8368): {@code committed} are the databases
   * it committed a baseline for, whose hold the baseline itself releases once it is applied on the follower; every
   * other database the pass holds there is released now.
   */
  static String concludePassBody(final String passId, final Collection<String> committed) {
    return new JSONObject().put(PASS_MARKER, PASS_CONCLUDE).put(PASS_ID, passId)
        .put(PASS_COMMITTED, new JSONArray(new ArrayList<>(committed))).toString();
  }

  /**
   * Tells every peer this pass has finished (issue #8368), and releases this node's own holds with it. Best effort
   * and bounded by one probe attempt: a peer that misses it keeps its hold only until its deadline, and a pass that
   * finishes without committing a baseline for a database - every copy empty, or the source not holding it - would
   * otherwise hold that database for the whole deadline on every follower.
   */
  private void concludePass(final String passId, final List<String> committed) {
    final ArcadeStateMachine stateMachine = haServer.getStateMachine();
    if (stateMachine != null)
      // Every pass, not just this one: a hold this node took as a follower of an earlier pass is settled by this one.
      stateMachine.concludeBootstrapPass(null, committed);

    try {
      final boolean useSSL = server != null
          && server.getConfiguration().getValueAsBoolean(GlobalConfiguration.NETWORK_USE_SSL);
      // Every peer behind a URL is kept: two peers that resolve to one address get one request, but each of them is owed
      // the report when a stranger answers it
      final Map<String, List<RaftPeerId>> peerByUrl = new LinkedHashMap<>();
      for (final Map.Entry<RaftPeerId, String> entry : peerProbeUrls(useSSL).entrySet())
        if (entry.getValue() != null)
          peerByUrl.computeIfAbsent(entry.getValue(), u -> new ArrayList<>(1)).add(entry.getKey());
      final List<String> urls = new ArrayList<>(peerByUrl.keySet());
      if (urls.isEmpty())
        return;

      final String body = concludePassBody(passId, committed);
      HttpClient httpsClient = null;
      if (urls.stream().anyMatch(url -> url.startsWith("https://")))
        try {
          httpsClient = newTrustingClient(server);
        } catch (final IOException e) {
          // Never downgraded to plain HTTP (issue #7563): those peers keep their hold until its deadline.
          LogManager.instance().log(this, Level.INFO,
              "Bootstrap: cannot build the HTTPS client to tell peers the pass concluded: %s", e.getMessage());
        }
      try (final HttpClient client = httpsClient) {
        final List<CompletableFuture<HttpResponse<String>>> sends = new ArrayList<>(urls.size());
        final List<List<RaftPeerId>> sentTo = new ArrayList<>(urls.size());
        for (final String url : urls) {
          final boolean https = url.startsWith("https://");
          if (https && client == null)
            continue;
          final HttpRequest request = bootstrapStateRequestTo(url, useSSL, haServer.getClusterToken(), probeAttemptTimeoutMs,
              body);
          sends.add((https ? client : HTTP).sendAsync(request, HttpResponse.BodyHandlers.ofString()));
          sentTo.add(peerByUrl.get(url));
        }
        try {
          CompletableFuture.allOf(sends.toArray(new CompletableFuture[0]))
              .get(probeAttemptTimeoutMs, TimeUnit.MILLISECONDS);
          for (int i = 0; i < sends.size(); i++)
            for (final RaftPeerId meantFor : sentTo.get(i))
              reportStrangerAnswer(meantFor, sends.get(i).getNow(null));
        } finally {
          // Cancelled before the client closes, on every way out: close() is an orderly shutdown that waits for the
          // exchanges still running on it, and a peer that stalls inside its body keeps one running with no bound on
          // JDK 21-25, where the request timeout stops at the response headers (issue #8472). A send that already
          // completed ignores the cancel.
          for (final CompletableFuture<HttpResponse<String>> send : sends)
            send.cancel(true);
        }
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.INFO,
          "Bootstrap: could not tell every peer the pass concluded (their hold lapses on its own): %s", e.getMessage());
    }
  }

  /**
   * Says so when the release for {@code peerId} was answered by another node (issue #8658). Nothing else changes: the
   * conclusion carries no state back, so a stranger merely misses it, and {@code peerId} keeps its hold until its
   * deadline. The line is what tells an operator why that hold lasted the whole deadline.
   */
  private static void reportStrangerAnswer(final RaftPeerId peerId, final HttpResponse<String> response) {
    if (response == null || response.statusCode() != 200)
      return;
    try {
      final String answeredBy = new JSONObject(response.body()).getString("peerId", "");
      if (!answeredBy.equals(peerId.toString()))
        LogManager.instance().log(BootstrapElection.class, Level.INFO,
            "Bootstrap: the pass conclusion meant for peer %s was answered by %s, so that peer's hold lapses on its own; "
                + "the address does not identify it (declare each node's 'http' port explicitly in %s)", peerId,
            answeredBy.isEmpty() ? "a node that names no peer" : "peer '" + answeredBy + "'",
            GlobalConfiguration.HA_SERVER_LIST.getKey());
    } catch (final Exception e) {
      LogManager.instance().log(BootstrapElection.class, Level.FINE, "Unreadable answer to the pass conclusion sent to %s: %s",
          peerId, e.getMessage());
    }
  }

  /**
   * The first-formation gate. Bootstrap may only engage on a cluster that has never committed any
   * application data, evaluated in two steps:
   * <ol>
   *   <li>A commit index of exactly {@code 0} - a positively-confirmed empty Raft log - opens the
   *       gate immediately. This is the no-transfer path and is unchanged from #4800
   *       (see {@link #isConfirmedFirstFormation}).</li>
   *   <li>A positive commit index opens the gate only when the state machine reports it has never
   *       applied an application entry ({@link ArcadeStateMachine#hasNeverAppliedApplicationEntry()}).
   *       This is the leadership-transfer path (issue #5099): the transfer appends internal
   *       no-op / configuration entries that raise the commit index above {@code 0} without
   *       committing any application data. The durable no-application-entry signal survives that
   *       internal term bump yet still closes the instant any real mutation commits, so #4800's
   *       "never re-engage on a running cluster" guarantee is preserved.</li>
   * </ol>
   * A negative commit index means the index is UNKNOWN - {@link RaftHAServer#getCommitIndex()}
   * returns {@code -1} when the Raft division is not ready yet or a transient {@code IOException} is
   * thrown while reading it - and MUST be treated as "skip" so a transient read failure during a
   * leader-change callback can never re-trigger bootstrap on a live cluster (issue #4800).
   * <p>
   * <b>Residual window (do not weaken the backstops without accounting for it):</b> the
   * no-application-entry signal is strictly weaker than the exact-{@code 0} test in one narrow case -
   * a node whose Raft log holds application entries that are committed but not yet run through
   * {@code applyTransaction} reads no applied index and no persisted file, so it reports first
   * formation. That state is essentially unreachable after normal operation (any prior apply writes
   * the {@code .raft/applied-index} file, and Raft's election restriction stops a node from winning
   * leadership until its log is up to date), and if it were ever hit, the elected source's commit is
   * still refused by the {@code localLastTxId > baseline} overwrite guard in
   * {@code ArcadeStateMachine.applyBootstrapFingerprintEntry} - so the worst case is a spurious,
   * refused bootstrap attempt, never data loss.
   */
  private boolean isFirstFormation(final long commitIndex) {
    if (isConfirmedFirstFormation(commitIndex))
      return true;
    if (commitIndex < 0L)
      return false; // division not ready / transient read failure: never treat as an empty log (#4800)
    final ArcadeStateMachine stateMachine = haServer.getStateMachine();
    if (stateMachine == null)
      return false;
    // A node whose Raft storage was formatted can lead a cluster that kept its log (issue #16213): it received the entries, and
    // may not have applied them yet. Its file no longer closes the gate, so the entries must: a ready leader has applied them
    if (stateMachine.appliedIndexes.arePositionsOfUnverifiedLog() && !MaterializedViewRecovery.awaitLeaderReady(haServer))
      return false;
    return stateMachine.hasNeverAppliedApplicationEntry();
  }

  /**
   * The exact-{@code 0} empty-log test: {@code true} only for a positively-confirmed empty Raft log.
   * Kept as a distinct static helper (issue #4800) that {@link #isFirstFormation(long)} layers the
   * leadership-transfer signal on top of; a negative or positive commit index both return
   * {@code false} here.
   */
  static boolean isConfirmedFirstFormation(final long commitIndex) {
    return commitIndex == 0L;
  }

  /**
   * Poll {@link RaftHAServer#getCommitIndex()} until it returns a definitive (non-negative) value or
   * {@link #commitIndexReadinessTimeoutMs} elapses, then return the last reading. Right after a leader
   * change the division briefly reports -1 (log not yet queryable); this absorbs that startup window
   * so the gate sees the real first-formation index (0) instead of the transient -1. A non-negative
   * reading is returned immediately (no wait for a running cluster or a confirmed empty log). If this
   * node stops being the leader while waiting, we stop early and return the last reading so the gate
   * can skip. A persistent -1 (genuine read failure) is returned unchanged after the budget, keeping
   * the issue #4800 "never bootstrap on an unconfirmed index" guarantee.
   */
  private long awaitReadableCommitIndex() {
    // Monotonic deadline: nanoTime is immune to wall-clock steps/NTP adjustments and the
    // (now - start) form is overflow-safe, unlike a currentTimeMillis-based absolute deadline.
    final long start = System.nanoTime();
    final long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(commitIndexReadinessTimeoutMs);
    long commitIndex = haServer.getCommitIndex();
    while (commitIndex < 0 && (System.nanoTime() - start) < timeoutNanos && haServer.isLeader()) {
      try {
        Thread.sleep(commitIndexReadinessPollMs);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
      commitIndex = haServer.getCommitIndex();
    }
    return commitIndex;
  }

  /**
   * For each pending database, query every peer for its (fingerprint, lastTxId) via the Phase-3
   * RPC. Self is queried locally without HTTP. Peers that don't respond within
   * {@code bootstrapTimeoutMs} are simply absent from the result; the leader proceeds with what it
   * has and a SEVERE log explains who was missed.
   */
  private Map<String, List<PeerState>> collectStates(final List<String> dbNames, final String passId) {
    final long timeoutMs = server.getConfiguration()
        .getValueAsLong(GlobalConfiguration.HA_BOOTSTRAP_TIMEOUT_MS);
    final RaftPeerId localId = haServer.getLocalPeerId();
    final Set<String> dbFilter = new HashSet<>(dbNames);
    final String announceBody = announcePassBody(passId, dbNames);

    // Self state computed locally to avoid a self-loop HTTP call.
    final Map<String, PeerState> selfStates = computeLocalStates(localId, dbFilter);

    // Collect every other peer's state, retrying transient probe failures (401/403/5xx/unreachable)
    // within the overall bootstrap-timeout budget instead of treating the first failure as a
    // definitive "no state" (issue #5273).
    // The scheme is chosen per peer, exactly once, before the fan-out: an SSL cluster that declares its
    // 'https' ports probes over TLS, everything else over the plain listener that is always bound
    // (issue #7563). The map holds full URLs rather than host:port for that reason.
    final boolean useSSL = server != null
        && server.getConfiguration().getValueAsBoolean(GlobalConfiguration.NETWORK_USE_SSL);
    final Map<RaftPeerId, String> peerAddresses = new LinkedHashMap<>();
    for (final Map.Entry<RaftPeerId, String> entry : peerProbeUrls(useSSL).entrySet()) {
      if (entry.getValue() == null) {
        LogManager.instance().log(this, Level.WARNING,
            "Bootstrap: peer %s has no known HTTP address that identifies it and is not this node's own; the election "
                + "assumes it holds NO local data. Declare each node's 'http' port explicitly in %s", entry.getKey(),
            GlobalConfiguration.HA_SERVER_LIST.getKey());
        continue;
      }
      peerAddresses.put(entry.getKey(), entry.getValue());
    }

    // The fallback is the rule, but it is not silent: these probes carry the cluster token, and an operator who
    // set arcadedb.ssl.enabled has no other way to learn that some of them went out in the clear (issue #7546). It is
    // said by PeerRequest as each probe is built, in queryPeer (issue #9999).

    // One client for the whole fan-out, closed when it has finished. collectRemoteStatesWithRetry cancels a
    // timed-out future rather than waiting on it, so a send CAN still be running when close() is reached;
    // close() is an orderly shutdown that waits for it, and every request below carries its own
    // .timeout(attemptTimeoutMs), so that wait is bounded by the per-attempt budget rather than open-ended.
    //
    // A failure to BUILD it is not a reason to send the cluster token in the clear. The affected probes fail
    // instead, definitively (see queryPeer), so the election treats those peers as holding no local data -
    // which is why the log below is SEVERE and says so: on a node whose truststore cannot be read the choice
    // is between an unencrypted probe and a baseline chosen without that peer's answer, and this takes the
    // second (issue #7563).
    HttpClient httpsClient = null;
    if (peerAddresses.values().stream().anyMatch(url -> url.startsWith("https://")))
      try {
        httpsClient = newTrustingClient(server);
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.SEVERE,
            "Bootstrap: cannot build the HTTPS client from the cluster truststore, so every bootstrap-state probe "
                + "that resolved an HTTPS endpoint fails rather than being downgraded to plain HTTP. If those peers "
                + "never answer, the election proceeds assuming they hold NO local data - fix %s before letting it "
                + "settle: %s",
            GlobalConfiguration.NETWORK_SSL_TRUSTSTORE.getKey(), e.getMessage());
      }

    final List<RaftPeerId> assumedEmpty = new ArrayList<>();
    final Map<RaftPeerId, Map<String, PeerState>> remoteStates;
    try (final HttpClient probeClient = httpsClient) {
      remoteStates = collectRemoteStatesWithRetry(
          peerAddresses, (pid, url, attemptMs) -> queryPeer(pid, url, dbFilter, attemptMs, probeClient, announceBody),
          timeoutMs, Math.min(timeoutMs, probeAttemptTimeoutMs), probeRetryBackoffMs,
          haServer::isLeader, assumedEmpty);
    }

    // Any configured peer that never returned a usable state after retries: warn loudly and state
    // exactly what the election assumes for it (empty baseline) so the operator can reason about
    // whether a stale baseline could have been chosen (issue #5273).
    if (!assumedEmpty.isEmpty())
      LogManager.instance().log(this, Level.SEVERE,
          """
          Bootstrap: peers %s did not return a usable state within %dms (after retries); the election \
          ASSUMES they hold no local data (empty baseline) and proceeds with the peers that responded. \
          If one of these peers actually holds the freshest copy it will resync from the elected leader \
          when it reconnects.""",
          assumedEmpty, timeoutMs);

    // Pivot: from peer→db→state to db→list of (peer, state).
    final Map<String, List<PeerState>> byDb = new HashMap<>();
    for (final var entry : selfStates.entrySet())
      byDb.computeIfAbsent(entry.getKey(), k -> new ArrayList<>()).add(entry.getValue());
    for (final var byPeer : remoteStates.values())
      for (final var entry : byPeer.entrySet())
        byDb.computeIfAbsent(entry.getKey(), k -> new ArrayList<>()).add(entry.getValue());
    return byDb;
  }

  /**
   * Round-based, retrying collection of remote peer states. Each round probes every still-unresolved
   * peer in parallel (via {@code prober}); peers that answer with data are resolved, peers that answer
   * with a retryable failure (401/403/5xx/unreachable - typically a peer whose HTTP/security stack is
   * still initializing during a parallel cold boot, issue #5273) are re-probed on the next round after
   * {@code backoffMs}. The loop stops when every peer is resolved, the {@code overallTimeoutMs} budget
   * is exhausted, or {@code keepGoing} reports this node is no longer the leader. Peers still
   * unresolved at the end are added to {@code assumedEmptyOut} so the caller can log what the election
   * assumes for them. Package-private and static so the retry/backoff/deadline logic is unit-testable
   * with an injected {@code prober} and no real HTTP.
   */
  static Map<RaftPeerId, Map<String, PeerState>> collectRemoteStatesWithRetry(
      final Map<RaftPeerId, String> peerAddresses, final ProbeFunction prober,
      final long overallTimeoutMs, final long attemptTimeoutMs, final long backoffMs,
      final BooleanSupplier keepGoing, final List<RaftPeerId> assumedEmptyOut) {
    final Map<RaftPeerId, Map<String, PeerState>> results = new HashMap<>();
    // Peers still needing a definitive answer; the address is kept so we can re-probe.
    final Map<RaftPeerId, String> pending = new LinkedHashMap<>(peerAddresses);
    // Monotonic deadline: nanoTime is immune to wall-clock steps and the (now - start) form is
    // overflow-safe.
    final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(overallTimeoutMs);
    while (!pending.isEmpty() && System.nanoTime() < deadlineNanos && keepGoing.getAsBoolean()) {
      final long remainingMs = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
      final long perAttemptMs = Math.max(1, Math.min(remainingMs, attemptTimeoutMs));

      // Fan out this round in parallel.
      final Map<RaftPeerId, CompletableFuture<ProbeOutcome>> round = new LinkedHashMap<>();
      for (final Map.Entry<RaftPeerId, String> e : pending.entrySet())
        round.put(e.getKey(), prober.probe(e.getKey(), e.getValue(), perAttemptMs));

      boolean anyRetryable = false;
      for (final Map.Entry<RaftPeerId, CompletableFuture<ProbeOutcome>> e : round.entrySet()) {
        final RaftPeerId peerId = e.getKey();
        ProbeOutcome outcome;
        try {
          outcome = e.getValue().get(perAttemptMs, TimeUnit.MILLISECONDS);
        } catch (final TimeoutException te) {
          e.getValue().cancel(true);
          outcome = ProbeOutcome.retryable("probe timed out");
        } catch (final Exception ex) {
          outcome = ProbeOutcome.retryable(ex.getMessage());
        }
        switch (outcome.result()) {
        case OK -> {
          results.put(peerId, outcome.states());
          pending.remove(peerId);
        }
        case FATAL ->
          // Definitive answer that isn't going to change on retry (e.g. Raft HA not enabled on the
          // peer): stop probing it. It ends up in assumedEmptyOut below.
          pending.remove(peerId);
        case RETRYABLE -> anyRetryable = true;
        }
      }

      if (!pending.isEmpty() && anyRetryable && System.nanoTime() < deadlineNanos && keepGoing.getAsBoolean()) {
        try {
          Thread.sleep(backoffMs);
        } catch (final InterruptedException ie) {
          Thread.currentThread().interrupt();
          break;
        }
      }
    }

    if (assumedEmptyOut != null)
      for (final RaftPeerId peerId : peerAddresses.keySet())
        if (!results.containsKey(peerId))
          assumedEmptyOut.add(peerId);
    return results;
  }

  /**
   * Whether an HTTP status returned by a peer's {@code /bootstrap-state} probe should be retried
   * (rather than concluded as "no state"). {@code 401}/{@code 403} are the common case during a
   * parallel cold boot: the probed peer's HTTP server is up but its security stack is still
   * initializing so the shared cluster credentials are momentarily rejected (issue #5273).
   * {@code 408}/{@code 425}/{@code 429} and any {@code 5xx} are likewise transient "not ready yet"
   * answers. Everything else (notably {@code 200} success and {@code 400}/{@code 404} "Raft HA not
   * enabled / no such endpoint") is definitive.
   */
  static boolean isRetryableProbeStatus(final int statusCode) {
    return statusCode == 401 || statusCode == 403 || statusCode == 408 || statusCode == 425
        || statusCode == 429 || statusCode >= 500;
  }

  /**
   * The bootstrap-state URL of every live peer but this node, in peer order, for the two fan-outs of a pass: the
   * state collection and the conclusion broadcast. A peer with no endpoint this node may dial maps to {@code null}
   * rather than being left out, so the collection can name it in its warning and count it as holding no data.
   * <p>
   * Both halves are asked the two questions every other peer dial asks ({@link PeerDialAddress}): does the address
   * identify this peer alone, and is it this node's own? An endpoint that fails either is withheld, because a probe
   * sent to it is answered by the wrong node - most often by this one, with its own state - and the election would
   * file that answer under the peer's id and pick a baseline from it without a line in the log.
   * <ul>
   * <li>The HTTPS half goes through {@link PeerDialAddress#encryptedEndpointOf}. The raw resolver derives a missing
   * {@code https} port as the peer's Raft host plus <em>this</em> node's HTTPS port, so on a cluster whose nodes
   * differ by port and declare only their {@code http} ports every peer collapsed onto this node's own listener, and
   * {@link #chooseUrl} preferred that over the declared HTTP endpoint (issue #8033). Withheld, the probe falls back
   * to the plain-HTTP half.</li>
   * <li>The plain-HTTP half stays restricted to the {@code http} endpoint each peer DECLARED in
   * {@link GlobalConfiguration#HA_SERVER_LIST}, as it always was, and is additionally withheld when that declared
   * endpoint is shared with another peer or is this node's own spelled another way ({@code 127.0.0.1} against
   * {@code localhost}).</li>
   * </ul>
   */
  Map<RaftPeerId, String> peerProbeUrls(final boolean useSSL) {
    final RaftPeerId localId = haServer.getLocalPeerId();
    final Map<RaftPeerId, String> httpAddresses = haServer.getHttpAddresses();
    // Resolved once for the whole fan-out rather than once per peer.
    final String localHttpAddress = haServer.getLocalHttpAddress();
    final Map<RaftPeerId, String> urls = new LinkedHashMap<>();
    for (final RaftPeer peer : haServer.getLivePeers()) {
      final RaftPeerId peerId = peer.getId();
      if (peerId.equals(localId))
        continue;
      final String httpAddress = declaredHttpEndpointOf(peerId, httpAddresses.get(peerId), localHttpAddress);
      final String httpsAddress = useSSL ? PeerDialAddress.encryptedEndpointOf(haServer, peerId) : null;
      urls.put(peerId, chooseUrl(httpAddress, httpsAddress, useSSL));
    }
    return urls;
  }

  /**
   * {@code declared} when it identifies {@code peerId} alone and is not this node's own endpoint, {@code null}
   * otherwise. The same checks {@link PeerDialAddress#resolve} makes on its HTTP arm, restricted to the declared
   * endpoint: the unambiguous accessor answers with the declared address whenever there is one, so any other answer
   * means the declaration identifies nobody.
   */
  private String declaredHttpEndpointOf(final RaftPeerId peerId, final String declared, final String localHttpAddress) {
    if (declared == null || !declared.equals(haServer.getUnambiguousPeerHttpAddress(peerId)))
      return null;
    if (localHttpAddress != null && RaftHAServer.isSameHttpEndpoint(localHttpAddress, declared))
      return null;
    return declared;
  }

  /**
   * Picks the URL this probe is sent to. Prefers the peer's HTTPS endpoint when SSL is enabled and one
   * resolves; otherwise plain HTTP. {@code null} when no usable address was provided. Package-private and
   * pure for unit testing.
   * <p>
   * The same rule {@link LeaderDatabaseQuery#chooseEndpoint} applies to <em>the same endpoint</em>, and
   * {@link PeerCapabilityQuery#chooseUrl}, {@code SnapshotInstaller} and {@code LeaderDial} apply to the
   * other peer-to-peer dials. This probe was the one left hardcoded to {@code http://} (issue #7546,
   * folded into issue #7563), which put the cluster token in the clear on every round of a cold boot of
   * an {@code arcadedb.ssl.enabled} cluster.
   * <p>
   * Falling back to plain HTTP when no HTTPS endpoint resolves is deliberate and matches every sibling:
   * an SSL cluster that never declared the optional 5th field of {@code arcadedb.ha.serverList} has only
   * the plain listener to be reached on, and refusing there would stop it bootstrapping at all.
   */
  static String chooseUrl(final String httpAddr, final String httpsAddr, final boolean useSSL) {
    if (useSSL && httpsAddr != null)
      return "https://" + httpsAddr + BOOTSTRAP_STATE_ROUTE;
    if (httpAddr != null)
      return "http://" + httpAddr + BOOTSTRAP_STATE_ROUTE;
    return null;
  }

  /**
   * Builds the authenticated {@code POST /api/v1/cluster/bootstrap-state} request for {@code url}.
   * Shared by the election's async fan-out and the synchronous single-peer probe
   * {@link #fetchBootstrapState}, so both reach the endpoint with the same credentials (issue #6124) and
   * on the same scheme (issue #7563).
   */
  static HttpRequest bootstrapStateRequestTo(final String url, final boolean sslEnabled, final String clusterToken,
      final long timeoutMs) {
    return bootstrapStateRequestTo(url, sslEnabled, clusterToken, timeoutMs, "{}");
  }

  /**
   * As {@link #bootstrapStateRequestTo(String, boolean, String, long)}, carrying {@code body} (issue #8368).
   * {@code sslEnabled} is this node's {@code arcadedb.ssl.enabled}: a plain {@code url} under it is a fallback, and is
   * said (issue #9999).
   */
  static HttpRequest bootstrapStateRequestTo(final String url, final boolean sslEnabled, final String clusterToken,
      final long timeoutMs, final String body) {
    return PeerRequest.newRequest(url, sslEnabled, BootstrapElection.class, "probing its bootstrap-state", clusterToken)
        .timeout(Duration.ofMillis(timeoutMs))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build();
  }

  /**
   * The plain-HTTP shorthand for {@link #bootstrapStateRequestTo}: the URL {@link #chooseUrl} builds for a peer
   * that resolves no HTTPS endpoint, which is every cluster with SSL off and every SSL cluster that declared no
   * {@code https} ports.
   * <p>
   * Both production callers now choose the scheme themselves and pass the finished URL, so the only caller left
   * here is {@code BootstrapStateProbeParsingTest}, which pins the credentials this request carries. Kept rather
   * than inlined into that test because the shape it pins - what the plain probe looks like on the wire - is
   * still a live shape, and the test predates this change.
   */
  static HttpRequest bootstrapStateRequest(final String httpAddr, final String clusterToken, final long timeoutMs) {
    return bootstrapStateRequestTo(chooseUrl(httpAddr, null, false), false, clusterToken, timeoutMs);
  }

  /**
   * A client carrying this node's cluster trust context, for a probe that resolved an HTTPS endpoint.
   * <p>
   * Built per use rather than cached, the same trade {@link LeaderDatabaseQuery} makes and for the same
   * reason: both callers are infrequent - one bootstrap election per cluster lifetime, one divergence probe
   * per check window of at least five minutes - so a handshake per probe costs nothing that a cache would
   * be worth the aliasing risk of. {@code HttpClient} is {@code AutoCloseable}, so the caller releases the
   * selector thread rather than leaking it. If either caller ever moves onto a hot path, take the cached
   * client from {@link RaftHAServer#getHttpsClients()} instead.
   */
  private static HttpClient newTrustingClient(final ArcadeDBServer server) throws IOException {
    return HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(5))
        .sslContext(SnapshotInstaller.buildSSLContext(server))
        .build();
  }

  /**
   * Parses a {@code /bootstrap-state} response body into the reported {@code (fingerprint, lastTxId)}
   * per database, restricted to {@code dbFilter}. Throws on a malformed body; callers decide whether
   * that is retryable. A database without the {@link #STATE_SETTLED} member is a settled one (issue #15924).
   */
  static Map<String, ArcadeStateMachine.BootstrapBaseline> parseBootstrapState(final String body,
      final Set<String> dbFilter) {
    return parseBootstrapState(new JSONObject(body), dbFilter);
  }

  /** As {@link #parseBootstrapState(String, Set)}, over an answer already parsed. */
  static Map<String, ArcadeStateMachine.BootstrapBaseline> parseBootstrapState(final JSONObject json,
      final Set<String> dbFilter) {
    final JSONArray dbs = json.getJSONArray("databases");
    final Map<String, ArcadeStateMachine.BootstrapBaseline> result = new HashMap<>();
    for (int i = 0; i < dbs.length(); i++) {
      final JSONObject db = dbs.getJSONObject(i);
      final String name = db.getString("name");
      if (dbFilter != null && !dbFilter.contains(name))
        continue;
      result.put(name, new ArcadeStateMachine.BootstrapBaseline(db.getString("fingerprint"), db.getLong("lastTxId"),
          db.getBoolean(STATE_SETTLED, true)));
    }
    return result;
  }

  /**
   * Synchronous single-peer {@code /bootstrap-state} probe (issue #6124), used to re-verify a database
   * that the bootstrap overwrite guard left diverged against the current leader. Returns {@code null}
   * on any failure (unreachable peer, non-200, malformed body) - the caller retries on a later health
   * tick rather than drawing a conclusion from a failed probe.
   */
  static Map<String, ArcadeStateMachine.BootstrapBaseline> fetchBootstrapState(final ArcadeDBServer server,
      final String expectedPeerId, final String httpAddr, final String httpsAddr, final String clusterToken, final Set<String> dbFilter,
      final long timeoutMs) {
    final boolean useSSL = server != null
        && server.getConfiguration().getValueAsBoolean(GlobalConfiguration.NETWORK_USE_SSL);
    final String url = chooseUrl(httpAddr, httpsAddr, useSSL);
    if (url == null)
      return null;
    try {
      final HttpRequest request = bootstrapStateRequestTo(url, useSSL, clusterToken, timeoutMs);
      // Bounded by sendBounded rather than by the request timeout alone, which on JDK 21-25 stops at the response
      // headers: a leader that stalls inside its body would otherwise park the state-machine thread asking for its
      // bootstrap baselines with no bound at all (issue #8472).
      final HttpResponse<String> response;
      if (url.startsWith("https://"))
        try (final HttpClient client = newTrustingClient(server)) {
          response = LeaderDial.sendBounded(client, request, HttpResponse.BodyHandlers.ofString(), timeoutMs);
        }
      else
        response = LeaderDial.sendBounded(HTTP, request, HttpResponse.BodyHandlers.ofString(), timeoutMs);
      if (response.statusCode() != 200) {
        LogManager.instance().log(BootstrapElection.class, Level.INFO,
            "bootstrap-state probe of %s answered HTTP %d", url, response.statusCode());
        return null;
      }
      final JSONObject json = new JSONObject(response.body());
      // A verdict on the leader's fingerprints from another node's would clear or raise a divergence it never had
      // (issue #8658); refused like a failed probe, so the mark stays as it was and the next window asks again.
      LeaderDatabaseQuery.requireAnsweredBy(json, expectedPeerId, url);
      return parseBootstrapState(json, dbFilter);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    } catch (final LeaderDatabaseQuery.WrongPeerAnsweredException e) {
      LogManager.instance().log(BootstrapElection.class, Level.WARNING, "bootstrap-state probe refused: %s", e.getMessage());
      return null;
    } catch (final Exception e) {
      LogManager.instance().log(BootstrapElection.class, Level.INFO,
          "bootstrap-state probe of %s failed: %s", httpAddr, e.getMessage());
      return null;
    }
  }

  /**
   * @param url         the full {@code /bootstrap-state} URL for this peer, scheme already chosen by
   *                    {@link #chooseUrl}
   * @param httpsClient the trust-carrying client for an HTTPS {@code url}, or {@code null} when none could be
   *                    built - in which case the probe fails retryably rather than going out in the clear
   */
  // Package-private rather than private so a test can drive the no-client branch below, which answers before
  // anything else on this object is touched.
  // @VisibleForTesting
  CompletableFuture<ProbeOutcome> queryPeer(final RaftPeerId peerId,
      final String url, final Set<String> dbFilter, final long attemptTimeoutMs, final HttpClient httpsClient) {
    return queryPeer(peerId, url, dbFilter, attemptTimeoutMs, httpsClient, "{}");
  }

  /**
   * This node's {@code arcadedb.ssl.enabled}: under it a probe to a plain URL is a fallback (issue #9999). {@code false}
   * with no server, which only a unit test that builds the election without one has.
   */
  private boolean sslEnabled() {
    return server != null && server.getConfiguration().getValueAsBoolean(GlobalConfiguration.NETWORK_USE_SSL);
  }

  /**
   * As {@link #queryPeer(RaftPeerId, String, Set, long, HttpClient)}, with the probe carrying {@code body} - the pass's
   * announce, from {@link #collectStates}.
   */
  CompletableFuture<ProbeOutcome> queryPeer(final RaftPeerId peerId, final String url, final Set<String> dbFilter,
      final long attemptTimeoutMs, final HttpClient httpsClient, final String body) {
    final boolean https = url.startsWith("https://");
    if (https && httpsClient == null)
      // FATAL, not RETRYABLE, and the difference is two minutes of every election. The client is built ONCE
      // for the whole fan-out and never rebuilt between rounds, so this outcome cannot change on a retry -
      // which is exactly what ProbeResult.FATAL means. Reported as retryable it kept the peer in `pending`,
      // and collectRemoteStatesWithRetry re-probed it every probeRetryBackoffMs until HA_BOOTSTRAP_TIMEOUT_MS
      // (default 120 s) ran out before reaching the same conclusion it could have reached on the first
      // attempt (code review on PR #7838). FATAL drops the peer now; it still lands in assumedEmptyOut, so
      // the SEVERE line that names the peers whose state the election had to assume is unchanged.
      return CompletableFuture.completedFuture(
          ProbeOutcome.fatal("no HTTPS client could be built from the cluster truststore"));

    final HttpRequest request = bootstrapStateRequestTo(url, sslEnabled(), haServer.getClusterToken(), attemptTimeoutMs,
        body);

    return (https ? httpsClient : HTTP).sendAsync(request, HttpResponse.BodyHandlers.ofString())
        .thenApply(resp -> {
          final ProbeOutcome outcome = probeOutcomeOf(peerId, resp.statusCode(), resp.body(), dbFilter);
          if (outcome.result() != ProbeResult.OK) {
            // A transient status is expected during a parallel cold boot and is retried, so it is logged at INFO (not
            // WARNING) to avoid alarming operators mid-recovery (issue #5273). A malformed answer is retried too, but
            // stays a WARNING as it always was: it is not what a peer still starting up sends.
            final boolean quiet = outcome.result() == ProbeResult.RETRYABLE && !outcome.detail().startsWith(MALFORMED_ANSWER);
            LogManager.instance().log(this, quiet ? Level.INFO : Level.WARNING,
                "Bootstrap: probe of peer %s at %s gave no usable state: %s%s", peerId, url, outcome.detail(),
                outcome.result() == ProbeResult.RETRYABLE ? " (retrying within the bootstrap budget)" : "");
          }
          return outcome;
        })
        .exceptionally(t -> {
          LogManager.instance().log(this, Level.INFO,
              "Bootstrap: failed to query peer %s (transient; retrying within the bootstrap budget): %s",
              peerId, t.getMessage());
          return ProbeOutcome.retryable(t.getMessage());
        });
  }

  /**
   * What one {@code /bootstrap-state} answer from the probe of {@code peerId} tells the election. Package-private and
   * pure for unit testing.
   * <p>
   * A 200 counts as {@code peerId}'s state only when the answer names {@code peerId} as the node that wrote it (issue
   * #8548). The election files the answer under the id of the peer it meant to ask, so an answer from another node -
   * the dialled address being another peer's, or a server of another cluster on the same host - would otherwise elect
   * from a {@code lastTxId} and fingerprint that peer does not hold, without a line in the log. Every build that serves
   * this endpoint names itself in {@code peerId}, so an answer that names nobody is refused too. The refusal is
   * {@code FATAL}: the address is resolved once per pass, so a retry would dial the same node and get the same answer
   * until the bootstrap budget ran out. The peer then reaches the SEVERE line naming the peers the election assumes
   * hold no data.
   * <p>
   * "Assumed empty" is the conscious choice here, not a neutral one: a peer that really holds the freshest copy behind
   * a misdeclared address is outvoted. It is no worse than before - that peer's own state was never read then either,
   * only replaced by another node's - and it is the same outcome as for an unreachable peer, so it needs no new
   * handling. Failing the pass instead would turn one wrong port into a cluster that cannot bootstrap at all.
   */
  static ProbeOutcome probeOutcomeOf(final RaftPeerId peerId, final int status, final String body,
      final Set<String> dbFilter) {
    if (status != 200)
      return isRetryableProbeStatus(status) ? ProbeOutcome.retryable("HTTP " + status) : ProbeOutcome.fatal("HTTP " + status);
    try {
      final JSONObject json = new JSONObject(body);
      final String answeredBy = json.getString("peerId", "");
      if (!answeredBy.equals(peerId.toString()))
        return ProbeOutcome.fatal("the answer was written by " + (answeredBy.isEmpty() ? "a node that names no peer" :
            "peer '" + answeredBy + "'") + ", not by '" + peerId + "': the address does not identify that peer "
            + "(declare each node's 'http' port explicitly in " + GlobalConfiguration.HA_SERVER_LIST.getKey() + ")");

      final Map<String, PeerState> result = new HashMap<>();
      for (final Map.Entry<String, ArcadeStateMachine.BootstrapBaseline> e : parseBootstrapState(json, dbFilter).entrySet())
        result.put(e.getKey(), new PeerState(peerId, e.getKey(), e.getValue().fingerprint(), e.getValue().lastTxId(),
            e.getValue().settled()));
      return ProbeOutcome.ok(result);
    } catch (final Exception e) {
      return ProbeOutcome.retryable(MALFORMED_ANSWER + e.getMessage());
    }
  }

  /** Prefix of the {@link ProbeOutcome#detail()} {@link #probeOutcomeOf} gives an answer it cannot parse. */
  static final String MALFORMED_ANSWER = "malformed JSON: ";

  // @VisibleForTesting
  Map<String, PeerState> computeLocalStates(final RaftPeerId localId, final Set<String> dbFilter) {
    final Map<String, PeerState> result = new HashMap<>();
    final long settleDeadline = System.currentTimeMillis() + BootstrapFingerprint.SETTLE_MAX_WAIT_MILLIS;
    for (final String dbName : server.getOpenOrIdleDatabaseNames()) {
      if (!dbFilter.contains(dbName))
        continue;
      try {
        final ArcadeStateMachine.BootstrapBaseline local = ArcadeStateMachine.localBootstrapState(server.getDatabaseForOperator(dbName),
            BootstrapDivergenceCheck.settleBudget(settleDeadline));
        if (local == null)
          continue;
        result.put(dbName, new PeerState(localId, dbName, local.fingerprint(), local.lastTxId(), local.settled()));
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING,
            "Bootstrap: cannot compute local state for '%s': %s", dbName, e.getMessage());
      }
    }
    return result;
  }

  private List<String> collectLocalDatabaseNames() {
    final List<String> out = new ArrayList<>();
    for (final String dbName : server.getOpenOrIdleDatabaseNames())
      if (!ArcadeDBServer.isReservedDatabaseName(dbName))
        out.add(dbName);
    return out;
  }

  /**
   * Elect a single cluster-wide bootstrap source and act on it: either commit a baseline for every
   * local database (when the local peer is elected) or transfer leadership once to the elected peer
   * without committing anything (when a remote peer is elected). See the class Javadoc for why a
   * single source is both correct and sufficient under ArcadeDB's one-leader-per-cluster model.
   */
  private Outcome decideAndAct(final Map<String, List<PeerState>> states, final List<String> held, final String passId,
      final List<String> committedOut) {
    final RaftPeerId localId = haServer.getLocalPeerId();
    final long timeoutMs = server.getConfiguration()
        .getValueAsLong(GlobalConfiguration.HA_BOOTSTRAP_TIMEOUT_MS);

    final RaftPeerId source = electSourceNode(states, localId);

    // No peer reported any data for any database (every lastTxId is -1): the offline-bootstrap path
    // adds no value - there is nothing to ship and nothing to compare against. Skip silently.
    if (source == null)
      return Outcome.SKIPPED_NO_DATABASES;

    if (!source.equals(localId)) {
      // A remote peer is the elected source. Hand off Raft leadership to it WITHOUT committing
      // anything (commit index stays 0), so its own notifyLeaderChanged callback re-runs the
      // protocol, elects itself, and commits every database from its local copies.
      LogManager.instance().log(this, Level.INFO,
          "Bootstrap: transferring leadership to elected source %s (freshest copy of the cluster)", source);
      // This node is about to become a follower of a pass that may reject its copies (issue #8368). The elected
      // source's pass announces to it too, but only after the transfer and its own collection. The hold this pass
      // took at its start (issue #8409) has no deadline, because this pass concludes it; from here the new source's
      // pass does, and a source that dies sends no conclusion, so the hold is replaced by a bounded one.
      // Every database this pass holds, not only those the collection reported: one missing from the states (dropped
      // locally mid-pass) would otherwise keep its unbounded self-hold, since a transfer concludes nothing here.
      final Set<String> toHold = new HashSet<>(states.keySet());
      toHold.addAll(held);
      final ArcadeStateMachine stateMachine = haServer.getStateMachine();
      // Announced only once the source is proven reachable, so a screen that refuses leaves the unbounded self-hold alone.
      // Deliberately not rolled back if the transfer itself then fails: that is the behaviour of a failed transfer before #8714
      final Runnable announce = () -> {
        if (stateMachine != null)
          stateMachine.announceBootstrapPass(passId, toHold, 2L * timeoutMs);
      };
      try {
        transferToElectedSource(source.toString(), timeoutMs, REACHABILITY_WAIT_MS, announce);
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING,
            "Bootstrap: leadership transfer to %s failed or was not issued (a slow source may exceed its budget slice): %s; "
                + "will retry next term", source, e.getMessage());
        throw new RuntimeException(e);
      }
      return Outcome.TRANSFERRED;
    }

    // We are the elected source. Commit one BOOTSTRAP_FINGERPRINT_ENTRY per database we hold, all
    // from our local copies, in a deterministic order (sorted by database name).
    boolean anyCommitted = false;
    final List<String> dbNames = new ArrayList<>(states.keySet());
    Collections.sort(dbNames);

    // Every sample is settled BEFORE the first baseline is committed (issue #15924): the apply of that one closes first
    // formation, so a database left out of this pass gets no baseline from a later one.
    final Map<String, PeerState> toCommit = settledLocalStates(states, dbNames, localId);

    for (final String dbName : dbNames) {
      final PeerState sampled = localStateFor(states.get(dbName), localId);
      final PeerState local = sampled == null ? null : toCommit.get(dbName);
      if (sampled != null && local == null)
        // Not settled, said by settledLocalStates
        continue;
      if (local == null || local.lastTxId < 0) {
        // The elected source contributes no usable bootstrap state for this database, so there is
        // nothing to seed from it and its baseline is skipped. This is only reachable when an operator
        // staged a database onto a different node outside Raft, OR when this database was not part of
        // the elected source's own reported state at election time. Distinguish the two so the message
        // is not misleading during an outage recovery (issue #5273): "no local data" here means "no
        // bootstrap state / no committed transaction id", NOT "the database files are missing" - any
        // on-disk copy is left untouched and reconciled by the overwrite guard if a baseline is
        // committed for it later.
        if (local == null)
          LogManager.instance().log(this, Level.WARNING,
              "Bootstrap: elected source %s did not report bootstrap state for '%s' (database not present or not yet "
                  + "open on this node at election time); skipping its baseline. Any on-disk copy is left untouched.",
              localId, dbName);
        else
          LogManager.instance().log(this, Level.WARNING,
              "Bootstrap: elected source %s holds '%s' but it reports no committed transaction id (lastTxId=-1); "
                  + "nothing to seed, skipping its baseline. The on-disk copy is left untouched.", localId, dbName);
        continue;
      }

      LogManager.instance().log(this, Level.INFO,
          "Bootstrap source for '%s': peer=%s, lastTxId=%d, fingerprint=%s",
          dbName, local.peerId, local.lastTxId, abbreviate(local.fingerprint));
      try {
        RaftHAServer.requireTransactionBroker(haServer)
            .replicateBootstrapFingerprint(dbName, local.fingerprint, local.lastTxId);
        committedOut.add(dbName);
        anyCommitted = true;
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.WARNING,
            "Bootstrap: failed to commit BOOTSTRAP_FINGERPRINT_ENTRY for '%s': %s", dbName, e.getMessage());
        // Re-throw to let runIfEligible() back off; we'll retry next term.
        throw new RuntimeException(e);
      }
    }

    return anyCommitted ? Outcome.COMMITTED : Outcome.SKIPPED_NO_DATABASES;
  }

  /**
   * Elect the single cluster-wide bootstrap source from the collected per-database peer states.
   * <p>
   * Each database votes for every peer holding its freshest ({@code max lastTxId}) copy. The winner
   * is the peer with the most votes (freshest for the most databases), tie-broken by highest
   * aggregate {@code lastTxId} across databases, then a preference for the local peer (to avoid an
   * unnecessary leadership transfer when the local peer is already as fresh as the best), then the
   * lexicographically-lowest peer id for full determinism. The function is order-independent so
   * every peer computing it from the same data reaches the same winner.
   *
   * @return the elected source peer id, or {@code null} when no peer reported any data.
   */
  static RaftPeerId electSourceNode(final Map<String, List<PeerState>> states, final RaftPeerId localId) {
    final Map<RaftPeerId, Integer> votes = new HashMap<>();
    final Map<RaftPeerId, Long> aggregate = new HashMap<>();
    for (final List<PeerState> peerStates : states.values()) {
      if (peerStates == null || peerStates.isEmpty())
        continue;
      long max = -1;
      for (final PeerState ps : peerStates)
        if (ps.lastTxId > max)
          max = ps.lastTxId;
      if (max < 0)
        continue; // no data for this database anywhere
      for (final PeerState ps : peerStates) {
        if (ps.lastTxId < 0)
          continue;
        aggregate.merge(ps.peerId, ps.lastTxId, Long::sum);
        if (ps.lastTxId == max)
          votes.merge(ps.peerId, 1, Integer::sum);
      }
    }
    if (votes.isEmpty())
      return null;

    final List<RaftPeerId> candidates = new ArrayList<>(votes.keySet());
    candidates.sort(Comparator.comparing(RaftPeerId::toString));
    RaftPeerId best = null;
    int bestVotes = -1;
    long bestAggregate = -1;
    for (final RaftPeerId candidate : candidates) {
      final int candidateVotes = votes.get(candidate);
      final long candidateAggregate = aggregate.getOrDefault(candidate, 0L);
      if (best == null
          || candidateVotes > bestVotes
          || (candidateVotes == bestVotes && candidateAggregate > bestAggregate)
          || (candidateVotes == bestVotes && candidateAggregate == bestAggregate
              && candidate.equals(localId) && !best.equals(localId))) {
        best = candidate;
        bestVotes = candidateVotes;
        bestAggregate = candidateAggregate;
      }
    }
    return best;
  }

  /**
   * The local sample of every database the elected source reported, the unsettled ones taken again (issue #15924). A
   * database whose sample is still not settled is left out, and gets no baseline.
   * <p>
   * An unsettled sample pairs the fingerprint of files that miss a committed page with a {@code lastTxId} that counts
   * it. Committed as the baseline, it would make every follower holding the same data read its own copy as a
   * mismatched one and download this node's, and would be recorded on every node as the content the cluster started
   * from. So the pair is taken again, with a wait of its own: {@link #resettleMaxWaitMs}, shared by the databases of the
   * pass. Nothing writes to these copies meanwhile, the pass holds them (issue #8409).
   * <p>
   * A copy that does not settle within that is on a disk that keeps refusing a write, or behind a flush suspended for
   * longer than the pass can wait. Its baseline is skipped rather than the whole pass failed: the other databases are
   * not held back by it, and a failed pass is only run again at the next leader change, which may never come. The
   * followers keep their copies of it, as they do for a database the source reported no state for.
   */
  // @VisibleForTesting
  Map<String, PeerState> settledLocalStates(final Map<String, List<PeerState>> states, final List<String> dbNames,
      final RaftPeerId localId) {
    final Map<String, PeerState> result = new HashMap<>();
    long deadline = -1L;
    for (final String dbName : dbNames) {
      PeerState local = localStateFor(states.get(dbName), localId);
      if (local == null)
        continue;
      if (!local.settled && local.lastTxId >= 0) {
        if (deadline < 0)
          deadline = System.currentTimeMillis() + resettleMaxWaitMs;
        local = sampleLocalStateAgain(local, BootstrapDivergenceCheck.settleBudget(deadline));
        if (!local.settled) {
          LogManager.instance().log(this, Level.SEVERE,
              """
              Bootstrap: the copy of '%s' on the elected source %s still misses at least one committed page on disk \
              (a page write failed, or the page flush did not drain; see the warnings logged before), so its \
              fingerprint describes older files than its lastTxId=%d. No baseline is committed for it: the peers keep \
              their own copies of it, which are NOT verified against this one. To make a peer adopt this node's copy \
              once its disk accepts writes again, run POST /api/v1/cluster/resync/%s on that peer.""",
              dbName, localId, local.lastTxId, dbName);
          continue;
        }
      }
      result.put(dbName, local);
    }
    return result;
  }

  /** The local sample of one database taken again, waiting up to {@code maxWaitMillis} for it to settle; the first one when it cannot be read. */
  private PeerState sampleLocalStateAgain(final PeerState first, final long maxWaitMillis) {
    try {
      final ArcadeStateMachine.BootstrapBaseline again = ArcadeStateMachine.localBootstrapState(
          server.getDatabaseForOperator(first.dbName), maxWaitMillis, true);
      if (again != null)
        return new PeerState(first.peerId, first.dbName, again.fingerprint(), again.lastTxId(), again.settled());
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING,
          "Bootstrap: cannot compute local state for '%s' again: %s", first.dbName, e.getMessage());
    }
    return first;
  }

  /** Returns the local peer's state for a database from its per-peer state list, or {@code null}. */
  private static PeerState localStateFor(final List<PeerState> peerStates, final RaftPeerId localId) {
    if (peerStates == null)
      return null;
    for (final PeerState ps : peerStates)
      if (ps.peerId.equals(localId))
        return ps;
    return null;
  }

  /**
   * Shortens a 64-char fingerprint for logging. Package-private so the post-bootstrap divergence
   * verification in {@link ArcadeStateMachine} reports fingerprints in the same shape the bootstrap
   * election does (issue #6124).
   */
  static String abbreviate(final String fingerprint) {
    if (fingerprint == null || fingerprint.length() <= 16)
      return String.valueOf(fingerprint);
    return fingerprint.substring(0, 8) + "..." + fingerprint.substring(fingerprint.length() - 8);
  }

  /**
   * Per-peer per-database state collected during bootstrap.
   *
   * @param settled {@code false} when the fingerprint was computed over files that may miss a committed page (issue
   *                #15924). The source is elected on {@code lastTxId} alone, so only the local sample's is read: the
   *                pair the elected source commits
   */
  record PeerState(RaftPeerId peerId, String dbName, String fingerprint, long lastTxId, boolean settled) {
    PeerState(final RaftPeerId peerId, final String dbName, final String fingerprint, final long lastTxId) {
      this(peerId, dbName, fingerprint, lastTxId, true);
    }
  }

  /** A single peer probe, injected so {@link #collectRemoteStatesWithRetry} is testable without HTTP. */
  @FunctionalInterface
  interface ProbeFunction {
    CompletableFuture<ProbeOutcome> probe(RaftPeerId peerId, String url, long attemptTimeoutMs);
  }

  /** Classification of one {@code /bootstrap-state} probe attempt. */
  enum ProbeResult {
    OK,        // peer answered 200 with its state
    RETRYABLE, // transient failure (401/403/5xx/unreachable): re-probe within the budget
    FATAL      // definitive non-answer that won't change on retry (e.g. Raft HA not enabled)
  }

  /** Outcome of one {@code /bootstrap-state} probe attempt. {@code states} is non-null only for {@link ProbeResult#OK}. */
  record ProbeOutcome(ProbeResult result, Map<String, PeerState> states, String detail) {
    static ProbeOutcome ok(final Map<String, PeerState> states) {
      return new ProbeOutcome(ProbeResult.OK, states, null);
    }

    static ProbeOutcome retryable(final String detail) {
      return new ProbeOutcome(ProbeResult.RETRYABLE, null, detail);
    }

    static ProbeOutcome fatal(final String detail) {
      return new ProbeOutcome(ProbeResult.FATAL, null, detail);
    }
  }
}
