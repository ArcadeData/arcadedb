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

import com.arcadedb.log.LogManager;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.HAServerPlugin;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.server.monitor.PoolMetrics;
import com.arcadedb.utility.DedicatedThreadPool.PoolStats;
import com.arcadedb.utility.FileUtils;

import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

/**
 * Puts a node that came back <b>still a Raft member</b> back in step with the cluster's security documents
 * (issue #7833).
 * <p>
 * <b>Only a follower asks.</b> Both triggers below end in {@link #run}, which returns without asking anything
 * when this node leads - see the note there for why that is accepted rather than closed, and why it is now
 * logged.
 * <p>
 * <b>The once-per-start request is spent by asking, not by trying</b> (issue #8034). The latch is taken when a
 * request is submitted, but every exit that answers without having put the question to a peer releases it
 * again through {@link #settle}, so the request survives to be made at the first moment somebody can answer
 * it. The arm that makes this matter is the one where this node leads by the time the task runs: the window
 * between taking the latch on the REPLICA branch and running the task is the jitter plus
 * {@code RaftHAServer.waitForLocalApply()} plus the transport backoffs, and a node that restarts during a
 * failover and then wins the election lands in it routinely. Leading is not an answer, because nothing about
 * winning an election pushes this node's {@code <server-root>/config/} documents at its peers: a seed of them
 * is always something somebody ASKED for - an admission route, a configuration change that adds a peer, or
 * another node's own catch-up - and a step-down is none of those. So without the release that node stayed the
 * odd one out until the next cluster-wide security change of each kind.
 * <p>
 * Issue #7531 closed the case where a pod is ABSENT from the committed configuration and adds itself: the
 * leader notices the configuration change and seeds. A pod that restarts while it is still a member issues no
 * configuration change at all - {@code KubernetesAutoJoin} answers {@code Outcome.ALREADY_MEMBER} and no
 * {@code setConfiguration} is written - so no membership hook fires and nothing seeds it. That is the normal
 * outcome of a StatefulSet rolling restart with a retained PVC, of a node drain and reschedule, and of every
 * pod whose ordinal is inside the static {@code arcadedb.ha.serverList}: a configuration member from birth,
 * which the membership hook never sees added.
 *
 * <h2>Why it is not always benign, and which trigger answers which half</h2>
 * While the node was down the cluster may have committed security entries. If they are still in the leader's
 * retained log, catch-up replays them and the node converges on its own - nothing here is needed. If the log
 * has been purged and the node catches up by <b>snapshot install</b> instead, it does not converge: the three
 * documents live under {@code <server-root>/config/}, outside the database directory, and no snapshot carries
 * them. The node then serves requests against the security state it had when it went down - a user dropped
 * since, a group narrowed since, a token revoked since.
 * <ul>
 * <li>{@link #afterSnapshotInstall} is that case exactly, and it is the trigger that is strictly necessary: the
 * snapshot install is the one catch-up path that skips the entries.</li>
 * <li>{@link #onFirstLeaderObserved} is the belt and braces, once per node start, for every other way a node
 * can come back holding documents nobody will send it again - a config directory restored from a backup, a
 * volume re-created under a member that is still in the configuration, a node whose own snapshot index was
 * ahead of the entries. It is nearly free: see below.</li>
 * </ul>
 *
 * <h2>Why the common case writes nothing</h2>
 * The request carries this node's own fingerprints and the leader compares them against its own, so a rolling
 * restart of a cluster whose security state did not change while the pods were down costs one HTTP round trip
 * per pod and <b>no Raft entries</b>. Only a genuine mismatch is seeded, and it is seeded the ordinary way -
 * the leader replicates the documents to the whole cluster, under its own {@code ServerSecurity} monitor -
 * rather than being installed locally from a pulled copy. That is deliberate: a document installed on one node
 * only would leave that node's replicated-fingerprint baseline out of step with everyone else's, and the
 * baseline is what issue #7509's concurrency check is decided from on every node (issue #7693).
 *
 * <h2>Ordering</h2>
 * The once-per-start request waits, bounded, for this node's applied index to reach the commit index before
 * reading its own fingerprints, through {@code RaftHAServer.waitForLocalApply}: asking before catch-up
 * finishes would compare documents this node is about to be sent anyway, and answer a mismatch that the next
 * entry was going to fix. The snapshot-install trigger does
 * not wait - the install has just advanced the applied index to the snapshot point, which is the definition of
 * caught up for the documents a snapshot carries, and the ones it does not carry are precisely what is being
 * asked for.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class SecurityCatchUp implements AutoCloseable {

  /**
   * How many times a request that failed for a transient reason is retried, and the wait before the first
   * retry (doubled each time).
   * <p>
   * Without this the once-per-start request was spent whether or not it SUCCEEDED (CodeRabbit on PR #7854):
   * the latch was taken before the work ran, so a leader that was not resolvable for a moment, or a connection
   * refused while the leader was still binding its listener, burned the attempt for the lifetime of the node.
   * On a quiet cluster - one where no security change and no snapshot install follows - that leaves a member
   * serving the users, groups and tokens it came back with, which is the whole of issue #7833.
   */
  private static final int  TRANSIENT_ATTEMPTS    = 4;
  private static final long TRANSIENT_BACKOFF_MS  = 2_000L;
  /**
   * How long the once-per-start request spreads itself over, chosen per node.
   * <p>
   * A full-cluster restart elects one leader and every follower observes it at once, so without this they all
   * dial within milliseconds of each other (code review on PR #7854). Each request is cheap - a bounded poll
   * and three string comparisons - so the burst is unlikely to matter at the cluster sizes this targets, but
   * the leader is also the node everything else is waiting on at exactly that moment, and spreading the
   * arrivals costs nothing. Same reflex as {@code KubernetesAutoJoin}'s own join jitter.
   */
  private static final long START_JITTER_MS      = 3_000L;

  /** The least time between two requests {@link #askAgainIfUnconfirmed} submits. */
  static final long UNCONFIRMED_RETRY_INTERVAL_MS = 30_000L;

  /** Latch value meaning nobody holds the once-per-start request. Tokens are always greater than zero. */
  private static final long FREE = 0L;

  static final String THREAD_NAME = "arcadedb-raft-security-catchup";

  /** The file a pending forced seed is kept in across restarts (issue #7752), in the state-machine directory. */
  static final String FORCED_SEED_MARKER = "security-reseed-required";

  /**
   * The file that records, across restarts, that this node's security documents have not been confirmed against a
   * leader since its last snapshot install. Kept beside {@link #FORCED_SEED_MARKER}, in the state-machine directory.
   */
  static final String UNCONFIRMED_MARKER = "security-unconfirmed-since-install";

  /**
   * The once-per-start latch, as the token of the request that currently holds it, or {@link #FREE}.
   * <p>
   * A bare boolean cannot say WHOSE request it is, so whichever attempt finished first released it - including
   * one belonging to a different trigger whose own request had not been made yet (issue #8168). Every request
   * now carries the token it took the latch with, and only that request's outcome can release it: a stale
   * attempt finishing late finds the latch held by somebody else and leaves it alone.
   */
  private final AtomicLong         requestOwner        = new AtomicLong(FREE);
  private final AtomicLong         tokenSequence       = new AtomicLong();
  private final ThreadPoolExecutor executor;
  /**
   * Requests the executor refused - one already queued covers the work, or the node is stopping - published as the
   * {@code tasks.coalesced} column of the {@code pool=security_catch_up} executor row (issue #7856).
   */
  private final AtomicLong         coalescedRequests   = new AtomicLong();
  /**
   * Set by a snapshot install that covered a security entry this node had not made durable (issue #7752): the next
   * request asks the leader to seed whatever the fingerprints say. Consumed by the attempt that reaches the leader.
   */
  private final AtomicBoolean      forceSeed           = new AtomicBoolean();
  /** Where {@link #forceSeed} is kept across restarts, or null when there is nowhere to keep it (issue #7752). */
  private volatile Path            forcedSeedMarker;
  /**
   * Set by every snapshot install, and by a restart that finds {@link #UNCONFIRMED_MARKER}: this node's users, groups
   * and API tokens are not in the snapshot, so until a leader has answered this node's catch-up - in step, or seeded
   * with nothing left uncommitted - they may be older than the cluster's. While it is set this node does not publish
   * its own copies to the cluster (see {@code ArcadeStateMachine.securitySeedRefusal}) and reports a leader service
   * gap, so leadership is handed to a peer that is not in this state.
   * <p>
   * Cleared only by an attempt that started after the last install: {@link #installGeneration} tells the two apart.
   */
  private final AtomicBoolean      unconfirmed         = new AtomicBoolean();
  /** Counted up by every snapshot install, so an answer to a request made before the latest one clears nothing. */
  private final AtomicLong         installGeneration   = new AtomicLong();
  /** Where {@link #unconfirmed} is kept across restarts, or null when there is nowhere to keep it. */
  private volatile Path            unconfirmedMarker;
  /**
   * Set by {@link #close()}, under the {@link #unconfirmed} lock, and never cleared. An attempt that outlives its state
   * machine (the close waits for it only so long) must not clear the marker, which a replacement state machine may have
   * written for an install of its own since.
   */
  private          boolean         closedForConfirmation;
  /** When {@link #askAgainIfUnconfirmed} last submitted a request, in nanoseconds; 0 before the first. */
  private volatile long            lastUnconfirmedRetryNanos;
  /**
   * The executor's current worker, recorded by its thread factory, so {@link #awaitTermination(long)} can tell by
   * identity that it is running on it (issue #8364). One worker at a time, and one running a task is never replaced.
   */
  private volatile Thread          worker;

  SecurityCatchUp() {
    // Same shape as MembershipSecuritySeeder's worker and for the same reasons: core 0 so an idle server carries
    // no thread, max 1 so two catch-ups cannot interleave, daemon, one queue slot. A task dropped for want of
    // room is still safe for the WORK - the one already queued reads the fingerprints when it RUNS and therefore
    // covers the one dropped behind it - but it is not safe for the once-per-start LATCH: the queued task that
    // covers the dropped one may itself settle on an arm that releases the latch (NOBODY_TO_ASK), leaving the
    // dropped request both never made and recorded as made. Rearming on every rejection closes
    // that gap: the latch is released unless a later request took it over
    // (issue #8087). Only the dropped request's OWN hold is released (issue #8168): a snapshot install that took
    // the latch over from a queued request must not have it handed back by the rejection of the one it displaced.
    this.executor = new ThreadPoolExecutor(0, 1, 30L, TimeUnit.SECONDS, new ArrayBlockingQueue<>(1), r -> {
      final Thread thread = new Thread(r, THREAD_NAME);
      worker = thread;
      thread.setDaemon(true);
      return thread;
    }, (r, exec) -> onRejected(r));
  }

  /**
   * The first leader this node observes since it started, and only that one: the request is about this node
   * having been away, not about who leads now. A re-election on a running node changes nothing about the
   * documents this node holds, and firing on every one of them would put an HTTP round trip on a path that
   * already has an election to get through.
   * <p>
   * Called from the REPLICA branch of the leader-change callback, so a node that restarts and immediately wins
   * the election never asks. That is the same case {@link #run} describes when it finds this node leading, and
   * while it leads it has the same answer: there is nobody to ask. It is not the same answer afterwards, which
   * is why that arm releases the request again (issue #8034) - and this method is the trigger that then makes
   * it, on the leader change that puts this node back under somebody who can answer.
   */
  void onFirstLeaderObserved(final ArcadeDBServer server, final RaftHAServer raft) {
    final long token = tryTakeRequest();
    if (token != FREE)
      submit(token, server, raft, "this node rejoining the cluster as an existing member", true);
  }

  /**
   * Takes the once-per-start latch if nobody holds it.
   *
   * @return the new request's token, or {@link #FREE} when the latch is already held
   */
  long tryTakeRequest() {
    if (requestOwner.get() != FREE)
      return FREE;
    final long token = tokenSequence.incrementAndGet();
    return requestOwner.compareAndSet(FREE, token) ? token : FREE;
  }

  /**
   * Takes the once-per-start latch whether or not somebody holds it, displacing the holder (the latest takeover wins): the caller's request
   * is the one whose outcome now decides the latch, and the displaced attempt's late release is a no-op.
   *
   * @return the new request's token
   */
  long takeOverRequest() {
    final long token = tokenSequence.incrementAndGet();
    requestOwner.accumulateAndGet(token, Math::max);
    return token;
  }


  /**
   * Re-arms the once-per-start request, so the NEXT leader this node observes asks again.
   * <p>
   * Called when the request could not be completed for a transient reason after its own retries are spent, and
   * from {@link #settle} for every attempt that ended without asking anybody. The latch exists to stop a
   * re-election on a healthy node from dialling, not to make one unlucky moment permanent. It releases only the
   * hold {@code token} took (issue #8168).
   */
  private void rearm(final long token) {
    requestOwner.compareAndSet(token, FREE);
  }

  /**
   * A task the executor had no room for: its request was never made, so its own hold on the latch goes.
   * <p>
   * Known, accepted gap: if the rejected request had displaced an older one that is still queued or in flight and
   * later settles {@link Outcome#ASKED}, the latch ends up free after a request that was made, so one extra
   * catch-up can happen on the next leader change. The request is idempotent, and the queued task covers the work.
   */
  void onRejected(final Runnable task) {
    coalescedRequests.incrementAndGet();
    if (task instanceof Attempt attempt)
      rearm(attempt.token());
  }

  /** Load of the catch-up worker, for the {@code pool=security_catch_up} executor row (issue #7856). */
  PoolStats getPoolStats() {
    return PoolMetrics.statsOf(executor);
  }

  /** Cumulative requests the worker refused; see {@link #coalescedRequests}. */
  long getCoalescedRequests() {
    return coalescedRequests.get();
  }

  /** A queued request, carrying the token it took the latch with so a rejection can release exactly that hold. */
  record Attempt(long token, Runnable body) implements Runnable {
    @Override
    public void run() {
      body.run();
    }
  }

  /**
   * What one attempt did, as the once-per-start latch sees it (issue #8034).
   * <p>
   * The distinction the latch needs is <b>asked</b> versus <b>did not ask</b>, with one exception: a leader that
   * answers "you are behind, and these documents would not commit" has answered, but it has not put this node back in
   * step, so that answer is retried like a failed dial (issue #13447, see {@link #outcomeOfAnswer}). Only
   * {@link #ASKED} spends the request.
   */
  enum Outcome {
    /**
     * The leader answered that this node is in step, or seeded every document it was behind on. The request is
     * spent: there is nothing left to ask for.
     */
    ASKED,
    /**
     * Nothing was asked, so nothing was answered: this node leads and is itself the reference, there is no Raft
     * plugin to ask through, or the attempt was interrupted before it dialled. The request is released, so the
     * next leader this node observes makes it.
     */
    NOBODY_TO_ASK,
    /**
     * The dial failed for a reason a later attempt might not hit, or the leader answered with documents it could
     * not commit (issue #13447). The latch is left alone here - {@link #run} owns it across the retry budget and
     * releases it once the budget is spent.
     */
    TRANSIENT_FAILURE
  }

  /**
   * Applies an attempt's outcome to the once-per-start latch, and answers whether the attempt is finished.
   * <p>
   * Package-private rather than private so the latch discipline can be driven without a cluster.
   *
   * @param token the token of the request this attempt belongs to; the latch is released only if it still holds it
   * @return {@code true} when there is nothing left to retry, {@code false} when the caller should back off and
   * try again
   */
  boolean settle(final long token, final Outcome outcome) {
    if (outcome == Outcome.TRANSIENT_FAILURE)
      return false;
    if (outcome == Outcome.NOBODY_TO_ASK)
      // Nothing was asked, so the once-per-start request was not made. Releasing it here is what stops a node
      // that led through its own catch-up from staying out of step for good (issue #8034).
      rearm(token);
    return true;
  }

  /** Whether the once-per-start request has been made and not released. Visible for testing. */
  boolean hasRequestedSinceStart() {
    return requestOwner.get() != FREE;
  }

  /**
   * Puts the latch back to its at-start value, so a test can drive a trigger from a known state rather than
   * from whatever the server's own startup left behind. Same shape, and the same reason, as
   * {@code PeerRequest.rearmForTests()}.
   */
  void rearmForTests() {
    requestOwner.set(FREE);
  }

  /**
   * Takes the once-per-start latch directly, bypassing {@link #onFirstLeaderObserved}/{@link #submit} entirely
   * - which, since issue #8087, release it again immediately when there is nothing to queue. Lets a test put the
   * latch in its taken state to drive {@link #settle} on its own, the same way {@link #rearmForTests} lets one
   * put it back.
   *
   * @return the token of the request that now holds the latch
   */
  long takeRequestForTests() {
    return takeOverRequest();
  }

  /**
   * A leader-initiated snapshot install has just finished. This is the catch-up path that provably skips the
   * security entries, so the request is made every time rather than once.
   */
  void afterSnapshotInstall(final ArcadeDBServer server, final RaftHAServer raft) {
    afterSnapshotInstall(server, raft, false);
  }

  /**
   * {@link #afterSnapshotInstall(ArcadeDBServer, RaftHAServer)}, asking the leader to re-send the documents even when
   * this node's copies match when {@code undurableSecurityCovered}: the install covered a security entry whose effects
   * never reached this node's disk (issue #7752). The copies in memory are right, the files a restart would read back
   * are not, and the entry that would have repaired them on that restart is below the install's boundary. A re-sent
   * document is a new entry, past the boundary, which the Raft log keeps for as long as its own write fails.
   * <p>
   * Kept in a flag the attempt consumes rather than in the attempt itself, so it survives the coalescing of a queued
   * request, a leader that cannot be asked yet, and a transient failure, all of which retry without it otherwise.
   * <p>
   * It also survives a restart, in {@link #FORCED_SEED_MARKER} beside the Raft snapshot markers (see
   * {@link #keepForcedSeedIn}): a node that restarted after such an install and before the seed committed would come
   * back with the stale files and no entry to replay, and its once-per-start catch-up compares DOCUMENTS, which repairs a
   * stale document but not a stale compare-and-set record beside a current one. The marker is not kept in the
   * configuration directory, because that is the volume whose writes failed.
   */
  void afterSnapshotInstall(final ArcadeDBServer server, final RaftHAServer raft, final boolean undurableSecurityCovered) {
    markUnconfirmed();
    if (undurableSecurityCovered)
      // Under the same lock as forcedSeedMade, so an attempt finishing on the worker cannot read the flag clear, lose
      // the race to this install and then delete the marker it re-armed
      synchronized (forceSeed) {
        forceSeed.set(true);
        writeForcedSeedMarker();
      }
    // It also counts as the once-per-start request: a node that has just been reinstalled from a snapshot has
    // no earlier state left worth asking about separately. Taken here rather than after the answer, for the
    // same reason onFirstLeaderObserved takes it at submit time - it is what stops a second trigger dialling
    // while this one is in flight - and it is safe to take up front because every arm of the attempt that ends
    // without asking anybody releases it again (issue #8034), this trigger's own leader arm included.
    submit(takeOverRequest(), server, raft, "a snapshot install, which carries no security document", false);
  }

  /**
   * Keeps the pending forced seed in {@code directory} from now on, and restores one a previous run of this node left
   * there: the restart that lost the in-memory flag is the window the marker exists for. Called once, as the state
   * machine initializes, before any trigger can run.
   */
  void keepForcedSeedIn(final File directory) {
    if (directory == null)
      return;
    forcedSeedMarker = directory.toPath().resolve(FORCED_SEED_MARKER);
    if (Files.exists(forcedSeedMarker)) {
      forceSeed.set(true);
      LogManager.instance().log(this, Level.INFO,
          "A forced re-seed of the security documents was still pending when this node stopped: asking the leader for "
              + "them at the first opportunity (issue #7752)");
    }
    unconfirmedMarker = directory.toPath().resolve(UNCONFIRMED_MARKER);
    if (Files.exists(unconfirmedMarker)) {
      unconfirmed.set(true);
      LogManager.instance().log(this, Level.INFO,
          "This node's security documents were not confirmed against a leader since its last snapshot install when it "
              + "stopped: it does not seed them to the cluster, and does not keep leadership, until a leader confirms them");
    }
  }

  /**
   * Records that this node's security documents are not confirmed since a snapshot install, in memory and in
   * {@link #UNCONFIRMED_MARKER}. Under the same lock as {@link #confirmedSince}, so an attempt finishing on the worker
   * cannot clear the state an install has just set.
   */
  private void markUnconfirmed() {
    synchronized (unconfirmed) {
      installGeneration.incrementAndGet();
      unconfirmed.set(true);
      writeMarker(unconfirmedMarker, "the unconfirmed state of the security documents");
    }
  }

  /** The install generation an attempt about to ask the leader records, for {@link #confirmedSince}. */
  long installGeneration() {
    return installGeneration.get();
  }

  /**
   * A leader answered this node's catch-up with nothing left uncommitted: in step, or seeded. Clears the unconfirmed
   * state and its marker, unless a snapshot install happened after the attempt recorded {@code generation}, whose
   * documents that answer does not cover, or this instance was closed: the marker it shares with a replacement state
   * machine may record that one's install.
   */
  void confirmedSince(final long generation) {
    synchronized (unconfirmed) {
      if (closedForConfirmation || installGeneration.get() != generation || !unconfirmed.get())
        return;
      unconfirmed.set(false);
      final Path marker = unconfirmedMarker;
      if (marker != null)
        try {
          Files.deleteIfExists(marker);
        } catch (final IOException e) {
          // A marker left behind only means one more catch-up round trip after the next restart
          LogManager.instance().log(this, Level.FINE, "Could not remove '%s': %s", marker, e.getMessage());
        }
    }
    LogManager.instance().log(this, Level.FINE, "Security documents confirmed against the leader");
  }

  /**
   * Whether this node's security documents have not been confirmed against a leader since its last snapshot install.
   * One volatile read: asked on every health tick and before every cluster security seed.
   */
  boolean isUnconfirmedSinceInstall() {
    return unconfirmed.get();
  }

  /**
   * Asks the leader again while this node's documents are unconfirmed and no request is in flight, at most every
   * {@link #UNCONFIRMED_RETRY_INTERVAL_MS}. Without it a catch-up whose attempts all reported documents the leader could
   * not commit left the state set until the next leader change or install, even after the leader's owed seed had put
   * the documents back in step. Driven by the capability monitor's schedule on every role; a no-op on the leader, which
   * has nobody to ask, and one volatile read while the documents are confirmed.
   *
   * @return whether a request was submitted
   */
  boolean askAgainIfUnconfirmed(final ArcadeDBServer server, final RaftHAServer raft, final long nowNanos) {
    if (!unconfirmed.get() || server == null || raft == null || raft.isLeader())
      return false;
    final long last = lastUnconfirmedRetryNanos;
    if (last != 0L && nowNanos - last < TimeUnit.MILLISECONDS.toNanos(UNCONFIRMED_RETRY_INTERVAL_MS))
      return false;
    // Only while nobody holds the latch: a request in flight, an install's included, answers for this one
    final long token = tryTakeRequest();
    if (token == FREE)
      return false;
    lastUnconfirmedRetryNanos = nowNanos == 0L ? 1L : nowNanos;
    submit(token, server, raft, "security documents not confirmed since a snapshot install", false);
    return true;
  }

  private void writeForcedSeedMarker() {
    writeMarker(forcedSeedMarker, "the pending security re-seed");
  }

  private void writeMarker(final Path marker, final String what) {
    if (marker == null)
      return;
    try {
      Files.createFile(marker);
      syncDirectory(marker.getParent());
    } catch (final FileAlreadyExistsException alreadyPending) {
      // Recorded already: the marker records THAT the state holds, not how many times it was set
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not record %s in '%s'; it holds in memory, but a restart forgets it: %s", e, what, marker,
          e.getMessage());
    }
  }

  /** Takes the pending forced seed, if any (issue #7752): the attempt about to ask the leader is the one that makes it. */
  boolean takeForcedSeed() {
    return forceSeed.getAndSet(false);
  }

  /**
   * Puts a forced seed this attempt took back, because the attempt did not get it made: a transient failure, or a leader
   * that reported documents it could not seed. The next attempt or trigger makes it instead.
   */
  void forcedSeedNotMade(final boolean taken) {
    if (taken)
      forceSeed.set(true);
  }

  /**
   * How an attempt that reached the leader ends: spent when every document this node was behind on committed (or none
   * was), retried like a transient failure, with the same bounded backoff, when the leader reported documents it could
   * not commit.
   * <p>
   * A partial failure used to spend the request unless the seed was FORCED (issue #7752), on the reasoning that it is
   * the leader's report and retrying would submit the same documents again. But submitting them again is the point
   * whenever they did not commit, forced or not (issue #13447): the leader has just told this node that it is out of
   * step, nothing else asks again on a quiet cluster, and the usual cause clears by itself within seconds. During a
   * rolling restart the capability gate (issue #7511) refuses the group and API-token entries while the NEXT peer is
   * still booting and has not advertised its capabilities, and before this a node whose catch-up overlapped that window
   * kept its stale groups and tokens until an operator read the log. A retry costs one round trip: it carries this
   * node's fingerprints again, so the leader submits nothing once they match.
   * <p>
   * When the budget is spent the latch is released ({@link #run}), so the next leader this node observes is asked
   * again, and the leader keeps the seed owed meanwhile ({@code MembershipSecuritySeeder.rerunOwedSeedIfDue}).
   */
  static Outcome outcomeOfAnswer(final List<String> failedSeeds) {
    return failedSeeds.isEmpty() ? Outcome.ASKED : Outcome.TRANSIENT_FAILURE;
  }

  /**
   * Spends the forced seed an attempt took and got made: every document committed, so the marker goes too - unless an
   * install re-armed the flag meanwhile, which the shared lock makes visible here before the delete.
   */
  void forcedSeedMade(final boolean taken) {
    final Path marker = forcedSeedMarker;
    if (!taken || marker == null)
      return;
    synchronized (forceSeed) {
      if (forceSeed.get())
        return;
      try {
        Files.deleteIfExists(marker);
      } catch (final IOException e) {
        // A marker left behind costs one redundant seed after the next restart, which is the safe direction
        LogManager.instance().log(this, Level.FINE, "Could not remove '%s': %s", marker, e.getMessage());
      }
    }
  }

  /**
   * Makes a file's creation in {@code directory} durable, so a crash right after the install cannot lose the marker it
   * wrote. Best effort: not every platform can open a directory for {@code force}, and the in-memory flag still holds.
   */
  private static void syncDirectory(final Path directory) {
    if (directory == null)
      return;
    try (final FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
      FileUtils.force(channel, true);
    } catch (final IOException | RuntimeException e) {
      // Not supported here (Windows, some file systems): the marker is written, only its durability is weaker
    }
  }

  /** Whether a snapshot install left a forced seed to make. Package-private for tests. */
  boolean isForcedSeedPending() {
    return forceSeed.get();
  }

  private void submit(final long token, final ArcadeDBServer server, final RaftHAServer raft, final String reason,
      final boolean waitForCatchUp) {
    if (server == null || raft == null) {
      // Nothing to submit: both callers take the once-per-start latch before calling this (or unconditionally,
      // for afterSnapshotInstall), on the assumption that a task is about to run and eventually settle it. With
      // nothing to run behind it, releasing it here is what stops the latch from being taken for the life of
      // the node with no attempt ever having been made (issue #8087).
      rearm(token);
      return;
    }
    executor.execute(new Attempt(token, () -> run(token, server, raft, reason, waitForCatchUp)));
  }

  private void run(final long token, final ArcadeDBServer server, final RaftHAServer raft, final String reason,
      final boolean waitForCatchUp) {
    long backoffMs = TRANSIENT_BACKOFF_MS;
    for (int attempt = 1; ; attempt++) {
      if (settle(token, attemptOnce(server, raft, reason, waitForCatchUp && attempt == 1, attempt >= TRANSIENT_ATTEMPTS)))
        return;

      if (attempt >= TRANSIENT_ATTEMPTS) {
        // Out of attempts, and the node is still a follower holding documents nobody is going to send it. The
        // once-per-start latch is released so the next leader this node sees asks again, rather than the gap
        // lasting until a snapshot install, a replicated change, or an operator notices.
        rearm(token);
        LogManager.instance().log(this, Level.WARNING,
            "Gave up asking the leader to check this node's security documents after %s (%d attempts); the next "
                + "leader change will try again", reason, TRANSIENT_ATTEMPTS);
        return;
      }

      try {
        Thread.sleep(backoffMs);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        rearm(token);
        return;
      }
      backoffMs *= 2;
    }
  }

  /**
   * One attempt, classified for {@link #settle}: did it put the question to a peer, find nobody to put it to,
   * or fail for a reason a later attempt might not hit?
   *
   * @param lastAttempt whether {@link #run} retries no further after this one, which decides how loudly a seed the
   *                    leader could not commit is reported: a WARNING while this node is about to ask again, SEVERE
   *                    once it is not (issue #13447)
   */
  private Outcome attemptOnce(final ArcadeDBServer server, final RaftHAServer raft, final String reason,
      final boolean waitForCatchUp, final boolean lastAttempt) {
    try {
      if (waitForCatchUp) {
        // Before the catch-up wait, not after: the point is to spread the arrivals at the leader, and the wait
        // below ends when this node is caught up - which on a simultaneous restart is the same instant for all
        // of them.
        Thread.sleep(ThreadLocalRandom.current().nextLong(START_JITTER_MS));
        // The module's own notify-based wait rather than a poll loop of this class's invention
        // (code review on PR #7854): it is woken by notifyApplied on every path that advances the index,
        // including the snapshot install, and it already knows about the stale-snapshot floor of issue #6111.
        // Best-effort by contract, which is what this caller wants - a request made slightly early costs a
        // comparison against documents that were about to arrive.
        raft.waitForLocalApply();
      }

      final HAServerPlugin ha = server.getHA();
      if (!(ha instanceof final RaftHAPlugin plugin))
        // No Raft plugin to ask through, so nothing was asked. Both triggers are called from the Raft state
        // machine itself, so this is the plugin being torn down or swapped under a task already queued.
        return Outcome.NOBODY_TO_ASK;
      if (plugin.isLeader()) {
        // The leader IS the reference this request compares against, so there is nobody to ask - including in
        // the window this catches: a node that finished a snapshot install, or restarted, and then won the
        // election before this task ran.
        //
        // For as long as it leads, that is a residual risk rather than an oversight, and it is not closable
        // from here: asking a FOLLOWER would invert the trust model, and the documents this node holds are the
        // ones a Raft election guarantees nothing about, since they live outside the log and outside the
        // snapshot. What the design relies on is that its state came from the same replicated entries everyone
        // else applied - which holds unless it was restored out of band (a hand-edited or backup-restored
        // config directory).
        //
        // So it is said out loud rather than skipped silently (code review on PR #7854): an operator who DID
        // restore that directory by hand has one line in the log naming the node that was not checked.
        //
        // What is NOT accepted is the risk outliving the leadership (issue #8034), and the line used to say
        // the opposite - that these documents were "the cluster's reference from here", as though leading
        // published them. It does not: a cluster-wide seed of the three only ever runs because something asked
        // for one - MembershipSecuritySeeder on a configuration change that ADDS a peer, an admission route, or
        // another node's own catch-up request - and simply leading asks for none of them. The peers keep
        // theirs, which in the scenario this class exists for are the NEWER ones. So the outcome is
        // NOBODY_TO_ASK rather than ASKED: the request is kept, and made on the leader change that puts this
        // node back under somebody who can answer it.
        //
        // Those seeds are the way this node's copies WOULD reach the cluster while it leads, so they are held back
        // for as long as its documents are unconfirmed since a snapshot install (isUnconfirmedSinceInstall): every
        // seed is refused, every catch-up request is answered with a retryable 503, and the state
        // counts as a leader service gap, so leadership is handed to a peer that is not in it.
        LogManager.instance().log(this, Level.INFO,
            "This node leads the cluster by the time its security catch-up ran (after %s), so there was no peer "
                + "to validate its %s, %s and %s against and none was asked. Leading does not publish this "
                + "node's copies to the cluster, so the check is kept and made again the next time this node "
                + "observes a different leader. Re-issue the security changes if this node's config directory "
                + "was restored out of band", reason,
            "server-users.jsonl", "server-groups.json", "server-api-tokens.json");
        return Outcome.NOBODY_TO_ASK;
      }

      // Read BEFORE the fingerprints the request carries, so a match proves the documents are the cluster's as of
      // at least this position (issue #8346). See RuntimeJoinDetector.onSecurityDocumentsMatchedLeader.
      final long appliedBeforeRead = raft.getLastAppliedIndex();
      // Read before the fingerprints too: an install after this point replaces documents the answer did not cover
      final long generation = installGeneration();
      final boolean force = takeForcedSeed();
      final ClusterSecuritySeedQuery.SeedAnswer answer;
      try {
        answer = ClusterSecuritySeedQuery.seedForCatchUpAnswer(server, plugin, reason, force);
      } catch (final Exception e) {
        forcedSeedNotMade(force);
        throw e;
      }
      if (answer.failedSeeds().isEmpty()) {
        forcedSeedMade(force);
        // In step, or seeded with every document committed: this node's copies are the cluster's again
        confirmedSince(generation);
      } else
        forcedSeedNotMade(force);
      if (answer.upToDate())
        // The leader compared and submitted nothing. On a runtime joiner that caught up by snapshot install past its
        // seed, this is the only evidence of convergence it will ever get: no seed entry is applied here and no
        // later install is coming, so without it the readiness gate holds for its whole window (issue #8346).
        raft.onSecurityDocumentsMatchedLeader(appliedBeforeRead);
      final List<String> failed = answer.failedSeeds();
      if (failed.isEmpty())
        LogManager.instance().log(this, Level.FINE,
            "Cluster security documents are in step after %s", reason);
      else if (!lastAttempt)
        LogManager.instance().log(this, Level.WARNING,
            "After %s this node asked the leader to re-seed the cluster security documents and these did not "
                + "commit: %s. Until they do, this node serves requests against its own copy of them. It asks the "
                + "leader again shortly (issue #13447)", reason, String.join(", ", failed));
      else
        // "Any OTHER member": this node refuses to add itself (SelfJoinNotSupportedException), so the node that logs
        // this line is the one place the advice would not work (issue #13447).
        LogManager.instance().log(this, Level.SEVERE,
            "After %s this node tried %d times to have the leader re-seed the cluster security documents, and at the "
                + "last try these did not commit: %s. Until they do, this node serves requests against its own copy of them - which can "
                + "still hold a user dropped, a group narrowed or a token revoked while it was away. This node asks "
                + "again at the next leader change, and the leader runs the seed again, for as long as it leads, once "
                + "every peer advertises the security entry capabilities (issue #7511); its own log says which peer "
                + "has not. To retry by hand, re-POST this node to %s on any OTHER member: this node itself refuses "
                + "to add itself", reason, TRANSIENT_ATTEMPTS, String.join(", ", failed), "/api/v1/cluster/peer");
      return outcomeOfAnswer(failed);
    } catch (final InterruptedException e) {
      // Interrupted in the jitter or in the catch-up wait, so the dial never happened. Nothing is retried on a
      // thread that is being shut down, but the request must not be recorded as made either (issue #8034).
      Thread.currentThread().interrupt();
      return Outcome.NOBODY_TO_ASK;
    } catch (final Exception e) {
      // Transient by assumption - an unresolvable leader, a refused connection, a timeout - so the caller
      // retries. A leader that answered with documents it could not commit is retried too: see the return above.
      LogManager.instance().log(this, Level.FINE,
          "Could not ask the leader to bring this node's security documents back in step after %s: %s", reason,
          e.getMessage());
      return Outcome.TRANSIENT_FAILURE;
    }
  }

  /**
   * Stops the worker: drops the queued request and interrupts the running one, and does NOT wait for it - see
   * {@link #awaitTermination(long)}.
   */
  @Override
  public void close() {
    synchronized (unconfirmed) {
      closedForConfirmation = true;
    }
    executor.shutdownNow();
  }

  /**
   * Waits, until {@code deadlineNanos}, for the catch-up {@link #close()} interrupted (issue #8364). An attempt past its
   * last interruption point - the HTTP round trip to the leader - goes on applying the security documents it is
   * answered with, so without this wait it can still change this node's security state after the state machine that
   * owns it has returned from its own close.
   *
   * @return false if the caller was interrupted while waiting, for the caller to restore the flag
   */
  boolean awaitTermination(final long deadlineNanos) {
    return ExecutorTermination.await(this, executor, worker, THREAD_NAME, deadlineNanos,
        "apply security documents to this node");
  }
}
