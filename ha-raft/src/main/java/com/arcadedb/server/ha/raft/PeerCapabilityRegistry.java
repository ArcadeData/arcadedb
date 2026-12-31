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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * What the leader knows about each peer's decoding capabilities, and how long it is entitled to keep believing it
 * (issue #7219).
 * <p>
 * A pure cache: something else does the asking ({@link RaftHAServer#refreshPeerCapabilities} over
 * {@link PeerCapabilityQuery}), and this holds the answers with the timestamp at which each was observed. Keeping
 * the two apart is what lets every arm of the decision be pinned without a cluster - the arms that matter here
 * are the ones that are invisible when they misfire, exactly like {@code RaftReplicatedDatabase.baseIsUsable}.
 * <p>
 * It also owns what was last REPORTED about each peer, which is why {@link #record} and {@link #forget} answer a
 * boolean: the caller logs a transition, and the shadow that decides what counts as one has to be dropped by the
 * same call that drops the entry it shadows (issue #7301). {@link #suspend} is the one write that moves the
 * belief without settling the report, for a failure the same round may still recover from (issue #7331).
 *
 * <h2>Every unknown is a "no"</h2>
 *
 * {@link #peersMissing} treats these as identical, because the consequence of getting any of them wrong is the
 * same silent divergence:
 * <ul>
 *   <li>a peer never probed (just added to the configuration, or its address is ambiguous so
 *       {@link PeerDialAddress} refuses to dial it at all);</li>
 *   <li>a peer whose probe failed - unreachable, or running a build with no capability route, which answers a
 *       non-200 and is the discriminator this whole mechanism turns on;</li>
 *   <li>a peer whose last answer is older than {@link #ttlMs}.</li>
 * </ul>
 * <p>
 * One reader is exempt, and only for what a peer has already said: {@link #peersMissingFramedSection}, the gate of the
 * framed optional sections of {@code TX_ENTRY} (issue #12122). See there for why a peer that merely stopped answering
 * keeps, for those sections only, the capabilities of its last answer.
 *
 * <h2>Why the answer expires</h2>
 *
 * A capability is a property of the build a peer is CURRENTLY running, and that can go backwards: an operator
 * rolling back one pod puts an older build behind an id whose advertisement the leader already believes. The TTL
 * bounds how long that window lasts - the leader stops shipping deltas to it within {@link #ttlMs} of the last
 * successful probe - and it is why an advertisement is never cached indefinitely even though a peer's build
 * changes only on restart.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class PeerCapabilityRegistry {

  /** How often the leader re-asks every peer in its configuration. */
  static final long REFRESH_PERIOD_MS = 5_000L;

  /**
   * Per-peer probe timeout. Short on purpose: the fan-out is sequential on one scheduled thread, so the whole
   * round costs at most {@code peers x this}, and a peer that cannot answer in two seconds is reported unknown -
   * which only ever costs a whole-document schema entry.
   */
  static final long PROBE_TIMEOUT_MS = 2_000L;

  /**
   * How long an advertisement is believed. Four refresh periods, so a peer has to miss several rounds - a GC
   * pause, a brief network blip - before the leader gives up on it, while a genuine downgrade stops being
   * believed within twenty seconds.
   */
  static final long ADVERTISEMENT_TTL_MS = 4 * REFRESH_PERIOD_MS;

  /** One peer's last successful answer. */
  public record Advertisement(Set<String> capabilities, String version, long observedAtMs, boolean serviceGap,
      Set<String> quarantined, long appliedIndex, long applyBacklogBudget) {
    public Advertisement {
      if (quarantined == null)
        quarantined = Set.of();
    }

    public Advertisement(final Set<String> capabilities, final String version, final long observedAtMs,
        final boolean serviceGap, final Set<String> quarantined, final long appliedIndex) {
      this(capabilities, version, observedAtMs, serviceGap, quarantined, appliedIndex, -1L);
    }

    public Advertisement(final Set<String> capabilities, final String version, final long observedAtMs,
        final boolean serviceGap, final Set<String> quarantined) {
      this(capabilities, version, observedAtMs, serviceGap, quarantined, -1L);
    }

    public Advertisement(final Set<String> capabilities, final String version, final long observedAtMs) {
      this(capabilities, version, observedAtMs, false, Set.of());
    }

    public Advertisement(final Set<String> capabilities, final String version, final long observedAtMs,
        final boolean serviceGap) {
      this(capabilities, version, observedAtMs, serviceGap, Set.of());
    }
  }

  /**
   * What KIND of unknown a peer is, as a machine-readable companion to {@link #unknownReasonOf} (issue #8655).
   * <p>
   * {@link #peersMissing} still never reads it - every unknown is a "no" here whatever produced it. It exists for a
   * reader that is NOT the node deciding: a follower answering {@code GET /api/v1/cluster} reports what its own probe
   * saw, and whether that says anything about what the leader's probe will see depends on the kind. A peer that
   * answered 404 runs a build without the capability route, and that is a property of the peer, so every node's
   * probe gets the same answer. A peer this node could not reach may well be reachable from the leader.
   */
  public enum UnknownKind {
    /** The peer answered HTTP 404 on the capability route: its build predates it. True from every node. */
    ROUTE_MISSING,
    /**
     * This node got no usable answer: a transport failure, a timeout, an interrupted probe, a status other than 404,
     * or an answer that named another peer. Says nothing about what another node's probe gets.
     */
    UNREACHABLE,
    /** This node has no address it may dial for the peer, so it never asked. A property of this node's configuration. */
    ADDRESS_REFUSED,
    /** The last answer aged out with no failed probe behind it: this node stopped asking, the peer did not stop answering. */
    STALE
  }

  /**
   * Why one peer is unknown: the operator-facing sentence and its machine-readable kind, read together by
   * {@link #unknownOf} so a reader never pairs one probe's sentence with the next probe's kind.
   */
  public record Unknown(String reason, UnknownKind kind) {
  }

  /**
   * Sentinel stored in {@link #lastReported} for a peer whose last probe FAILED, so a repeated failure is not a
   * change and is not reported again. Never a real capability set: no advertisement can contain this token.
   */
  private static final Set<String> PROBE_FAILED = Set.of("<probe-failed>");

  private final ConcurrentHashMap<String, Advertisement> advertisements = new ConcurrentHashMap<>();

  /**
   * What was last REPORTED about each peer, so the caller logs a transition rather than a line per refresh round
   * for a state that has not moved. Deliberately owned here rather than by the caller: it shadows
   * {@link #advertisements} entry for entry, and when the caller held it separately nothing pruned it in
   * {@link #retainOnly} - so a peer that was removed and later re-added had its first advertisement suppressed as
   * "unchanged", which is the one advertisement an operator most wants to see (issue #7301).
   */
  private final ConcurrentHashMap<String, Set<String>>   lastReported   = new ConcurrentHashMap<>();

  /**
   * Why each currently-unknown peer is unknown, so the cluster-status endpoint can say it (issue #7256). Purely
   * operator-facing: {@link #peersMissing} never reads it, because every unknown is a "no" whatever produced it.
   */
  private final ConcurrentHashMap<String, Unknown>       unknownReasons = new ConcurrentHashMap<>();

  /**
   * The capabilities of each peer's last answer, kept through a probe that got NO answer (issue #12122): read by
   * {@link #peersMissingFramedSection} only. Replaced by the next answer, and dropped by the outcomes that say something
   * about the peer or about this node's right to ask it: a 404 on the capability route ({@link UnknownKind#ROUTE_MISSING}),
   * an address this node may not dial ({@link UnknownKind#ADDRESS_REFUSED}) unless the round still asks the peer at a shared
   * address, the peer leaving the configuration
   * ({@link #retainOnly}) and {@link #clear()}. An {@link UnknownKind#UNREACHABLE} probe and an answer that aged past the
   * TTL leave it in place.
   */
  private final ConcurrentHashMap<String, Set<String>>   lastAnswered   = new ConcurrentHashMap<>();
  private final long                                     ttlMs;

  /**
   * Which leadership term's answers this registry currently holds, bumped by {@link #clear()}.
   * <p>
   * {@code stopCapabilityMonitor} ends a refresh with {@code shutdownNow()} and does not wait for the round in
   * flight, so a probe that was already dialling when leadership was lost can come back AFTER the next term's
   * {@link #clear()} and record the previous term's answer over it - re-opening precisely the window the clear
   * exists to close. Every write is stamped with the generation its round started in and is dropped when that no
   * longer matches, which closes it without blocking a leadership transition on a network timeout. Read and
   * compared under {@link #writeLock}, so the check and the write cannot be separated by a clear.
   */
  private long generation;

  /** Serialises the generation check against the writes it guards; never held across anything that blocks. */
  private final Object writeLock = new Object();

  // Injectable clock for deterministic tests; defaults to the wall clock. Volatile because a test thread writes
  // it while the capability-refresh thread reads it (consistent with ClusterMonitor's clock).
  private volatile LongSupplier clock = System::currentTimeMillis;

  public PeerCapabilityRegistry() {
    this(ADVERTISEMENT_TTL_MS);
  }

  // @VisibleForTesting
  PeerCapabilityRegistry(final long ttlMs) {
    this.ttlMs = ttlMs;
  }

  // @VisibleForTesting
  void setClock(final LongSupplier clock) {
    this.clock = clock;
  }

  /**
   * Records what {@code peerId} just answered. The capability set is copied and frozen, so a caller reusing its
   * parsing buffer cannot mutate a recorded answer.
   *
   * @param generation the value {@link #generation()} gave when this round of probing started; an answer from an
   *                   ended leadership term is dropped rather than recorded.
   *
   * @return true when this answer differs from the last one reported for {@code peerId} - including the first
   * answer of all, and the first after a removal - so the caller can log a transition rather than a line every
   * refresh period for a state that has not moved. False also when the answer was dropped as out of term, which
   * is not a transition worth logging either.
   */
  public boolean record(final long generation, final String peerId, final Set<String> capabilities,
      final String version) {
    return record(generation, peerId, capabilities, version, false);
  }

  /**
   * As {@link #record(long, String, Set, String)}, also holding whether the peer reported a leader service gap
   * (issue #8665). A change of that flag alone is not a transition to report here: it moves with the peer's state and
   * is logged by the hand-off that reads it.
   */
  public boolean record(final long generation, final String peerId, final Set<String> capabilities,
      final String version, final boolean serviceGap) {
    return record(generation, peerId, capabilities, version, serviceGap, Set.of());
  }

  /**
   * As {@link #record(long, String, Set, String, boolean)}, also holding the databases the peer reported quarantined
   * (issue #9553). Like the service gap, a change of that set alone is not a transition to report here: it moves with
   * the peer's state, and the alert that reads it is what says so.
   */
  public boolean record(final long generation, final String peerId, final Set<String> capabilities,
      final String version, final boolean serviceGap, final Set<String> quarantined) {
    return record(generation, peerId, capabilities, version, serviceGap, quarantined, -1L);
  }

  /**
   * As {@link #record(long, String, Set, String, boolean, Set)}, also holding the Raft index the peer reports as applied
   * ({@code -1} when it does not say), which the leader reads to hold entries back from a follower with a large apply
   * backlog (issue #11458). Like the service gap, a change of it alone is not a transition to report.
   */
  public boolean record(final long generation, final String peerId, final Set<String> capabilities,
      final String version, final boolean serviceGap, final Set<String> quarantined, final long appliedIndex) {
    return record(generation, peerId, capabilities, version, serviceGap, quarantined, appliedIndex, -1L);
  }

  /**
   * As {@link #record(long, String, Set, String, boolean, Set, long)}, also holding the byte budget the peer advertises
   * for its own apply backlog ({@code -1} when it advertises none), which the leader reads to hold a follower to the
   * smaller of the two nodes' budgets (issue #11508). Not a transition to report either.
   */
  public boolean record(final long generation, final String peerId, final Set<String> capabilities,
      final String version, final boolean serviceGap, final Set<String> quarantined, final long appliedIndex,
      final long applyBacklogBudget) {
    final Set<String> frozen = Set.copyOf(capabilities);
    final Set<String> frozenQuarantined = quarantined == null || quarantined.isEmpty() ? Set.of() : Set.copyOf(quarantined);
    synchronized (writeLock) {
      if (generation != this.generation)
        return false;
      advertisements.put(peerId,
          new Advertisement(frozen, version, clock.getAsLong(), serviceGap, frozenQuarantined, appliedIndex, applyBacklogBudget));
      lastAnswered.put(peerId, frozen);
      unknownReasons.remove(peerId);
      return !frozen.equals(lastReported.put(peerId, frozen));
    }
  }

  /**
   * Drops what was known about {@code peerId}, so it counts as incapable from the next question on. Called when a
   * probe fails: a peer that stopped answering may have been replaced by an older build, and continuing to
   * believe its last answer until the TTL runs out would be believing it for the wrong reason.
   *
   * @param generation the value {@link #generation()} gave when this round of probing started; a failure from an
   *                   ended leadership term is dropped rather than recorded.
   *
   * @return true on the TRANSITION into the failed state, false while it persists or when the round is out of
   * term. Reported the first time as well as on a regression from a known-good answer, because "no peer ever
   * answered" and "a peer stopped answering" are both things an operator needs told.
   */
  public boolean forget(final long generation, final String peerId, final String reason) {
    return forget(generation, peerId, reason, UnknownKind.UNREACHABLE);
  }

  /**
   * As {@link #forget(long, String, String)}, recording what kind of failure {@code reason} describes (issue #8655).
   * The three-argument form records {@link UnknownKind#UNREACHABLE}: the kind that claims nothing about the peer
   * itself.
   */
  public boolean forget(final long generation, final String peerId, final String reason, final UnknownKind kind) {
    return forget(generation, peerId, reason, kind, holdsLastAnswer(kind));
  }

  /**
   * As {@link #forget(long, String, String, UnknownKind)}, with the caller deciding whether what the peer last answered stays held
   * for {@link #peersMissingFramedSection} (issue #12122). The capability round passes {@code true} for an
   * {@link UnknownKind#ADDRESS_REFUSED} peer it still asks at a shared address: the refusal is this node's configuration, and the
   * peer's next answer, or a 404 there, ends the hold as it does for any other peer.
   */
  public boolean forget(final long generation, final String peerId, final String reason, final UnknownKind kind,
      final boolean holdLastAnswer) {
    synchronized (writeLock) {
      if (generation != this.generation)
        return false;
      advertisements.remove(peerId);
      if (!holdLastAnswer)
        lastAnswered.remove(peerId);
      putUnknown(peerId, reason, kind);
      return lastReported.put(peerId, PROBE_FAILED) != PROBE_FAILED;
    }
  }

  /**
   * Drops what was known about {@code peerId} WITHOUT settling what was last reported about it, so the caller can
   * stop believing a failed probe at the moment it fails and still decide, later in the same round, whether the
   * failure is worth a log line (issue #7331).
   * <p>
   * The split exists because the two halves of {@link #forget} answer to different clocks. The advertisement has
   * to go the instant a probe fails - a peer that stopped answering may have been replaced by an older build, and
   * {@link #freshAdvertisementOf} is what decides whether a schema delta is written to it, so holding the previous
   * answer for the rest of the round is exactly the window this mechanism exists to close. The report shadow, on
   * the other hand, has to survive until the round has finished looking: a peer the second pass reaches at a
   * shared address answered after all, and settling the shadow on its behalf in pass 1 would make the round log a
   * "does not advertise" warning and a re-advertisement every five seconds, forever, on a cluster whose whole
   * configuration dials through one collapsed address.
   *
   * @param generation the value {@link #generation()} gave when this round of probing started; a failure from an
   *                   ended leadership term is dropped rather than recorded.
   */
  public void suspend(final long generation, final String peerId, final String reason) {
    suspend(generation, peerId, reason, UnknownKind.UNREACHABLE);
  }

  /** As {@link #suspend(long, String, String)}, recording what kind of failure {@code reason} describes (issue #8655). */
  public void suspend(final long generation, final String peerId, final String reason, final UnknownKind kind) {
    suspend(generation, peerId, reason, kind, holdsLastAnswer(kind));
  }

  /** As {@link #suspend(long, String, String, UnknownKind)}, with the hold decided as in {@link #forget(long, String, String, UnknownKind, boolean)}. */
  public void suspend(final long generation, final String peerId, final String reason, final UnknownKind kind,
      final boolean holdLastAnswer) {
    synchronized (writeLock) {
      if (generation != this.generation)
        return;
      advertisements.remove(peerId);
      if (!holdLastAnswer)
        lastAnswered.remove(peerId);
      putUnknown(peerId, reason, kind);
    }
  }

  // Caller holds writeLock. A null reason clears the entry, kind and all: a kind with nothing to explain it would be
  // a verdict an operator cannot read.
  private void putUnknown(final String peerId, final String reason, final UnknownKind kind) {
    if (reason == null)
      unknownReasons.remove(peerId);
    else
      unknownReasons.put(peerId, new Unknown(reason, kind != null ? kind : UnknownKind.UNREACHABLE));
  }

  /**
   * Whether a failure of {@code kind} keeps what the peer last answered held for the framed sections (issue #12122): only a probe
   * that got no answer, which says nothing about the build behind the peer id. Every other failed outcome drops it unless the
   * caller knows better (see {@link #forget(long, String, String, UnknownKind, boolean)}). A null kind is recorded as UNREACHABLE
   * by putUnknown, and is read the same way here.
   */
  static boolean holdsLastAnswer(final UnknownKind kind) {
    return kind == null || kind == UnknownKind.UNREACHABLE;
  }

  /**
   * Forgets everything, with nothing left to report as unchanged. Called when this node ACQUIRES leadership
   * (issue #7301): the advertisements in here were observed under a previous leadership term and their
   * timestamps are what the TTL is measured against, so a node that leads again would otherwise believe the
   * previous term's answers until its first refresh round completes - the one window in which an optional
   * wire-format section could be written to a peer whose capabilities have not been re-confirmed. A build does
   * not change because an election happened, so nothing here is lost that the first round does not restore; what
   * is dropped is the entitlement to act on it before that round has run.
   * <p>
   * What {@link #peersMissingFramedSection} holds goes too (issue #12122). Since issue #7549 the monitor runs in every role
   * and is started once, so on a running node a new leadership term does not reach this method and the held answers survive
   * it: an outage of the previous leader does not turn the framed sections off on the node that replaces it. What does reach
   * it is a node starting (or restarting) its monitor, and that node has observed nothing it could hold.
   */
  public void clear() {
    synchronized (writeLock) {
      generation++;
      advertisements.clear();
      unknownReasons.clear();
      lastReported.clear();
      lastAnswered.clear();
    }
  }

  /**
   * The generation a round of writes belongs to, read once when the round starts and handed back to every
   * {@link #record}, {@link #forget} and {@link #retainOnly} it makes. A round whose generation has moved on was
   * started by a leadership term that has ended, and its answers are not this term's to believe.
   */
  public long generation() {
    synchronized (writeLock) {
      return generation;
    }
  }

  /**
   * Why {@code peerId} counts as incapable, or {@code null} when it has a fresh answer or was never asked at all.
   * <p>
   * The one thing an operator can act on when a capability never arrives. A peer whose address is ambiguous is the
   * case this exists for: it fails the safe way and silently, so an absent {@code capabilities} field on
   * {@code GET /api/v1/cluster} reads identically to "this peer runs an older build", and the remedy for the two
   * is nothing alike (issue #7256).
   * <p>
   * Covers the THIRD unknown as well as the two {@link #forget} records. An answer that simply aged out with no
   * failed probe behind it means the leader stopped asking rather than the peer stopped answering - a node that
   * lost leadership and regained it has a window of exactly that shape, because {@code stopCapabilityMonitor}
   * ends the refresh while the advertisements it took stay in this map. Reporting nothing there would leave the
   * one arm of "every unknown is a no" that no reason describes.
   */
  public String unknownReasonOf(final String peerId) {
    final Unknown unknown = unknownOf(peerId);
    return unknown != null ? unknown.reason() : null;
  }

  /**
   * What kind of unknown {@code peerId} is, or {@code null} exactly when {@link #unknownReasonOf} is: it has a fresh
   * answer, or was never asked at all (issue #8655). The reason says it to an operator; this says it to a client that
   * has to decide on it without matching message text - Studio on a follower, telling a peer whose build predates the
   * capability route (which the leader's probe sees too) from one only this node cannot reach.
   */
  public UnknownKind unknownKindOf(final String peerId) {
    final Unknown unknown = unknownOf(peerId);
    return unknown != null ? unknown.kind() : null;
  }

  /**
   * {@link #unknownReasonOf} and {@link #unknownKindOf} as one read, or {@code null} when {@code peerId} has a fresh
   * answer or was never asked. What {@code GET /api/v1/cluster} reads, so the sentence and the kind it publishes for a
   * peer always come from the same probe.
   */
  public Unknown unknownOf(final String peerId) {
    if (freshAdvertisementOf(peerId) != null)
      return null;
    final Unknown unknown = unknownReasons.get(peerId);
    if (unknown != null)
      return unknown;
    return advertisements.containsKey(peerId)
        ? new Unknown("this peer's last advertisement is older than the " + ttlMs + "ms one is believed for, and no "
            + "probe has refreshed it since", UnknownKind.STALE)
        : null;
  }

  /**
   * Forgets every peer outside {@code peerIds}, so a cluster that has removed and re-added peers over a long
   * uptime does not accumulate their advertisements for the life of the leader.
   */
  public void retainOnly(final long generation, final Collection<String> peerIds) {
    final Set<String> retained = new LinkedHashSet<>(peerIds);
    synchronized (writeLock) {
      if (generation != this.generation)
        // A previous term's configuration is not this term's, and pruning by it could drop a peer this term has
        // already asked about.
        return;
      advertisements.keySet().retainAll(retained);
      unknownReasons.keySet().retainAll(retained);
      // The report shadow goes with them, or a re-added peer's first advertisement is suppressed as "unchanged"
      // against what it said before it left (issue #7301).
      lastReported.keySet().retainAll(retained);
      // A peer that left the configuration and comes back is a new peer as far as its build goes: it answers again first
      lastAnswered.keySet().retainAll(retained);
    }
  }

  /** {@code peerId}'s last answer if it is still within the TTL, {@code null} when unknown or expired. */
  public Advertisement freshAdvertisementOf(final String peerId) {
    final Advertisement advertisement = advertisements.get(peerId);
    if (advertisement == null)
      return null;
    return clock.getAsLong() - advertisement.observedAtMs() <= ttlMs ? advertisement : null;
  }

  /**
   * The Raft index {@code peerId} reported as applied in its last fresh answer, or {@code -1} when it is unknown,
   * expired or never said (a build that predates the field). Unknown must read as "no limit": a stale report must never
   * hold a follower back (issue #11458).
   */
  public long freshAppliedIndexOf(final String peerId) {
    final Advertisement advertisement = freshAdvertisementOf(peerId);
    return advertisement == null ? -1L : advertisement.appliedIndex();
  }

  /**
   * The byte budget {@code peerId} advertised for its own apply backlog in its last fresh answer, or {@code -1} when it
   * is unknown, expired or never said (a build that predates the field, or a node with the budget set to 0). Unknown
   * reads as "the leader's budget alone", which is what bound every follower before the field (issue #11508).
   */
  public long freshApplyBacklogBudgetOf(final String peerId) {
    final Advertisement advertisement = freshAdvertisementOf(peerId);
    return advertisement == null ? -1L : advertisement.applyBacklogBudget();
  }

  /**
   * The peers whose last fresh answer says they hold a database they cannot serve (issue #8665). A peer with no fresh
   * answer is NOT in it: unknown is treated as "no gap known", which is what a leader believed of every peer before
   * the flag existed, and a peer that is down is screened by reachability, not by this.
   */
  public Set<String> peersWithServiceGap() {
    Set<String> gapped = null;
    for (final String peerId : advertisements.keySet()) {
      final Advertisement advertisement = freshAdvertisementOf(peerId);
      if (advertisement != null && advertisement.serviceGap()) {
        if (gapped == null)
          gapped = new LinkedHashSet<>();
        gapped.add(peerId);
      }
    }
    return gapped == null ? Collections.emptySet() : gapped;
  }

  /**
   * Whether {@code peerId}'s last fresh answer says it holds {@code databaseName} quarantined (issue #9553). A peer with
   * no fresh answer, or one on a build that predates the field, is NOT counted: "unknown" must never read as "this peer
   * has no usable copy either", because the alert built on it tells the operator to force-accept a copy.
   */
  public boolean reportsQuarantined(final String peerId, final String databaseName) {
    final Advertisement advertisement = freshAdvertisementOf(peerId);
    return advertisement != null && advertisement.quarantined().contains(databaseName);
  }

  /**
   * The peers of {@code peerIds} that have NOT proved they support {@code capability}, in the order given, so the
   * caller can both decide and say which peer decided it. Empty means every peer is covered - including the
   * vacuous case of a cluster with no other peer, where there is nobody left who could fail to understand the
   * bytes.
   */
  public List<String> peersMissing(final Collection<String> peerIds, final String capability) {
    final List<String> missing = new ArrayList<>();
    for (final String peerId : peerIds) {
      final Advertisement advertisement = freshAdvertisementOf(peerId);
      if (advertisement == null || !advertisement.capabilities().contains(capability))
        missing.add(peerId);
    }
    return missing.isEmpty() ? Collections.emptyList() : missing;
  }

  /**
   * {@link #peersMissing} for an optional FRAMED section of {@code TX_ENTRY} ({@code tx-prepared-at-index},
   * {@code tx-fulltext-corpus-deltas}): the peers of {@code peerIds} whose last answer did not list {@code capability},
   * or that have no answer this node may still go by (issue #12122). Unlike {@link #peersMissing}, a peer that answered
   * with it and has since stopped answering is NOT missing, for as long as it gives no other answer.
   * <p>
   * Why only these sections. The strict read made one node's outage, the failure a Raft cluster exists to absorb, switch
   * the sections off for every commit of every other node: the {@code #8686} refusal stopped, so a follower transaction
   * racing {@code CREATE INDEX} was accepted and its record never entered the index on any node, and the BM25 corpus
   * counters drifted (issue #12119). What the strict read protects against is a peer replaced by an older build behind
   * the same id. For these two sections, holding the last answer through an outage does not put that peer at risk:
   * <ul>
   *   <li>both sections are framed, and every build that ever advertised either token reads the {@code #7138} extension
   *       framing (it shipped in the same release as {@code tx-prepared-at-index}), so a downgrade to a build that does not
   *       know the section skips it, and only a downgrade below the framing does not: that build halts on the trailing bytes,
   *       a loud, local failure, instead of misreading them;</li>
   *   <li>the strict read never closed that window either: a peer restarted on another build between two probes, well
   *       inside {@link #ttlMs}, is believed by it just the same, and receives the sections just the same;</li>
   *   <li>the hold ends with the peer's first answer, one refresh period after it is back, and a downgraded build either
   *       answers without the token or answers 404, both of which end it.</li>
   * </ul>
   * Not for anything else: the record-level fixed-width float form (an older build cannot read the RECORD, framed or not),
   * the schema deltas, the security and configuration entry types and the file renames all keep {@link #peersMissing}.
   */
  public List<String> peersMissingFramedSection(final Collection<String> peerIds, final String capability) {
    final List<String> missing = new ArrayList<>();
    for (final String peerId : peerIds) {
      final Set<String> held = lastAnswered.get(peerId);
      if (held == null || !held.contains(capability))
        missing.add(peerId);
    }
    return missing.isEmpty() ? Collections.emptyList() : missing;
  }

  /**
   * Whether a peer of {@code peerIds} is KNOWN not to support {@code capability}: its last answer did not list it, or it
   * answered that it has no capability route at all. A peer that could not be asked is not counted, it proves nothing
   * either way.
   */
  public boolean anyPeerKnownWithout(final Collection<String> peerIds, final String capability) {
    for (final String peerId : peerIds) {
      final Set<String> held = lastAnswered.get(peerId);
      if (held != null ? !held.contains(capability) : unknownKindOf(peerId) == UnknownKind.ROUTE_MISSING)
        return true;
    }
    return false;
  }

  /**
   * Whether nothing at all is recorded about {@code peerId}: no answer and no failed probe or refusal to dial (both are recorded in {@code unknownReasons} by the round), i.e. no round has
   * completed for it yet (issue #11196). Not the same as unknown: a peer that was asked and could not be reached is unknown and has
   * a reason, and asking it again on every call would only repeat a failure. Only this state is a cold registry.
   */
  // The two reads are not one atomic step; a write between them can only cost one extra round, never a wrong verdict.
  public boolean neverAsked(final String peerId) {
    return !advertisements.containsKey(peerId) && !unknownReasons.containsKey(peerId);
  }

  /** Whether every peer of {@code peerIds} has proved it supports {@code capability}. */
  public boolean allPeersSupport(final Collection<String> peerIds, final String capability) {
    return peersMissing(peerIds, capability).isEmpty();
  }
}
