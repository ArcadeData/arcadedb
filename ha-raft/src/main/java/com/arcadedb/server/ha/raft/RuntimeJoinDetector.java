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
import com.arcadedb.utility.FileUtils;
import org.apache.ratis.protocol.RaftPeerId;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.logging.Level;

/**
 * Records whether THIS node was added to the Raft configuration by a configuration change it applied, as opposed
 * to having been a member from the first configuration it observed (issue #7819).
 * <p>
 * That is the event the security-convergence readiness gate of issue #7532 needs to tell apart two nodes that
 * look identical from their security documents alone: a peer admitted at runtime whose admission seed has not
 * landed, and a member of a cluster that has simply never replicated a security document. Both hold no
 * replicated fingerprint. Only the first one joined a configuration that did not contain it.
 * <p>
 * <b>Why it does not read the configuration the node was created with.</b> A peer about to be added is started
 * with the group its own {@code arcadedb.ha.serverList} declares, and on a StatefulSet scale-up or a
 * {@code connect cluster} target that list usually names the node itself - so "was I in my starting group" says
 * yes for the joiner and for a static member alike, and a gate armed on it would never fire. What does differ is
 * the configuration LOG: the cluster a peer joins already has configuration entries without it, and the entry that
 * adds it is a Ratis joint-consensus entry whose {@code oldPeers} is the membership before the change. Ratis
 * routes every {@code setConfiguration} - {@code addPeer}, {@code connect cluster}, the {@code Mode.ADD} of
 * {@code KubernetesAutoJoin} - through {@code LeaderStateImpl.applyOldNewConf}, so that entry always exists and
 * every member, the joiner included, applies it. So a node arms on either of two observations, both of which are
 * read from applied configurations and neither from the starting group:
 * <ul>
 *   <li>a joint entry that lists this node in its new peers and not in its non-empty old peers - the change that
 *       added it, self-describing, which needs no baseline at all; or</li>
 *   <li>a configuration that contains this node, following one observed earlier in this process that did not -
 *       the fallback for a joiner that fell behind and caught up by a snapshot install carrying the final
 *       configuration rather than the joint entry.</li>
 * </ul>
 * The first configuration a node observes never arms it through the second rule, so a member of a freshly formed
 * cluster - whose first observed configuration is the leader's startup entry and names it - stays unarmed, as does
 * a statically configured node that restarts: every configuration it replays names it.
 * <p>
 * <b>Replay on restart is inert, not suppressed.</b> A node that was added at runtime and later restarts replays
 * the joint entry that added it, for as long as that entry has not been compacted into a snapshot, and arms again.
 * The gate that reads this waits for security documents installed by entries after that joint entry, and a log
 * that still holds the joint entry also holds every entry after it - the seed that converged the node the first
 * time included - so the replay converges it again by the time it has caught up. One that never converged is held
 * again, which is the honest answer for it: it is still enforcing its own copy.
 * Suppressing the replay instead would need the log index this process started from, which Ratis does not hand
 * the state machine before it starts applying.
 * <p>
 * <b>Persisted, because the replay does not always happen (issue #8329).</b> A joiner that restarts AFTER the entry
 * that added it was compacted into a snapshot observes only configurations containing itself, so neither rule can
 * fire again. When constructed with a marker file, the detector writes it the moment it arms and a later process
 * reading it back starts armed. The marker also carries the join index and each document's install index (see
 * below), rewritten on every change of either, because a restart after compaction replays neither the join nor the
 * installs that converged it: without them, a converged joiner would be held for the whole readiness window on every
 * restart. {@link RaftHAServer} places the marker NEXT TO the Raft storage directory rather
 * than inside it, so the divergence reformat of {@code RaftHAServer.restartRatis(true)} - which deletes that
 * directory - does not take the marker with it. A marker that outlives convergence is inert, because the install
 * indexes it carries follow its join index. A marker that could not be
 * written is logged and leaves the in-memory arm in place; a restart after compaction then comes back unarmed,
 * which is the behaviour before issue #8329, not a new failure.
 * <p>
 * <b>Ordering between the two callers.</b> The monitor makes each observation atomic, not the two Ratis call
 * sites ordered with respect to each other, so the snapshot-install callback can land a configuration older than
 * one the apply loop has already delivered. That cannot produce a false arm on a static member, because no
 * configuration it has ever been part of lacks it; and it cannot undo an arm, because arming latches. The worst
 * it can do is let the second rule see "without me" last and arm on the next configuration that names this node -
 * which is only ever true of a node that really was outside the configuration, i.e. a joiner.
 * <p>
 * Never cleared. Once a node has joined at runtime the gate is armed for the rest of the process - and, with a
 * marker, for the life of that marker - and what releases it is convergence (or the gate's own bounded window),
 * not a later configuration.
 * <p>
 * <b>Convergence is measured from the join, not from the fingerprints (issue #8317).</b> A recorded replicated
 * fingerprint only says that the cluster installed a document here at some point. A node removed from the cluster
 * and re-added with its config volume retained holds one for every document, from its PREVIOUS membership, and
 * would pass a gate that asked nothing else while enforcing a user dropped, a group narrowed or a token revoked
 * while it was out. So each arming also records the log index of the configuration that added this node, the
 * state machine reports the index of every security document it installs from the log, and a document counts as
 * converged only when it was installed by an entry AFTER that join index - which, since the leader seeds a peer
 * only once the configuration adding it has committed (issue #7531), is exactly the seed or a later change. A
 * re-add moves the join index forward even though the node is already armed, so installs from the previous
 * membership stop counting at that point. The index only moves forward: a snapshot-install callback delivering
 * an older configuration cannot pull it back.
 * <p>
 * <b>A leader-driven snapshot install is a join boundary of its own (issue #8353).</b> Both rules above read the
 * configuration log, and a node removed from the cluster WHILE IT WAS DOWN, then re-added with its config volume
 * retained, can reach the leader again without observing either: it never received the removal entry, so every
 * configuration it replays after its restart names it, and the joint entry that re-added it lies below the leader's
 * compaction point, so it is never applied - the snapshot install delivers only the final configuration, which names
 * it too. The join index then stays at its FIRST join and the previous membership's installs keep counting. A node
 * cannot tell that case apart from a member that merely lagged past the compaction point, so every leader-driven
 * install on an armed node is treated as one: {@link #onSnapshotInstalledFromLeader(long)} moves the join index to
 * just below the installed snapshot index and forgets every install recorded before it. That is sound for both: no
 * security document travels in a snapshot, so a lagging member that skipped the entries really may be enforcing a
 * stale copy too. What releases it is the same evidence as a seeded joiner: a seed or later change applied from the
 * log, or the leader-confirmed match {@code SecurityCatchUp} asks for right after every install, read at an applied
 * index at or past the snapshot.
 * <p>
 * <b>An unarmed node gets a hold of its own instead (issue #8432).</b> A STATICALLY configured member removed while
 * down, re-added and caught up the same way is never armed at all - every configuration it ever observes names it -
 * so the boundary above does nothing for it. Arming it would change the contract above for every lagging static
 * member and write the runtime-join marker for each, so an install on an unarmed node only opens a hold: the
 * documents must be confirmed after the install, by the same evidence, before
 * {@link #securityDocumentsNotConfirmedSinceSnapshotInstall()} reports them converged. It reads only the installs,
 * never the replicated fingerprints, so a cluster that has never replicated a security document is released by the
 * leader-confirmed match like any other.
 * <p>
 * <b>The hold survives a restart in a marker of its own (issue #8465).</b> A static member that restarts between the
 * install and the confirmation would otherwise come back unheld: its log starts at the registered snapshot marker,
 * every configuration it replays names it, and nothing else records that its documents were never confirmed after
 * the install. So, when constructed with a hold marker, the detector writes the install index and each document's
 * confirmation index there while the hold is open, and deletes the file the moment the hold is released. It is NOT
 * the runtime-join marker: a static member is still never armed (issue #7819), and a restart that reads the hold
 * marker back restores the hold only. The once-per-start catch-up then releases it the same way the post-install one
 * would have, since the applied index it reads is at least the registered snapshot index.
 * <p>
 * Owned by {@link RaftHAServer} rather than by a state machine, so the answer survives the in-place Ratis restart
 * of {@code RaftHAServer.restartRatis}, which builds a new {@link ArcadeStateMachine}.
 *
 * @author Roberto Franchini (r.franchini@arcadedata.com)
 */
public final class RuntimeJoinDetector {

  /** The security documents whose installs are tracked, as {@link #onSecurityDocumentInstalled} takes them. */
  public static final int USERS      = 0;
  public static final int GROUPS     = 1;
  public static final int API_TOKENS = 2;

  /**
   * The names the readiness gate reports, in the order {@code ServerSecurity.unconvergedClusterSecurityDocuments()}
   * reports its own, indexed by the constants above.
   */
  private static final String[] DOCUMENT_NAMES = { "users", "groups", "API tokens" };

  /** Stands for "no index known": no join recorded, or no install of that document observed. */
  private static final long NO_INDEX = -1L;

  /** The marker keys of the join index and of each document's install index, in {@link #DOCUMENT_NAMES} order. */
  private static final String   JOIN_INDEX_KEY     = "joinIndex";
  private static final String[] INSTALLED_KEYS     = { "installed.users", "installed.groups", "installed.apiTokens" };

  /** Where the armed state is persisted; {@code null} keeps it in memory only. */
  private final    File    marker;
  /** Serializes marker writes, which run outside this instance's monitor. */
  private final    Object  persistLock        = new Object();
  /** Bumped under the monitor on every change the marker records; the writer skips a snapshot older than it wrote. */
  private          long    stateVersion;
  /** The {@link #stateVersion} of the last marker written; guarded by {@link #persistLock}. */
  private          long    persistedVersion   = -1L;
  /**
   * The peer id the marker names, set when this detector arms. Written under this instance's monitor together with
   * the {@link #stateVersion} bump it belongs to, and read there by {@link #persist()} (issue #8390); volatile for
   * the log lines that read it without the monitor.
   */
  private volatile String  armedPeer;
  /** Whether the last configuration observed contained this node; {@code null} before the first one. */
  private          Boolean lastObservedMembership;
  private volatile boolean joinedAtRuntime;
  /** The log index of the latest configuration that added this node; written under this instance's monitor. */
  private volatile long    joinIndex          = NO_INDEX;
  /** The log index of the latest applied configuration without this node; written under this instance's monitor. */
  private volatile long    leaveIndex         = NO_INDEX;
  /** Per document, the highest log index it was installed at; guarded by this instance's monitor. */
  private final    long[]  lastInstalledIndex = { NO_INDEX, NO_INDEX, NO_INDEX };
  /**
   * The index of the latest leader-driven snapshot install on an UNARMED node in this process, {@link #NO_INDEX}
   * before one (issue #8432). Persisted in {@link #holdMarker} while the hold is open (issue #8465); written under this
   * instance's monitor.
   */
  private volatile long    snapshotInstallIndex = NO_INDEX;
  /**
   * Per document, the highest index it was installed or confirmed at SINCE {@link #snapshotInstallIndex}, recorded
   * separately from {@link #lastInstalledIndex} so the unarmed hold leaves what the armed gate reads untouched;
   * guarded by this instance's monitor.
   */
  private final    long[]  installedSinceSnapshot = { NO_INDEX, NO_INDEX, NO_INDEX };

  /** The marker keys of the unarmed hold (issue #8465): the install index and each document's confirmation index. */
  private static final String   HOLD_INSTALL_INDEX_KEY = "snapshotInstallIndex";
  private static final String[] CONFIRMED_KEYS         = { "confirmed.users", "confirmed.groups", "confirmed.apiTokens" };

  /** Where the unarmed hold is persisted while it is open (issue #8465); {@code null} keeps it in memory only. */
  private final File holdMarker;
  /** Bumped under the monitor on every change of the unarmed hold; guarded by this instance's monitor. */
  private       long holdStateVersion;
  /** The {@link #holdStateVersion} last written or deleted; guarded by {@link #persistLock}. */
  private       long holdPersistedVersion = 0L;

  /**
   * {@link #onConfiguration(RaftPeerId, Collection, Collection, long)} for a configuration whose log index is not
   * known. The join it records has no position, so every install this detector records counts as following it.
   */
  public boolean onConfiguration(final RaftPeerId self, final Collection<RaftPeerId> peers,
      final Collection<RaftPeerId> oldPeers) {
    return onConfiguration(self, peers, oldPeers, NO_INDEX);
  }

  /** A detector whose armed state lives only as long as this instance. */
  public RuntimeJoinDetector() {
    this(null, null, false);
  }

  /** A detector that persists its armed state in {@code marker} and keeps the unarmed hold in memory only. */
  public RuntimeJoinDetector(final File marker, final boolean restore) {
    this(marker, null, restore);
  }

  /**
   * A detector that persists its armed state in {@code marker} (issue #8329).
   *
   * @param marker     the file written when this detector arms; {@code null} keeps the state in memory only
   * @param holdMarker the file the unarmed snapshot-install hold is kept in while it is open (issue #8465);
   *                   {@code null} keeps it in memory only
   * @param restore    {@code true} to start armed when {@code marker} already exists - the process restart of a node
   *                   that joined at runtime - and held when {@code holdMarker} does. {@code false} discards both
   *                   instead: the owner is starting from Raft state it does not keep across restarts, so nothing
   *                   it recorded about a previous membership still describes this node
   */
  public RuntimeJoinDetector(final File marker, final File holdMarker, final boolean restore) {
    this.marker = marker;
    this.holdMarker = holdMarker;
    if (marker != null && marker.exists()) {
      if (restore) {
        joinedAtRuntime = true;
        restoreIndexes(marker);
        LogManager.instance().log(this, Level.INFO,
            "This peer joined the Raft configuration at runtime in an earlier run (%s): readiness waits for the "
                + "cluster security documents to reach it (arcadedb.ha.securityConvergenceReadinessTimeout)",
            marker.getAbsolutePath());
      } else if (!marker.delete())
        LogManager.instance().log(this, Level.WARNING, "Could not delete the stale runtime-join marker %s",
            marker.getAbsolutePath());
    }

    if (holdMarker == null || !holdMarker.exists())
      return;
    // Restored only on a node that is not armed. An armed node is read by the armed gate, and a hold marker beside its
    // join marker is what a crash between arming and deleting the hold marker leaves behind (issue #8465): nothing
    // would delete it later, so it is dropped here.
    if (restore && !joinedAtRuntime)
      restoreHold(holdMarker);
    else if (!holdMarker.delete())
      LogManager.instance().log(this, Level.WARNING, "Could not delete the stale snapshot-install hold marker %s",
          holdMarker.getAbsolutePath());
  }

  /**
   * Called for every configuration this node applies. Never throws and never blocks beyond this instance's own
   * monitor: it runs on a Ratis callback thread, and the two Ratis call sites (the apply loop and a
   * leader-initiated snapshot install) can arrive concurrently.
   *
   * @param self     this node's peer id; nothing is recorded when it is {@code null} (a state machine that has
   *                 not been initialized by Ratis yet cannot say which of the peers is itself)
   * @param peers    the peers of the applied configuration
   * @param oldPeers the old peers of a joint-consensus configuration, empty for a final one
   * @param index    the log index of the configuration, which becomes the join index when it added this node
   *
   * @return {@code true} when THIS call armed the detector, or re-armed it on a later join (a re-add)
   */
  public boolean onConfiguration(final RaftPeerId self, final Collection<RaftPeerId> peers,
      final Collection<RaftPeerId> oldPeers, final long index) {
    if (self == null)
      return false;

    final boolean member = peers.contains(self);
    final boolean addedByThisEntry = member && !oldPeers.isEmpty() && !oldPeers.contains(self);

    final boolean armedNow;
    final boolean rearmedNow;
    synchronized (this) {
      final boolean addedSinceLastObservation = member && Boolean.FALSE.equals(lastObservedMembership);
      lastObservedMembership = member;
      if (!member && index > leaveIndex)
        leaveIndex = index;
      final boolean added = addedByThisEntry || addedSinceLastObservation;
      armedNow = added && !joinedAtRuntime;
      // A re-add of a node that is already armed: the installs it holds from before this index belong to its
      // previous membership (issue #8317). Only ever forward, so an older configuration cannot undo it.
      rearmedNow = added && joinedAtRuntime && index > joinIndex;
      if (armedNow) {
        joinedAtRuntime = true;
        joinIndex = index;
      } else if (rearmedNow)
        joinIndex = index;
      if (armedNow || rearmedNow) {
        // Published with the version it belongs to (issue #8390): a concurrent persist() that reads this version
        // must also read the peer, since the arming thread's own persist() then finds the version written and skips.
        armedPeer = self.toString();
        stateVersion++;
      }
    }

    if (armedNow)
      LogManager.instance().log(this, Level.INFO,
          "Peer %s was added to the Raft configuration while running: readiness waits for the cluster security "
              + "documents to reach it (arcadedb.ha.securityConvergenceReadinessTimeout)", self);
    else if (rearmedNow)
      LogManager.instance().log(this, Level.INFO,
          "Peer %s was added to the Raft configuration again at index %d: the security documents it installed "
              + "before no longer count, and readiness waits for the cluster's current ones to reach it "
              + "(arcadedb.ha.securityConvergenceReadinessTimeout)", self, index);
    if (armedNow || rearmedNow) {
      // Outside the monitor: the readiness probe reads it, and must not wait on a SYNC write.
      // Also deletes the hold marker, once the armed state it hands over to is on disk (issue #8465).
      persist();
    }
    return armedNow || rearmedNow;
  }

  /**
   * Records that the state machine installed {@code document} from the replicated log entry at {@code index}.
   * Called on the apply thread for every install, armed or not, so a join observed later still judges it by its
   * index. Cheap and non-blocking beyond this instance's monitor, except on a node that joined at runtime and has a
   * marker: there the new index is persisted, so a restart after the entry is compacted still knows the document
   * converged. Security documents change rarely, so that write is not on any hot path.
   *
   * @param document one of {@link #USERS}, {@link #GROUPS}, {@link #API_TOKENS}
   */
  public void onSecurityDocumentInstalled(final int document, final long index) {
    final boolean changed;
    boolean holdChanged = false;
    synchronized (this) {
      if (index > installedSinceSnapshot[document]) {
        installedSinceSnapshot[document] = index;
        holdChanged = bumpHoldIfOpen();
      }
      changed = index > lastInstalledIndex[document];
      if (changed) {
        lastInstalledIndex[document] = index;
        if (joinedAtRuntime)
          stateVersion++;
      }
    }
    if (changed && joinedAtRuntime)
      persist();
    if (holdChanged)
      persistHold();
  }

  /**
   * Records that the leader compared this node's security documents, read at applied index {@code appliedIndex},
   * against its own live ones and found all three equal (issue #8346). Recorded as an install of every document at
   * that index, so it counts toward convergence exactly when an install there would: only when it follows the join.
   * <p>
   * This is what releases a re-added node that caught up by snapshot install PAST its re-admission seed while holding
   * documents that already equal the cluster's. The seed entries are never applied on it, no snapshot carries the
   * security documents, and the leader - finding nothing to change - writes nothing, so no install after the join
   * would ever be observed and the gate would hold the node for its whole window before reporting documents that
   * "never reached" a node that had them all along.
   * <p>
   * Why the applied index and not the join index or "now": the caller reads the index BEFORE reading the fingerprints
   * it sends, and the apply loop installs a document before it advances the applied index, so the documents compared
   * include every entry up to that index. Equal to the leader's live documents, they are the cluster's as of at least
   * that position - the same claim an install at that index makes. A match read at or before the join therefore does
   * not count (it may be the previous membership's copy, compared before the change the join started), and a later
   * re-add discards it like any other install. Recording it against a position also keeps it correct when the
   * snapshot-install callback delivers the configuration that re-added this node only after the match was recorded.
   *
   * @param appliedIndex the applied index read before the compared fingerprints were; negative (unknown) records
   *                     nothing
   */
  public void onSecurityDocumentsMatchedLeader(final long appliedIndex) {
    if (appliedIndex < 0)
      return;
    final boolean changed;
    boolean holdChanged = false;
    synchronized (this) {
      boolean any = false;
      for (int i = 0; i < lastInstalledIndex.length; i++) {
        if (appliedIndex > installedSinceSnapshot[i]) {
          installedSinceSnapshot[i] = appliedIndex;
          holdChanged = true;
        }
        if (appliedIndex > lastInstalledIndex[i]) {
          lastInstalledIndex[i] = appliedIndex;
          any = true;
        }
      }
      changed = any;
      if (changed && joinedAtRuntime)
        stateVersion++;
      if (holdChanged)
        holdChanged = bumpHoldIfOpen();
    }
    if (changed && joinedAtRuntime)
      persist();
    if (holdChanged)
      persistHold();
  }

  /**
   * Records that a leader-driven snapshot install brought this node to {@code snapshotIndex} without applying the
   * log entries up to it (issue #8353). On a node that joined at runtime, every install recorded so far is
   * forgotten and the join index moves forward to {@code snapshotIndex - 1}, so only a seed or later change applied
   * from the log after the snapshot, or a leader-confirmed match read at the snapshot index or later, counts toward
   * convergence from here.
   * <p>
   * Why a boundary at all: the skipped range may hold the entry that removed this node and the joint entry that
   * re-added it, neither of which it will ever apply, so neither rule of {@link #onConfiguration} can see the re-add.
   * The installs are forgotten rather than only judged by index because they were all recorded BEFORE the install,
   * from the log this node had, which is precisely what the skipped range may have invalidated; judging by index
   * alone would keep one whose index happens to lie past the boundary - an entry of a log the divergence reformat of
   * {@code RaftHAServer.restartRatis(true)} since threw away, for one.
   * <p>
   * Why {@code snapshotIndex - 1} and not the snapshot index: the boundary must still let through the match
   * {@code SecurityCatchUp.afterSnapshotInstall} asks for right after the install, which is read at an applied index
   * of at least {@code snapshotIndex}. The documents compared there are this node's after the install, set against
   * the leader's live ones, so the match describes the current membership whatever index the re-add was at. A
   * boundary AT the snapshot index would refuse it and hold a node whose documents already equal the cluster's for
   * the whole readiness window - the case issue #8346 fixed. A match read concurrently at an applied index below the
   * snapshot, by the once-per-start catch-up, is at or below the boundary and does not count: the caller moves the
   * boundary before it advances the applied index.
   * <p>
   * Only forward, like every other move of the join index. A node that did not join at runtime is not armed by it -
   * a snapshot install is no evidence of a runtime join (issue #7819) - and writes no marker: it only opens the
   * hold {@link #securityDocumentsNotConfirmedSinceSnapshotInstall()} reports (issue #8432), which the same match or a
   * later seed releases. That hold is kept in the hold marker until it is released (issue #8465), and the boundary of
   * an armed node in the runtime-join marker, so a restart right after the install stays held either way until the
   * documents are confirmed.
   *
   * @param snapshotIndex the log index the install brought this node to; not positive records nothing
   *
   * @return {@code true} when this changed what counts as converged on an ARMED node; the unarmed hold of an
   * unarmed one is not reported here
   */
  public boolean onSnapshotInstalledFromLeader(final long snapshotIndex) {
    if (snapshotIndex <= 0)
      return false;
    final long boundary = snapshotIndex - 1;
    boolean changed = false;
    boolean heldUnarmed = false;
    synchronized (this) {
      if (joinedAtRuntime) {
        if (boundary > joinIndex) {
          joinIndex = boundary;
          changed = true;
        }
        for (int i = 0; i < lastInstalledIndex.length; i++)
          if (lastInstalledIndex[i] != NO_INDEX) {
            lastInstalledIndex[i] = NO_INDEX;
            changed = true;
          }
        if (changed)
          stateVersion++;
      } else if (snapshotIndex > snapshotInstallIndex) {
        // Issue #8432: the same skipped range, on a node the configuration log never armed. Held without arming it,
        // judged by installs recorded from here on, so the previous membership's installs cannot release it.
        snapshotInstallIndex = snapshotIndex;
        Arrays.fill(installedSinceSnapshot, NO_INDEX);
        holdStateVersion++;
        heldUnarmed = true;
      }
    }
    if (heldUnarmed)
      persistHold();
    if (heldUnarmed)
      LogManager.instance().log(this, Level.INFO,
          "This peer caught up by a snapshot install to index %d, which skips every log entry up to it, including any "
              + "security change made while it was away: readiness waits for the leader to confirm its security "
              + "documents (arcadedb.ha.securityConvergenceReadinessTimeout)", snapshotIndex);
    if (changed) {
      LogManager.instance().log(this, Level.INFO,
          "Peer %s caught up by a snapshot install to index %d, which skips every log entry up to it, including any "
              + "that removed and re-added this peer: the security documents it installed before no longer count, "
              + "and readiness waits for the cluster's current ones to be confirmed "
              + "(arcadedb.ha.securityConvergenceReadinessTimeout)", armedPeer, snapshotIndex);
      persist();
    }
    return changed;
  }

  /**
   * The security documents this node has not installed from an entry after the configuration that (last) added
   * it, in the order users, groups, API tokens (issue #8317). Empty when this node did not join at runtime - the
   * gate is not armed there, see {@link #hasJoinedAtRuntime()}.
   */
  public List<String> securityDocumentsNotInstalledSinceJoin() {
    if (!joinedAtRuntime)
      return List.of();
    final List<String> awaited = new ArrayList<>(DOCUMENT_NAMES.length);
    synchronized (this) {
      for (int i = 0; i < DOCUMENT_NAMES.length; i++)
        if (lastInstalledIndex[i] == NO_INDEX || lastInstalledIndex[i] <= joinIndex)
          awaited.add(DOCUMENT_NAMES[i]);
    }
    return awaited;
  }

  /**
   * On a node that did NOT join at runtime, the security documents not installed from the log, nor confirmed by the
   * leader, since the latest unconfirmed leader-driven snapshot install, in the order users, groups, API tokens
   * (issue #8432). A document counts once it was installed or confirmed at an index at or past the snapshot index -
   * the seed, a later change, or the match {@code SecurityCatchUp.afterSnapshotInstall} asks for, which is read at an
   * applied index of at least the snapshot index. Empty on an armed node, whose gate is
   * {@link #securityDocumentsNotInstalledSinceJoin()}, and on a node with no such install.
   */
  public List<String> securityDocumentsNotConfirmedSinceSnapshotInstall() {
    if (joinedAtRuntime)
      return List.of();
    synchronized (this) {
      if (snapshotInstallIndex == NO_INDEX)
        return List.of();
      List<String> awaited = null;
      for (int i = 0; i < DOCUMENT_NAMES.length; i++)
        if (installedSinceSnapshot[i] < snapshotInstallIndex) {
          if (awaited == null)
            awaited = new ArrayList<>(DOCUMENT_NAMES.length);
          awaited.add(DOCUMENT_NAMES[i]);
        }
      return awaited == null ? List.of() : awaited;
    }
  }

  /**
   * The index of the latest leader-driven snapshot install on this node while it was unarmed, restored from the hold
   * marker when a previous run left it unconfirmed (issue #8465); {@code -1} when none (issue #8432). Only moves forward. The readiness gate opens a fresh window when it does.
   */
  synchronized long lastSnapshotInstallIndex() {
    return snapshotInstallIndex;
  }

  /**
   * The log index of the latest configuration applied in this process that added this node or that did not hold it, or of the join
   * restored from an earlier run; {@code -1} when there is none, as on a member that never left.
   */
  long membershipChangeIndex() {
    return Math.max(joinIndex, leaveIndex);
  }

  /**
   * The index past which a security document has to be installed to be the one of the current membership: the latest configuration that
   * added this node or the latest snapshot install that may have skipped it, {@code -1} when neither is known.
   */
  long membershipBoundary() {
    final long installed = snapshotInstallIndex;
    return Math.max(joinIndex, installed == NO_INDEX ? NO_INDEX : installed - 1);
  }

  /** Whether the membership moved past {@code previousBoundary} and the user list was installed, or matched the leader's, since then. */
  synchronized boolean usersInstalledSinceBoundaryMovedPast(final long previousBoundary) {
    final long boundary = membershipBoundary();
    // The second condition counts the installs recorded after the snapshot install only, which lastInstalledIndex does not tell apart
    return boundary > previousBoundary && lastInstalledIndex[USERS] > boundary
        && (snapshotInstallIndex == NO_INDEX || installedSinceSnapshot[USERS] >= snapshotInstallIndex);
  }

  /**
   * Bumps {@link #holdStateVersion} when the unarmed hold is open, so the caller writes the hold marker; must be
   * called under this instance's monitor.
   *
   * @return whether the hold marker has to be rewritten
   */
  private boolean bumpHoldIfOpen() {
    if (holdMarker == null || joinedAtRuntime || snapshotInstallIndex == NO_INDEX)
      return false;
    holdStateVersion++;
    return true;
  }

  /**
   * Writes the unarmed hold to {@link #holdMarker} while it is open, and deletes the file once every document has been
   * confirmed since the install (issue #8465). Same discipline as {@link #persist()}: a failure is logged, never
   * thrown, the write is atomic, and a caller that lost the race to a newer state writes nothing. On an armed node it
   * does nothing: {@link #persist()} deletes the marker once the armed state is on disk.
   */
  private void persistHold() {
    if (holdMarker == null)
      return;
    synchronized (persistLock) {
      final long version;
      final long installIndex;
      final long[] confirmed;
      final boolean armed;
      synchronized (this) {
        version = holdStateVersion;
        installIndex = snapshotInstallIndex;
        confirmed = installedSinceSnapshot.clone();
        armed = joinedAtRuntime;
      }
      if (version <= holdPersistedVersion)
        return;

      // An armed node is judged by the armed gate: persist() deletes this marker once the runtime-join marker that
      // replaces it is on disk, so a failed write of that one never leaves a restart neither armed nor held.
      if (armed)
        return;
      boolean released = true;
      for (final long c : confirmed)
        if (c < installIndex) {
          released = false;
          break;
        }

      try {
        if (released) {
          Files.deleteIfExists(holdMarker.toPath());
        } else {
          final StringBuilder content = new StringBuilder(128);
          content.append(HOLD_INSTALL_INDEX_KEY).append('=').append(installIndex).append('\n');
          for (int i = 0; i < CONFIRMED_KEYS.length; i++)
            content.append(CONFIRMED_KEYS[i]).append('=').append(confirmed[i]).append('\n');
          FileUtils.atomicWriteFile(holdMarker, content.toString());
        }
        holdPersistedVersion = version;
      } catch (final IOException | RuntimeException e) {
        LogManager.instance().log(this, Level.WARNING,
            "Could not %s the snapshot-install hold marker %s: a restart before the leader confirms this peer's "
                + "security documents will not hold readiness for them, or will hold it for documents already "
                + "confirmed (%s)", released ? "delete" : "persist", holdMarker.getAbsolutePath(), e.toString());
      }
    }
  }

  /**
   * Reads back the unarmed hold a previous run left open (issue #8465). A marker that does not parse restores no hold:
   * the node then behaves as before issue #8465, with the once-per-start catch-up still converging its documents.
   */
  private void restoreHold(final File holdMarker) {
    final List<String> lines;
    try {
      lines = Files.readAllLines(holdMarker.toPath(), StandardCharsets.UTF_8);
    } catch (final IOException | RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not read the snapshot-install hold marker %s: readiness is not held for the security documents (%s)",
          holdMarker.getAbsolutePath(), e.toString());
      return;
    }
    long installIndex = NO_INDEX;
    final long[] confirmed = { NO_INDEX, NO_INDEX, NO_INDEX };
    for (final String line : lines) {
      final int eq = line.indexOf('=');
      if (eq <= 0)
        continue;
      final String key = line.substring(0, eq);
      final String value = line.substring(eq + 1);
      if (HOLD_INSTALL_INDEX_KEY.equals(key))
        installIndex = parseIndex(value);
      else
        for (int i = 0; i < CONFIRMED_KEYS.length; i++)
          if (CONFIRMED_KEYS[i].equals(key))
            confirmed[i] = parseIndex(value);
    }
    if (installIndex <= 0)
      return;
    synchronized (this) {
      snapshotInstallIndex = installIndex;
      System.arraycopy(confirmed, 0, installedSinceSnapshot, 0, confirmed.length);
    }
    LogManager.instance().log(this, Level.INFO,
        "This peer caught up by a snapshot install to index %d in an earlier run and its security documents were not "
            + "confirmed by the leader since (%s): readiness waits for them "
            + "(arcadedb.ha.securityConvergenceReadinessTimeout)", installIndex, holdMarker.getAbsolutePath());
  }



  /** The names {@link #securityDocumentsNotInstalledSinceJoin()} reports, all of them. */
  public static List<String> allSecurityDocumentNames() {
    return List.of(DOCUMENT_NAMES);
  }

  /**
   * The log index of the configuration that last added this node - or the join boundary a snapshot install moved it
   * to - {@code -1} when none did. Only ever moves forward. The readiness gate opens a fresh security-convergence
   * window when it does (issue #8414).
   */
  long joinIndex() {
    return joinIndex;
  }

  /**
   * Writes the marker: the arm, the join index and each document's install index. A failure is logged, never
   * thrown: this runs on a Ratis callback thread, and the in-memory state stays in place for the rest of the process
   * either way.
   * <p>
   * Written through {@link FileUtils#atomicWriteFile(File, String)}: a synced temporary file renamed over the marker,
   * with the parent directory synced after the rename, so a restart - even after an OS crash - reads either the
   * previous marker or the new one, never a torn one.
   */
  private void persist() {
    if (marker == null)
      return;
    synchronized (persistLock) {
      final long version;
      final String peer;
      final long join;
      final long[] installed;
      synchronized (this) {
        version = stateVersion;
        peer = armedPeer;
        join = joinIndex;
        installed = lastInstalledIndex.clone();
      }
      // A concurrent caller already wrote this state or a newer one.
      if (version <= persistedVersion)
        return;

      final StringBuilder content = new StringBuilder(160);
      content.append("peer=").append(peer).append('\n');
      content.append("armedAt=").append(System.currentTimeMillis()).append('\n');
      content.append(JOIN_INDEX_KEY).append('=').append(join).append('\n');
      for (int i = 0; i < INSTALLED_KEYS.length; i++)
        content.append(INSTALLED_KEYS[i]).append('=').append(installed[i]).append('\n');

      try {
        FileUtils.atomicWriteFile(marker, content.toString());
        persistedVersion = version;
        // The armed state is on disk: an unarmed hold left from before the arm no longer describes this node.
        if (holdMarker != null)
          Files.deleteIfExists(holdMarker.toPath());
      } catch (final IOException | RuntimeException e) {
        LogManager.instance().log(this, Level.WARNING,
            "Could not persist the runtime-join marker %s: a restart after the Raft log is compacted past the entry "
                + "that added this peer will not hold readiness for the cluster security documents, or will hold it "
                + "for documents that already converged (%s)", marker.getAbsolutePath(), e.toString());
      }
    }
  }

  /**
   * Reads back the join index and the install indexes a previous run persisted (issues #8317, #8329). A marker that
   * predates them, or a value that does not parse, leaves that index unknown, which awaits the document: the safe
   * answer, bounded by the gate's own window.
   */
  private void restoreIndexes(final File marker) {
    final List<String> lines;
    try {
      lines = Files.readAllLines(marker.toPath(), StandardCharsets.UTF_8);
    } catch (final IOException | RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not read the runtime-join marker %s: readiness waits for every cluster security document (%s)",
          marker.getAbsolutePath(), e.toString());
      return;
    }
    synchronized (this) {
      for (final String line : lines) {
        final int eq = line.indexOf('=');
        if (eq <= 0)
          continue;
        final String key = line.substring(0, eq);
        final String value = line.substring(eq + 1);
        if ("peer".equals(key))
          armedPeer = value;
        else if (JOIN_INDEX_KEY.equals(key))
          joinIndex = parseIndex(value);
        else
          for (int i = 0; i < INSTALLED_KEYS.length; i++)
            if (INSTALLED_KEYS[i].equals(key))
              lastInstalledIndex[i] = parseIndex(value);
      }
      // What is on disk is the state as restored: nothing to rewrite until it changes.
      persistedVersion = stateVersion;
    }
  }

  private static long parseIndex(final String value) {
    try {
      return Long.parseLong(value.trim());
    } catch (final NumberFormatException e) {
      return NO_INDEX;
    }
  }

  /** Whether this node was added to the Raft configuration by a change it applied while running. */
  public boolean hasJoinedAtRuntime() {
    return joinedAtRuntime;
  }
}
