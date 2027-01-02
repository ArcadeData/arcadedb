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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.TestServerHelper;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the peer capability gate that decides whether a security entry (and its precondition) may be sent to the cluster.
 *
 * <p>Regression coverage for #7511:
 * Issue #7511: a group or API-token change committed on an already-upgraded node halted every node older than the
 * two Raft log entry types #7373 added.
 * <p>
 * The halt itself is correct and stays - {@code ArcadeStateMachine} must not skip a committed entry it cannot
 * decode (#4798), because skipping would diverge the cluster's security state silently. What was missing is
 * anything that stops the entry being written while a peer in the configuration cannot read it, which during a
 * rolling upgrade is the normal state of the cluster. The fix refuses the operation instead, so nothing is
 * submitted and nothing halts.
 * <p>
 * The interesting half is the LAST test: a gate helper nothing calls is a gate that is not there, so
 * {@code replicateSecurityGroups} and {@code replicateSecurityApiTokens} - the single chokepoint every HTTP and
 * gRPC entry point funnels through - are driven directly, and the assertion is that the transaction broker was
 * never handed anything.
 *
 * <p>Regression coverage for #7509:
 * Issue #7509's rolling-upgrade guard: the compare-and-set precondition is written only while EVERY peer has
 * proved it can read one.
 * <p>
 * Without the gate a mixed cluster is worse off than an ungated one, not better. A peer that predates the
 * section skips it and installs the document unconditionally, so a losing entry would be REFUSED on the
 * upgraded nodes and APPLIED on the older one: the security state diverges, and the same credentials then
 * resolve differently depending on which node answers - the failure #7373 exists to prevent. Withholding the
 * precondition keeps the pre-#7509 behaviour uniform instead, and the check resumes by itself once the last
 * node is upgraded.
 */
class SecurityEntryCapabilityGateTest {

  private static final String LAGGING_PEER = "arcadedb2";

  // -------------------------------------------------------------------------------------------------------
  // 1. The vocabulary: the tokens exist, are advertised, and keep their exact spelling
  // -------------------------------------------------------------------------------------------------------

  // Regression for #7511: the two entry types of issue7373 have stable capability tokens
  /**
   * The spellings are pinned deliberately. {@code PeerCapabilities} states that a token which has shipped keeps
   * its exact spelling for as long as any supported version might advertise it: renaming one makes every older
   * peer read as incapable, which for THIS consumer does not silently disable a feature - it refuses every group
   * change and every token mint in the cluster.
   */
  @Test
  void theTwoConfigEntryTypesHaveStableCapabilityTokens() {
    assertThat(PeerCapabilities.SECURITY_GROUPS_ENTRY).isEqualTo("security-groups-entry");
    assertThat(PeerCapabilities.SECURITY_API_TOKENS_ENTRY).isEqualTo("security-api-tokens-entry");
  }

  // Regression for #7511: this build advertises both entry types alongside the schema delta
  /**
   * A capability names what THIS build can decode, and this build has both applies
   * ({@code ArcadeStateMachine.applySecurityGroupsEntry} / {@code applySecurityApiTokensEntry}), so it must say
   * so. A build that decoded the entries without advertising them would deadlock a cluster of its own peers:
   * every node capable, none of them saying it, so no group could ever be created.
   */
  @Test
  void thisBuildAdvertisesBothEntryTypesAlongsideTheSchemaDelta() {
    assertThat(PeerCapabilities.LOCAL).containsExactlyInAnyOrder(PeerCapabilities.SCHEMA_DELTA,
        PeerCapabilities.SECURITY_GROUPS_ENTRY, PeerCapabilities.SECURITY_API_TOKENS_ENTRY,
        PeerCapabilities.SECURITY_PRECONDITION, PeerCapabilities.TX_PREPARED_AT_INDEX,
        PeerCapabilities.SCHEMA_FILE_RENAMES, PeerCapabilities.DATABASE_CONFIGURATION_ENTRY,
        PeerCapabilities.TX_FULLTEXT_CORPUS_DELTAS, PeerCapabilities.FIXED_WIDTH_FLOAT_ARRAYS, PeerCapabilities.RESTORE_FENCE,
        PeerCapabilities.TS_DOWNSAMPLED_GRANULARITY, PeerCapabilities.SECURITY_BACKUP_PERMISSION,
        PeerCapabilities.DATABASE_LINKS, PeerCapabilities.DERIVED_TOKEN_CHECK, PeerCapabilities.FINE_GRAINED_PRIVILEGES,
        PeerCapabilities.SUB_MILLIS_KEYS);
  }

  // -------------------------------------------------------------------------------------------------------
  // 2. Which entry types need a token, and which deliberately do not
  // -------------------------------------------------------------------------------------------------------

  // Regression for #7511: only the two entry types issue7373 added require a capability
  @Test
  void onlyTheTwoConfigEntryTypesAddedRequireACapability() {
    assertThat(SecurityEntryCapabilityGate.capabilityFor(RaftLogEntryType.SECURITY_GROUPS_ENTRY))
        .isEqualTo(PeerCapabilities.SECURITY_GROUPS_ENTRY);
    assertThat(SecurityEntryCapabilityGate.capabilityFor(RaftLogEntryType.SECURITY_API_TOKENS_ENTRY))
        .isEqualTo(PeerCapabilities.SECURITY_API_TOKENS_ENTRY);
  }

  // Regression for #7511: every entry type that predates the mechanism is deliberately ungated
  /**
   * Ids 1-5 came in with the Raft HA work itself, so no build that has ever spoken this protocol fails to decode
   * them. Id 6 shipped in 26.5.1 and is written only at first cluster formation, where refusing it would stop the
   * cluster forming rather than protect a peer - the opposite of what the gate is for.
   * <p>
   * Asserted over {@code values()} rather than by listing six constants, so this test is the one that fails the
   * day a ninth entry type is added without a decision about it - alongside the exhaustive switch in
   * {@code capabilityFor}, which fails the compile.
   */
  @Test
  void everyEntryTypeThatPredatesTheMechanismIsDeliberatelyUngated() {
    for (final RaftLogEntryType type : RaftLogEntryType.values()) {
      if (type == RaftLogEntryType.SECURITY_GROUPS_ENTRY || type == RaftLogEntryType.SECURITY_API_TOKENS_ENTRY
          || type == RaftLogEntryType.DATABASE_CONFIGURATION_ENTRY)
        continue;
      assertThat(SecurityEntryCapabilityGate.capabilityFor(type))
          .as("%s (id %d) predates the capability mechanism and must not be gated", type, type.getId())
          .isNull();
    }
  }

  // Regression for #7511: an ungated entry type never queries the peers
  /** An ungated type never asks the cluster anything, so it cannot be refused - or slowed down - by this gate. */
  @Test
  void anUngatedEntryTypeNeverQueriesThePeers() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();

    SecurityEntryCapabilityGate.requireEveryPeerCanDecode(serverWithGate(true), raft,
        RaftLogEntryType.BOOTSTRAP_FINGERPRINT_ENTRY, "bootstrap fingerprint");

    assertThat(raft.calls("peersMissingCapabilityNow")).isEmpty();
  }

  // -------------------------------------------------------------------------------------------------------
  // 3. The decision
  // -------------------------------------------------------------------------------------------------------

  // Regression for #7511: a cluster where every peer advertises the capability is not refused
  @Test
  void aClusterWhereEveryPeerAdvertisesTheCapabilityIsNotRefused() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.on("peersMissingCapabilityNow", a -> Objects.equals(a[0], PeerCapabilities.SECURITY_GROUPS_ENTRY) ? List.of() : List.of());

    assertThatCode(() -> SecurityEntryCapabilityGate.requireEveryPeerCanDecode(serverWithGate(true), raft,
        RaftLogEntryType.SECURITY_GROUPS_ENTRY, "group document")).doesNotThrowAnyException();
  }

  // Regression for #7511: a peer that has not advertised the capability refuses the group change
  @Test
  void aPeerThatHasNotAdvertisedTheCapabilityRefusesTheGroupChange() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.on("peersMissingCapabilityNow", a -> Objects.equals(a[0], PeerCapabilities.SECURITY_GROUPS_ENTRY) ? List.of(LAGGING_PEER) : List.of());
    raft.peerCapabilityRegistry(registryWhereThePeerAnswered404());

    assertThatThrownBy(() -> SecurityEntryCapabilityGate.requireEveryPeerCanDecode(serverWithGate(true), raft,
        RaftLogEntryType.SECURITY_GROUPS_ENTRY, "group document"))
        .isInstanceOf(ClusterCapabilityNotReadyException.class)
        .hasMessageContaining(LAGGING_PEER)
        .hasMessageContaining(PeerCapabilities.SECURITY_GROUPS_ENTRY);
  }

  // Regression for #7511: a peer that has not advertised the capability refuses the token change too
  @Test
  void aPeerThatHasNotAdvertisedTheCapabilityRefusesTheTokenChangeToo() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.on("peersMissingCapabilityNow", a -> Objects.equals(a[0], PeerCapabilities.SECURITY_API_TOKENS_ENTRY) ? List.of(LAGGING_PEER) : List.of());

    assertThatThrownBy(() -> SecurityEntryCapabilityGate.requireEveryPeerCanDecode(serverWithGate(true), raft,
        RaftLogEntryType.SECURITY_API_TOKENS_ENTRY, "API-token document"))
        .isInstanceOf(ClusterCapabilityNotReadyException.class)
        .hasMessageContaining(PeerCapabilities.SECURITY_API_TOKENS_ENTRY);
  }

  // Regression for #7511: the gate is on when no server configuration can be read
  /**
   * The interlock is on by default and stays on when nothing was wired: a gate that fails open because a field
   * was null is the failure this class exists to prevent.
   */
  @Test
  void theGateIsOnWhenNoServerConfigurationCanBeRead() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.on("peersMissingCapabilityNow", a -> Objects.equals(a[0], PeerCapabilities.SECURITY_GROUPS_ENTRY) ? List.of(LAGGING_PEER) : List.of());

    assertThatThrownBy(() -> SecurityEntryCapabilityGate.requireEveryPeerCanDecode(null, raft,
        RaftLogEntryType.SECURITY_GROUPS_ENTRY, "group document"))
        .isInstanceOf(ClusterCapabilityNotReadyException.class);
  }

  // Regression for #7511: the interlock can be turned off for an operator who knows better
  /** Turned off, the operation goes through as it did before #7511 - and the peers are not even asked. */
  @Test
  void theInterlockCanBeTurnedOffForAnOperatorWhoKnowsBetter() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.on("peersMissingCapabilityNow", a -> Objects.equals(a[0], PeerCapabilities.SECURITY_GROUPS_ENTRY) ? List.of(LAGGING_PEER) : List.of());

    assertThatCode(() -> SecurityEntryCapabilityGate.requireEveryPeerCanDecode(serverWithGate(false), raft,
        RaftLogEntryType.SECURITY_GROUPS_ENTRY, "group document")).doesNotThrowAnyException();

    assertThat(raft.calls("peersMissingCapabilityNow")).isEmpty();
  }

  // Regression for #7511: a database configuration entry is refused even with the security override switched off
  /**
   * Issue #11195: the override is the security operations' escape hatch, so switching it off must not unlock an
   * ALTER DATABASE, which can wait for the peer. The gate asks the peers and refuses, whatever the setting says.
   */
  @Test
  void aDatabaseConfigurationEntryIsRefusedEvenWithTheSecurityOverrideSwitchedOff() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.on("peersMissingCapabilityNow", a -> Objects.equals(a[0], PeerCapabilities.DATABASE_CONFIGURATION_ENTRY) ? List.of(LAGGING_PEER) : List.of());

    assertThatThrownBy(() -> SecurityEntryCapabilityGate.requireEveryPeerCanDecode(serverWithGate(false), raft,
        RaftLogEntryType.DATABASE_CONFIGURATION_ENTRY, "configuration of database 'x'"))
        .isInstanceOf(ClusterCapabilityNotReadyException.class)
        .hasMessageContaining(LAGGING_PEER)
        .hasMessageNotContaining(GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE.getKey().concat("=false"));

    assertThat(raft.calls("peersMissingCapabilityNow")).isNotEmpty();
  }

  // Regression for #7511: the refusal of a database configuration entry does not name the security override
  /** The refusal of a non-overridable entry must not send an operator to the security setting. */
  @Test
  void theRefusalOfADatabaseConfigurationEntryDoesNotNameTheSecurityOverride() {
    final String message = SecurityEntryCapabilityGate.refusal("configuration of database 'x'",
        RaftLogEntryType.DATABASE_CONFIGURATION_ENTRY, PeerCapabilities.DATABASE_CONFIGURATION_ENTRY,
        List.of(LAGGING_PEER), registryWhereThePeerAnswered404());

    assertThat(message).contains(LAGGING_PEER).contains("no setting");
    assertThat(message).doesNotContain(GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE.getKey());
  }

  // Regression for #7511: only the security entries are overridable
  /** Only the two security entries carry the operator override. */
  @Test
  void onlyTheSecurityEntriesAreOverridable() {
    assertThat(SecurityEntryCapabilityGate.isOverridable(RaftLogEntryType.SECURITY_GROUPS_ENTRY)).isTrue();
    assertThat(SecurityEntryCapabilityGate.isOverridable(RaftLogEntryType.SECURITY_API_TOKENS_ENTRY)).isTrue();
    assertThat(SecurityEntryCapabilityGate.isOverridable(RaftLogEntryType.DATABASE_CONFIGURATION_ENTRY)).isFalse();
    assertThat(SecurityEntryCapabilityGate.isOverridable(RaftLogEntryType.SCHEMA_ENTRY)).isFalse();
    assertThat(SecurityEntryCapabilityGate.isOverridable(RaftLogEntryType.TX_ENTRY)).isFalse();
  }

  // Regression for #13447: no peer withholds the security entries when every peer advertises both capabilities
  /** The owed security seed is run again exactly when this is empty, so "nobody is missing" must read as empty. */
  @Test
  void noPeerWithholdsTheSecurityEntriesWhenEveryPeerAdvertisesBoth() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();

    assertThat(SecurityEntryCapabilityGate.peersWithholdingSecurityEntries(serverWithGate(true), raft)).isEmpty();

    assertThat(raft.calls("peersMissingCapability")).as("both security capabilities are asked of the registry").hasSize(2);
    assertThat(raft.calls("peersMissingCapabilityNow")).as("asked on the monitor's own thread, so it must not probe").isEmpty();
  }

  // Regression for #13447: a peer missing only the group capability is named as withholding
  @Test
  void aPeerMissingOnlyTheGroupCapabilityIsNamedAsWithholding() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.on("peersMissingCapability", a -> Objects.equals(a[0], PeerCapabilities.SECURITY_GROUPS_ENTRY) ? List.of(LAGGING_PEER) : List.of());

    assertThat(SecurityEntryCapabilityGate.peersWithholdingSecurityEntries(serverWithGate(true), raft))
        .containsExactly(LAGGING_PEER);
  }

  // Regression for #13447: a peer missing only the API-token capability is named as withholding
  @Test
  void aPeerMissingOnlyTheTokenCapabilityIsNamedAsWithholding() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.on("peersMissingCapability", a -> Objects.equals(a[0], PeerCapabilities.SECURITY_API_TOKENS_ENTRY) ? List.of(LAGGING_PEER) : List.of());

    assertThat(SecurityEntryCapabilityGate.peersWithholdingSecurityEntries(serverWithGate(true), raft))
        .containsExactly(LAGGING_PEER);
  }

  // Regression for #13447: the peers missing either capability are named once each
  /** A restarting peer has advertised neither capability, so it is in both answers and must be named once. */
  @Test
  void thePeersMissingEitherCapabilityAreNamedOnceEach() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.on("peersMissingCapability", a -> Objects.equals(a[0], PeerCapabilities.SECURITY_GROUPS_ENTRY) ?
        List.of(LAGGING_PEER) :
        List.of(LAGGING_PEER, "arcadedb3"));

    assertThat(SecurityEntryCapabilityGate.peersWithholdingSecurityEntries(serverWithGate(true), raft))
        .containsExactly(LAGGING_PEER, "arcadedb3");
  }

  // Regression for #13447: no peer withholds the security entries once the interlock is switched off
  /** With the gate off a seed is let through whatever the peers say, so an owed seed must not wait for them. */
  @Test
  void noPeerWithholdsTheSecurityEntriesOnceTheInterlockIsSwitchedOff() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.on("peersMissingCapability", a -> List.of(LAGGING_PEER));

    assertThat(SecurityEntryCapabilityGate.peersWithholdingSecurityEntries(serverWithGate(false), raft)).isEmpty();

    assertThat(raft.calls("peersMissingCapability")).isEmpty();
  }

  // -------------------------------------------------------------------------------------------------------
  // 4. The sentence an operator is left holding
  // -------------------------------------------------------------------------------------------------------

  // Regression for #7511: the refusal names the peer the reason and the override
  /**
   * The refusal is the entire remedy this issue delivers. "The cluster is not ready" sends an operator nowhere;
   * the peer's name, the reason its answer is missing, and the knob that overrides the decision are the three
   * things they can act on, so all three are pinned.
   */
  @Test
  void theRefusalNamesThePeerTheReasonAndTheOverride() {
    final String message = SecurityEntryCapabilityGate.refusal("group document",
        RaftLogEntryType.SECURITY_GROUPS_ENTRY, PeerCapabilities.SECURITY_GROUPS_ENTRY, List.of(LAGGING_PEER),
        registryWhereThePeerAnswered404());

    assertThat(message).contains(LAGGING_PEER);
    assertThat(message).contains(PeerCapabilities.SECURITY_GROUPS_ENTRY);
    assertThat(message).contains("SECURITY_GROUPS_ENTRY");
    assertThat(message)
        .as("an operator must be told the reason the peer is unknown: an old build and an unreachable node have "
            + "nothing in common as remedies")
        .contains("404");
    assertThat(message).contains(GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE.getKey());
    assertThat(message)
        .as("nothing was submitted is the half that decides whether the operator has to clean anything up")
        .containsIgnoringCase("nothing was submitted");
  }

  // Regression for #7511: the refusal still names a peer whose reason was never recorded
  /** A peer with no recorded reason still has to be named; only the explanatory clause is dropped. */
  @Test
  void theRefusalStillNamesAPeerWhoseReasonWasNeverRecorded() {
    final String message = SecurityEntryCapabilityGate.refusal("API-token document",
        RaftLogEntryType.SECURITY_API_TOKENS_ENTRY, PeerCapabilities.SECURITY_API_TOKENS_ENTRY,
        List.of(LAGGING_PEER), new PeerCapabilityRegistry());

    assertThat(message).contains(LAGGING_PEER);
    assertThat(message).contains(GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE.getKey());
  }

  // Regression for #7511: a refusal is reported once and then throttled per capability
  /**
   * The refusal is also reported in this node's own log, because the caller may be a deployment script that
   * swallows the 409 while the operator watching the rolling upgrade is the one who has to act (PR #7555 review).
   * Throttled per capability, so a script retrying in a loop cannot bury the line that matters - and per
   * CAPABILITY rather than globally, so a group refusal does not silence the token refusal behind it.
   */
  @Test
  void aRefusalIsReportedOnceAndThenThrottledPerCapability() {
    SecurityEntryCapabilityGate.resetRefusalLogThrottle();
    final long t0 = 1_000_000L;

    assertThat(SecurityEntryCapabilityGate.shouldLogRefusal(PeerCapabilities.SECURITY_GROUPS_ENTRY, t0))
        .as("the first refusal is always reported").isTrue();
    assertThat(SecurityEntryCapabilityGate.shouldLogRefusal(PeerCapabilities.SECURITY_GROUPS_ENTRY, t0 + 1_000L))
        .as("a retry a second later is the same condition and is not reported again").isFalse();
    assertThat(SecurityEntryCapabilityGate.shouldLogRefusal(PeerCapabilities.SECURITY_API_TOKENS_ENTRY, t0 + 1_000L))
        .as("but the other capability's first refusal is its own event, not a repeat of this one").isTrue();
    assertThat(SecurityEntryCapabilityGate.shouldLogRefusal(PeerCapabilities.SECURITY_GROUPS_ENTRY, t0 + 60_001L))
        .as("and once the window has passed the condition is reported again").isTrue();
  }

  // -------------------------------------------------------------------------------------------------------
  // 5. The caller: nothing is submitted on a refusal
  // -------------------------------------------------------------------------------------------------------

  // Regression for #7511: a refused group change submits nothing to the raft log
  /**
   * The bug is not "the gate says no", it is "the entry reaches the Raft log". Driven through the plugin method
   * every HTTP and gRPC entry point ends at, so the assertion is the one that matters: the broker - the only
   * thing in {@code src/main} that encodes either entry type - was never handed the payload.
   */
  @Test
  void aRefusedGroupChangeSubmitsNothingToTheRaftLog() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.transactionBroker(broker);
    raft.on("peersMissingCapabilityNow", a -> Objects.equals(a[0], PeerCapabilities.SECURITY_GROUPS_ENTRY) ? List.of(LAGGING_PEER) : List.of());

    final RaftHAPlugin plugin = pluginOn(raft, true);

    assertThatThrownBy(() -> plugin.replicateSecurityGroups("{\"databases\":{}}"))
        .isInstanceOf(ClusterCapabilityNotReadyException.class);

    assertThat(broker.calls("replicateSecurityGroups")).isEmpty();
  }

  // Regression for #7511: a refused api token change submits nothing to the raft log
  /**
   * The same for a token document, which is the case that matters most: a REVOCATION whose entry halts the nodes
   * still serving the token has not revoked anything.
   */
  @Test
  void aRefusedApiTokenChangeSubmitsNothingToTheRaftLog() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.transactionBroker(broker);
    raft.on("peersMissingCapabilityNow", a -> Objects.equals(a[0], PeerCapabilities.SECURITY_API_TOKENS_ENTRY) ? List.of(LAGGING_PEER) : List.of());

    final RaftHAPlugin plugin = pluginOn(raft, true);

    assertThatThrownBy(() -> plugin.replicateSecurityApiTokens("{\"version\":1,\"tokens\":[]}"))
        .isInstanceOf(ClusterCapabilityNotReadyException.class);

    assertThat(broker.calls("replicateSecurityApiTokens")).isEmpty();
  }

  // Regression for #7511: a fully upgraded cluster still replicates both documents
  /** The other direction, so the test above cannot pass because the plugin submits nothing under any condition. */
  @Test
  void aFullyUpgradedClusterStillReplicatesBothDocuments() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.transactionBroker(broker);
    raft.returns("peersMissingCapabilityNow", List.of());

    final RaftHAPlugin plugin = pluginOn(raft, true);

    plugin.replicateSecurityGroups("{\"databases\":{}}");
    plugin.replicateSecurityApiTokens("{\"version\":1,\"tokens\":[]}");

    assertThat(broker.calls("replicateSecurityGroups")).containsOnlyOnce(Arrays.asList("{\"databases\":{}}", null));
    assertThat(broker.calls("replicateSecurityApiTokens")).containsOnlyOnce(Arrays.asList("{\"version\":1,\"tokens\":[]}", null));
  }

  // Regression for #11334: a document that grants backupDatabase waits for every peer to know the permission
  @Test
  void aDocumentGrantingTheBackupPermissionIsRefusedWhileAPeerDoesNotKnowIt() {
    assertThat(PeerCapabilities.SECURITY_BACKUP_PERMISSION).isEqualTo("security-backup-permission");

    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.transactionBroker(broker);
    raft.on("peersMissingCapabilityNow",
        a -> Objects.equals(a[0], PeerCapabilities.SECURITY_BACKUP_PERMISSION) ? List.of(LAGGING_PEER) : List.of());

    final String groups = "{\"databases\":{\"*\":{\"groups\":{\"ops\":{\"access\":[\"backupDatabase\"]}}}}}";
    final String tokens = "{\"version\":1,\"tokens\":[{\"permissions\":{\"database\":[\"backupDatabase\"]}}]}";
    final RaftHAPlugin plugin = pluginOn(raft, true);

    assertThatThrownBy(() -> plugin.replicateSecurityGroups(groups)).isInstanceOf(ClusterCapabilityNotReadyException.class)
        .hasMessageContaining(LAGGING_PEER).hasMessageContaining("backupDatabase");
    assertThatThrownBy(() -> plugin.replicateSecurityApiTokens(tokens)).isInstanceOf(ClusterCapabilityNotReadyException.class)
        .hasMessageContaining(LAGGING_PEER).hasMessageContaining("backupDatabase");
    assertThat(broker.calls("replicateSecurityGroups")).isEmpty();
    assertThat(broker.calls("replicateSecurityApiTokens")).isEmpty();

    // A document that does not grant it is not held back by that peer
    plugin.replicateSecurityGroups("{\"databases\":{}}");
    plugin.replicateSecurityApiTokens("{\"version\":1,\"tokens\":[]}");
    assertThat(broker.calls("replicateSecurityGroups")).hasSize(1);
    assertThat(broker.calls("replicateSecurityApiTokens")).hasSize(1);

    // The operator override of the security entries covers it, and so does the end of the upgrade
    pluginOn(raft, false).replicateSecurityGroups(groups);
    raft.returns("peersMissingCapabilityNow", List.of());
    plugin.replicateSecurityGroups(groups);
    assertThat(broker.calls("replicateSecurityGroups")).hasSize(3);
  }

  // Regression for #15977: a grant the document in force already holds does not refuse an unrelated change
  /**
   * Both documents are replicated whole, so a grant made while every node knew the permission is in every later change. Only
   * the change that ADDS a grant waits for the lagging peer.
   */
  @Test
  void anExistingBackupGrantDoesNotRefuseAChangeThatAddsNone() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.on("peersMissingCapabilityNow",
        a -> Objects.equals(a[0], PeerCapabilities.SECURITY_BACKUP_PERMISSION) ? List.of(LAGGING_PEER) : List.of());
    final ArcadeDBServer server = serverWithGate(true);

    final String ops = "\"ops\":{\"access\":[\"backupDatabase\"]}";
    final String current = groupsDocument("*", ops + ",\"reader\":{\"access\":[\"updateSchema\"]}");

    // Access removed from ANOTHER group, a group added without the grant, and the grant itself removed
    for (final String change : List.of(groupsDocument("*", ops + ",\"reader\":{\"access\":[]}"),
        groupsDocument("*", ops + ",\"reader\":{\"access\":[\"updateSchema\"]},\"plain\":{\"access\":[]}"),
        groupsDocument("*", "\"reader\":{\"access\":[\"updateSchema\"]}"), current))
      assertThatCode(() -> SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(server, raft, current, change,
          "group document")).as(change).doesNotThrowAnyException();

    // The grant given to another group, to a new group, and the same group granted it on another database
    for (final String change : List.of(groupsDocument("*", ops + ",\"reader\":{\"access\":[\"updateSchema\",\"backupDatabase\"]}"),
        groupsDocument("*", ops + ",\"second\":{\"access\":[\"backupDatabase\"]}"),
        "{\"version\":2,\"databases\":{\"*\":{\"groups\":{" + ops + "}},\"sales\":{\"groups\":{" + ops + "}}}}"))
      assertThatThrownBy(() -> SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(server, raft, current, change,
          "group document")).as(change).isInstanceOf(ClusterCapabilityNotReadyException.class).hasMessageContaining(LAGGING_PEER)
          .hasMessageContaining("backupDatabase");

    // The same for tokens: a revocation goes through while another token holds the grant, a mint with the grant does not
    final String holder = "{\"tokenHash\":\"aaaa\",\"name\":\"backup\",\"database\":\"sales\",\"permissions\":{\"database\":[\"backupDatabase\"]}}";
    final String other = "{\"tokenHash\":\"bbbb\",\"name\":\"app\",\"database\":\"sales\",\"permissions\":{\"database\":[]}}";
    final String tokens = tokensDocument(holder + "," + other);
    assertThatCode(() -> SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(server, raft, tokens,
        tokensDocument(holder), "API-token document")).doesNotThrowAnyException();
    assertThatCode(() -> SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(server, raft, tokens,
        tokensDocument(other), "API-token document")).doesNotThrowAnyException();
    for (final String change : List.of(
        tokensDocument(holder + "," + other + "," + holder.replace("aaaa", "cccc")),
        // The same token, valid for every database instead of one
        tokensDocument(holder.replace("\"sales\"", "\"*\"") + "," + other)))
      assertThatThrownBy(() -> SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(server, raft, tokens, change,
          "API-token document")).as(change).isInstanceOf(ClusterCapabilityNotReadyException.class);

    // With every peer capable, or the interlock off, an added grant goes through
    final String added = groupsDocument("*", ops + ",\"second\":{\"access\":[\"backupDatabase\"]}");
    assertThatCode(() -> SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(serverWithGate(false), raft, current,
        added, "group document")).doesNotThrowAnyException();
    raft.returns("peersMissingCapabilityNow", List.of());
    assertThatCode(() -> SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(server, raft, current, added,
        "group document")).doesNotThrowAnyException();
  }

  // Regression for #15977: a database, a group or a token that is merely NAMED backupDatabase grants nothing
  @Test
  void aNameThatIsNotAGrantDoesNotRefuseTheDocument() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.returns("peersMissingCapabilityNow", List.of(LAGGING_PEER));
    final ArcadeDBServer server = serverWithGate(true);

    final String groups = groupsDocument("backupDatabase",
        "\"backupDatabase\":{\"access\":[\"updateSchema\"],\"types\":{\"backupDatabase\":{\"access\":[\"backupDatabase\"]}}}");
    final String tokens = tokensDocument(
        "{\"tokenHash\":\"aaaa\",\"name\":\"backupDatabase\",\"database\":\"backupDatabase\",\"permissions\":{\"database\":[],"
            + "\"types\":{\"backupDatabase\":{\"access\":[\"backupDatabase\"]}}}}");

    assertThat(SecurityEntryCapabilityGate.backupGrants(groups)).isEmpty();
    assertThat(SecurityEntryCapabilityGate.backupGrants(tokens)).isEmpty();
    // Compared with nothing, the way a seed is
    assertThatCode(() -> SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(server, raft, null, groups,
        "group document")).doesNotThrowAnyException();
    assertThatCode(() -> SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(server, raft, null, tokens,
        "API-token document")).doesNotThrowAnyException();

    assertThat(raft.calls("peersMissingCapabilityNow")).as("a document that grants nothing asks no peer").isEmpty();
  }

  // Regression for #15977: the walk reads the grant where the evaluator reads it, whatever else the document holds
  @Test
  void theGrantsAreReadWhereTheEvaluatorReadsThem() {
    assertThat(SecurityEntryCapabilityGate.backupGrants(groupsDocument("*",
        "\"ops\":{\"access\":[7,null,{\"a\":1},\"backupDatabase\"]},\"odd\":{\"access\":\"backupDatabase\"},\"text\":\"backupDatabase\"")))
        .as("elements of another type are skipped, an access that is not a list grants nothing").hasSize(1)
        .containsValue("group 'ops' of database '*'");
    assertThat(SecurityEntryCapabilityGate.backupGrants(tokensDocument(
        "\"backupDatabase\",{\"permissions\":\"backupDatabase\"},{\"tokenHash\":\"aaaa\",\"name\":\"n\",\"database\":\"d\","
            + "\"permissions\":{\"database\":[\"backupDatabase\"]}}"))).hasSize(1).containsValue("API token 'n' of database 'd'");
    assertThat(SecurityEntryCapabilityGate.backupGrants(null)).isEmpty();
    assertThat(SecurityEntryCapabilityGate.backupGrants("{\"databases\":{}}")).isEmpty();
  }

  // Regression for #15977: a document that names the permission and cannot be read is refused, whatever is in force
  @Test
  void aDocumentThatCannotBeReadIsRefusedWhateverIsInForce() {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.returns("peersMissingCapabilityNow", List.of(LAGGING_PEER));
    final String broken = "{\"databases\":{\"*\":{\"groups\":{\"ops\":{\"access\":[\"backupDatabase\"";

    for (final String current : Arrays.asList(null, broken, groupsDocument("*", "\"ops\":{\"access\":[\"backupDatabase\"]}")))
      assertThatThrownBy(() -> SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(serverWithGate(true), raft,
          current, broken, "group document")).as(String.valueOf(current)).isInstanceOf(ClusterCapabilityNotReadyException.class);

    // An unreadable document in force vouches for no grant of a readable change
    assertThatThrownBy(() -> SecurityEntryCapabilityGate.requireEveryPeerKnowsThePermissions(serverWithGate(true), raft, broken,
        groupsDocument("*", "\"ops\":{\"access\":[\"backupDatabase\"]}"), "group document"))
        .isInstanceOf(ClusterCapabilityNotReadyException.class);
  }

  // Regression for #15977: a seed, and a node with no security to compare with, keep the rule "any grant is refused"
  /**
   * A seed submits the document in force, so compared with it it adds nothing, while it is exactly what delivers the grant to
   * the peer that joined. The plugin tells it by the absent fingerprint; here the server has no security either way.
   */
  @Test
  void aSeedCarryingTheGrantIsRefusedThroughThePlugin() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.transactionBroker(broker);
    raft.on("peersMissingCapabilityNow",
        a -> Objects.equals(a[0], PeerCapabilities.SECURITY_BACKUP_PERMISSION) ? List.of(LAGGING_PEER) : List.of());
    final RaftHAPlugin plugin = pluginOn(raft, true);

    final String groups = groupsDocument("*", "\"ops\":{\"access\":[\"backupDatabase\"]}");
    assertThatThrownBy(() -> plugin.replicateSecurityGroups(groups)).isInstanceOf(ClusterCapabilityNotReadyException.class);
    assertThatThrownBy(() -> plugin.replicateSecurityGroups(groups, "fingerprint")).as("no security to read the grants in force from")
        .isInstanceOf(ClusterCapabilityNotReadyException.class);
    assertThat(broker.calls("replicateSecurityGroups")).isEmpty();
  }

  private static String groupsDocument(final String database, final String groups) {
    return "{\"version\":2,\"databases\":{\"" + database + "\":{\"groups\":{" + groups + "}}}}";
  }

  private static String tokensDocument(final String tokens) {
    return "{\"version\":1,\"tokens\":[" + tokens + "]}";
  }

  // Regression for #7511: the users entry is not gated and still replicates on a mixed cluster
  /**
   * {@code SECURITY_USERS_ENTRY} predates every build this cluster can contain, so the users path must not have
   * acquired a gate along with the other two - a rolling upgrade would otherwise stop being able to change a
   * password, which is strictly worse than what #7511 set out to fix.
   */
  @Test
  void theUsersEntryIsNotGatedAndStillReplicatesOnAMixedCluster() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.transactionBroker(broker);
    raft.returns("peersMissingCapabilityNow", List.of(LAGGING_PEER));

    final RaftHAPlugin plugin = pluginOn(raft, true);

    plugin.replicateSecurityUsers("[{\"name\":\"root\"}]");

    assertThat(broker.calls("replicateSecurityUsers")).containsOnlyOnce(Arrays.asList("[{\"name\":\"root\"}]", null));
  }

  // -------------------------------------------------------------------------------------------------------
  // 6. Fine-grained privileges: a peer that ignores them must not receive a document that carries one
  // -------------------------------------------------------------------------------------------------------

  private static final String GROUPS_WITH_PRIVILEGES = "{\"version\":1,\"databases\":{\"db\":{\"groups\":{\"g\":{\"types\":{\"T\":"
      + "{\"access\":[\"readRecord\"],\"privileges\":[{\"effect\":\"deny\",\"action\":\"readRecord\"}]}}}}}}}";
  private static final String GROUPS_WITHOUT_PRIVILEGES = "{\"version\":1,\"databases\":{\"db\":{\"groups\":{\"g\":{\"types\":{\"T\":"
      + "{\"access\":[\"readRecord\"]}}}}}}}";
  private static final String TOKENS_WITH_PRIVILEGES = "{\"version\":1,\"tokens\":[{\"name\":\"t\",\"permissions\":{\"types\":{\"T\":"
      + "{\"access\":[\"readRecord\"],\"privileges\":[{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"]}]}}}}]}";

  /** Only the peers that lack the privileges capability are missing: they still decode every entry type. */
  private static FakeRaftHAServer clusterWhereOnlyThePrivilegesAreWithheld(final FakeRaftTransactionBroker broker) {
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.transactionBroker(broker);
    raft.on("peersMissingCapabilityNow",
        a -> Objects.equals(a[0], PeerCapabilities.FINE_GRAINED_PRIVILEGES) ? List.of(LAGGING_PEER) : List.of());
    return raft;
  }

  // A peer that predates the privileges decodes the document and enforces the access arrays only: the group change is refused
  @Test
  void aGroupDocumentWithPrivilegesIsRefusedWhileAPeerDoesNotEnforceThem() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftHAPlugin plugin = pluginOn(clusterWhereOnlyThePrivilegesAreWithheld(broker), true);

    assertThatThrownBy(() -> plugin.replicateSecurityGroups(GROUPS_WITH_PRIVILEGES))
        .isInstanceOfSatisfying(ClusterCapabilityNotReadyException.class, e -> {
          assertThat(e.getCapability()).isEqualTo(PeerCapabilities.FINE_GRAINED_PRIVILEGES);
          assertThat(e.getMissingPeers()).containsExactly(LAGGING_PEER);
        })
        .hasMessageContaining(LAGGING_PEER);

    assertThat(broker.calls("replicateSecurityGroups")).as("nothing reaches the Raft log").isEmpty();
  }

  @Test
  void anApiTokenDocumentWithPrivilegesIsRefusedWhileAPeerDoesNotEnforceThem() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftHAPlugin plugin = pluginOn(clusterWhereOnlyThePrivilegesAreWithheld(broker), true);

    assertThatThrownBy(() -> plugin.replicateSecurityApiTokens(TOKENS_WITH_PRIVILEGES))
        .isInstanceOf(ClusterCapabilityNotReadyException.class)
        .hasMessageContaining(PeerCapabilities.FINE_GRAINED_PRIVILEGES);

    assertThat(broker.calls("replicateSecurityApiTokens")).isEmpty();
  }

  /** The other direction: a mixed cluster keeps replicating every document that carries no rule, in the form the old peer reads. */
  @Test
  void aDocumentWithoutPrivilegesStillReplicatesOnAMixedCluster() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftHAPlugin plugin = pluginOn(clusterWhereOnlyThePrivilegesAreWithheld(broker), true);

    plugin.replicateSecurityGroups(GROUPS_WITHOUT_PRIVILEGES);
    plugin.replicateSecurityGroups(GROUPS_WITH_PRIVILEGES.replace("\"privileges\":[{\"effect\":\"deny\",\"action\":\"readRecord\"}]",
        "\"privileges\":[]"));
    plugin.replicateSecurityApiTokens("{\"version\":1,\"tokens\":[]}");

    assertThat(broker.calls("replicateSecurityGroups")).hasSize(2);
    assertThat(broker.calls("replicateSecurityApiTokens")).hasSize(1);
  }

  @Test
  void aGroupDocumentWithPrivilegesReplicatesOnceEveryPeerEnforcesThem() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final FakeRaftHAServer raft = FakeRaftHAServer.detached();
    raft.transactionBroker(broker);
    raft.returns("peersMissingCapabilityNow", List.of());

    pluginOn(raft, true).replicateSecurityGroups(GROUPS_WITH_PRIVILEGES);

    assertThat(broker.calls("replicateSecurityGroups")).containsOnlyOnce(Arrays.asList(GROUPS_WITH_PRIVILEGES, null));
  }

  /**
   * The interlock of the security entries is for a peer that cannot be probed, and what it would unlock here is a silent loosening of
   * access on every node older than the feature: it does not lift this refusal.
   */
  @Test
  void theSecurityInterlockOverrideDoesNotLiftTheRefusalOfPrivileges() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftHAPlugin plugin = pluginOn(clusterWhereOnlyThePrivilegesAreWithheld(broker), false);

    assertThatThrownBy(() -> plugin.replicateSecurityGroups(GROUPS_WITH_PRIVILEGES))
        .isInstanceOf(ClusterCapabilityNotReadyException.class)
        .hasMessageContaining("no setting");

    assertThat(broker.calls("replicateSecurityGroups")).isEmpty();
  }

  @Test
  void aPrivilegeIsFoundWhereverTheDocumentKeepsIt() {
    assertThat(SecurityEntryCapabilityGate.carriesPrivileges(GROUPS_WITH_PRIVILEGES)).isTrue();
    assertThat(SecurityEntryCapabilityGate.carriesPrivileges(TOKENS_WITH_PRIVILEGES)).isTrue();

    assertThat(SecurityEntryCapabilityGate.carriesPrivileges(GROUPS_WITHOUT_PRIVILEGES)).isFalse();
    assertThat(SecurityEntryCapabilityGate.carriesPrivileges(null)).isFalse();
    // no rule at all is what an older peer already enforces
    assertThat(SecurityEntryCapabilityGate.carriesPrivileges("{\"g\":{\"types\":{\"T\":{\"access\":[],\"privileges\":[]}}}}")).isFalse();
    assertThat(SecurityEntryCapabilityGate.carriesPrivileges("{\"g\":{\"types\":{\"T\":{\"access\":[],\"privileges\":null}}}}")).isFalse();
    // a group or a type that happens to be NAMED privileges holds an object, not rules
    assertThat(SecurityEntryCapabilityGate.carriesPrivileges("{\"databases\":{\"db\":{\"groups\":{\"privileges\":{\"types\":{}}}}}}"))
        .isFalse();
  }

  // -------------------------------------------------------------------------------------------------------

  private static final String DENY_READ = "[{\"effect\":\"deny\",\"action\":\"readRecord\"}]";
  private static final String DENY_SSN  = "[{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"ssn\"]}]";

  /** A group document of the given groups: {@code name -> privileges}, a null array leaving the key out. */
  private static String groupsDoc(final int resultSetLimit, final String... nameAndPrivileges) {
    final StringBuilder groups = new StringBuilder();
    for (int i = 0; i < nameAndPrivileges.length; i += 2) {
      if (i > 0)
        groups.append(',');
      groups.append('"').append(nameAndPrivileges[i]).append("\":{\"resultSetLimit\":").append(resultSetLimit)
          .append(",\"types\":{\"T\":{\"access\":[\"readRecord\"]");
      if (nameAndPrivileges[i + 1] != null)
        groups.append(",\"privileges\":").append(nameAndPrivileges[i + 1]);
      groups.append("}}}");
    }
    return "{\"version\":1,\"databases\":{\"db\":{\"groups\":{" + groups + "}}}}";
  }

  /** An API-token document of the given tokens: {@code name -> privileges}. */
  private static String tokensDoc(final String... nameAndPrivileges) {
    final StringBuilder tokens = new StringBuilder();
    for (int i = 0; i < nameAndPrivileges.length; i += 2) {
      if (i > 0)
        tokens.append(',');
      tokens.append("{\"name\":\"").append(nameAndPrivileges[i]).append("\",\"permissions\":{\"types\":{\"T\":{\"access\":[\"readRecord\"]");
      if (nameAndPrivileges[i + 1] != null)
        tokens.append(",\"privileges\":").append(nameAndPrivileges[i + 1]);
      tokens.append("}}}}");
    }
    return "{\"version\":1,\"tokens\":[" + tokens + "]}";
  }

  /** A plugin that finds {@code groupsInForce} / {@code tokensInForce} to be the documents in force, as a node with security would. */
  private static RaftHAPlugin pluginInForce(final RaftHAServer raft, final String groupsInForce, final String tokensInForce) {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE, true);
    final RaftHAPlugin plugin = new RaftHAPlugin() {
      @Override
      String groupsInForce() {
        return groupsInForce;
      }

      @Override
      String apiTokensInForce() {
        return tokensInForce;
      }
    };
    plugin.configure(serverWith(configuration), configuration);
    plugin.setRaftHAServer(raft);
    return plugin;
  }

  // A revocation is the operation an incident cannot wait on: whatever the peers are, it is never refused for the privileges that stay
  @Test
  void aTokenRevocationIsNotRefusedBecauseOtherTokensCarryPrivileges() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftHAPlugin plugin = pluginInForce(clusterWhereOnlyThePrivilegesAreWithheld(broker), null,
        tokensDoc("revoked", DENY_SSN, "kept", DENY_READ, "plain", null));

    // `revoked` is gone; `kept` and `plain` keep the privileges they had, which no peer is being given now
    plugin.replicateSecurityApiTokens(tokensDoc("kept", DENY_READ, "plain", null), "fingerprint");

    assertThat(broker.calls("replicateSecurityApiTokens")).hasSize(1);
  }

  @Test
  void theDeletionOfAGroupIsNotRefusedBecauseOtherGroupsCarryPrivileges() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftHAPlugin plugin = pluginInForce(clusterWhereOnlyThePrivilegesAreWithheld(broker),
        groupsDoc(10, "g1", DENY_READ, "g2", DENY_SSN), null);

    plugin.replicateSecurityGroups(groupsDoc(10, "g1", DENY_READ), "fingerprint");

    assertThat(broker.calls("replicateSecurityGroups")).hasSize(1);
  }

  /** Taking a rule away, or all of them, leaves a peer that ignored them as it was. */
  @Test
  void removingAPrivilegeIsNotRefused() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftHAPlugin plugin = pluginInForce(clusterWhereOnlyThePrivilegesAreWithheld(broker),
        groupsDoc(10, "g1", DENY_READ, "g2", DENY_SSN), null);

    plugin.replicateSecurityGroups(groupsDoc(10, "g1", null, "g2", DENY_SSN), "fingerprint");
    plugin.replicateSecurityGroups(groupsDoc(10, "g1", "[]", "g2", "[]"), "fingerprint");

    assertThat(broker.calls("replicateSecurityGroups")).hasSize(2);
  }

  @Test
  void anEditThatLeavesThePrivilegesAloneIsNotRefused() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftHAPlugin plugin = pluginInForce(clusterWhereOnlyThePrivilegesAreWithheld(broker),
        groupsDoc(10, "g1", DENY_READ), null);

    plugin.replicateSecurityGroups(groupsDoc(5, "g1", DENY_READ), "fingerprint");

    assertThat(broker.calls("replicateSecurityGroups")).hasSize(1);
  }

  /** The other side: a rule no peer has been given is refused, whether it is new or a changed one. */
  @Test
  void aPrivilegeThatIsNewOrChangedIsRefused() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftHAPlugin plugin = pluginInForce(clusterWhereOnlyThePrivilegesAreWithheld(broker),
        groupsDoc(10, "g1", DENY_READ, "g2", null), null);

    // a new group's rule, a rule added to a group that had none, and a rule changed
    for (final String document : new String[] { groupsDoc(10, "g1", DENY_READ, "g3", DENY_SSN),
        groupsDoc(10, "g1", DENY_READ, "g2", DENY_SSN), groupsDoc(10, "g1", DENY_SSN, "g2", null) })
      assertThatThrownBy(() -> plugin.replicateSecurityGroups(document, "fingerprint")).as(document)
          .isInstanceOf(ClusterCapabilityNotReadyException.class);

    assertThat(broker.calls("replicateSecurityGroups")).isEmpty();
  }

  /** The same rules a second time are a rule no peer holds yet for that token, whatever the first one is. */
  @Test
  void aTokenGivenTheSamePrivilegesAsAnotherIsRefused() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final RaftHAPlugin plugin = pluginInForce(clusterWhereOnlyThePrivilegesAreWithheld(broker), null,
        tokensDoc("first", DENY_READ));

    assertThatThrownBy(() -> plugin.replicateSecurityApiTokens(tokensDoc("first", DENY_READ, "second", DENY_READ), "fingerprint"))
        .isInstanceOf(ClusterCapabilityNotReadyException.class);

    assertThat(broker.calls("replicateSecurityApiTokens")).isEmpty();
  }

  /** A seed gives the whole document to a peer that holds none of it, so what is in force on the sender is new to that peer. */
  @Test
  void aSeedOfTheDocumentInForceIsRefusedWhileAPeerDoesNotEnforcePrivileges() {
    final FakeRaftTransactionBroker broker = new FakeRaftTransactionBroker();
    final String inForce = groupsDoc(10, "g1", DENY_READ);
    final RaftHAPlugin plugin = pluginInForce(clusterWhereOnlyThePrivilegesAreWithheld(broker), inForce, null);

    assertThatThrownBy(() -> plugin.replicateSecurityGroups(inForce)).isInstanceOf(ClusterCapabilityNotReadyException.class);

    assertThat(broker.calls("replicateSecurityGroups")).isEmpty();
  }

  /** The same rule on another type or group is a rule that place did not have; one rule fewer in an array is only a removal. */
  @Test
  void aPrivilegeIsMatchedByWhereItSitsAndNotByTheArrayItIsIn() {
    final String twoTypes = "{\"databases\":{\"db\":{\"groups\":{\"g\":{\"types\":{\"T\":{\"access\":[\"readRecord\"],\"privileges\":"
        + "[{\"effect\":\"deny\",\"action\":\"readRecord\"},{\"effect\":\"deny\",\"action\":\"deleteRecord\"}]},\"U\":{\"access\":[\"readRecord\"]}}}}}}}";
    final String movedToU = "{\"databases\":{\"db\":{\"groups\":{\"g\":{\"types\":{\"T\":{\"access\":[\"readRecord\"],\"privileges\":"
        + "[{\"effect\":\"deny\",\"action\":\"readRecord\"}]},\"U\":{\"access\":[\"readRecord\"],\"privileges\":"
        + "[{\"effect\":\"deny\",\"action\":\"deleteRecord\"}]}}}}}}}";
    final String oneDropped = "{\"databases\":{\"db\":{\"groups\":{\"g\":{\"types\":{\"T\":{\"access\":[\"readRecord\"],\"privileges\":"
        + "[{\"effect\":\"deny\",\"action\":\"readRecord\"}]},\"U\":{\"access\":[\"readRecord\"]}}}}}}}";

    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(movedToU, twoTypes)).isTrue();
    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(oneDropped, twoTypes)).isFalse();
    // the rule given to a second group, or a second token, is new there
    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(groupsDoc(10, "g1", DENY_READ, "g2", DENY_READ), groupsDoc(10, "g1", DENY_READ)))
        .isTrue();
    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(tokensDoc("a", DENY_READ, "b", DENY_READ), tokensDoc("a", DENY_READ)))
        .isTrue();
    // a revoked token does not move the others
    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(tokensDoc("b", DENY_READ), tokensDoc("a", DENY_SSN, "b", DENY_READ)))
        .isFalse();
  }

  @Test
  void aPrivilegeIsIntroducedOnlyWhenTheDocumentInForceDoesNotHoldIt() {
    final String inForce = groupsDoc(10, "g1", DENY_READ, "g2", DENY_SSN);

    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(inForce, inForce)).isFalse();
    // shifted: the arrays are matched by their content, not by where they sit
    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(groupsDoc(10, "g2", DENY_SSN, "g1", DENY_READ), inForce)).isFalse();
    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(groupsDoc(10, "g2", DENY_SSN), inForce)).isFalse();
    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(groupsDoc(10, "g1", null), inForce)).isFalse();
    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(null, inForce)).isFalse();

    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(groupsDoc(10, "g1", DENY_READ, "g2", DENY_SSN, "g3", DENY_SSN), inForce))
        .isTrue();
    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(inForce, null)).isTrue();
    assertThat(SecurityEntryCapabilityGate.introducesPrivileges(inForce, groupsDoc(10, "g1", null))).isTrue();
  }

  private static RaftHAPlugin pluginOn(final RaftHAServer raft, final boolean gateEnabled) {
    final RaftHAPlugin plugin = new RaftHAPlugin();
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE, gateEnabled);
    plugin.configure(serverWith(configuration), configuration);
    plugin.setRaftHAServer(raft);
    return plugin;
  }

  private static ArcadeDBServer serverWithGate(final boolean enabled) {
    final ContextConfiguration configuration = new ContextConfiguration();
    configuration.setValue(GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE, enabled);
    return serverWith(configuration);
  }

  private static ArcadeDBServer serverWith(final ContextConfiguration configuration) {
    final ArcadeDBServer server = TestServerHelper.unstartedServer((String) null, configuration);
    return server;
  }

  /** A registry holding the answer a node running a build without the capability route actually gives: a 404. */
  private static PeerCapabilityRegistry registryWhereThePeerAnswered404() {
    final PeerCapabilityRegistry registry = new PeerCapabilityRegistry();
    registry.forget(registry.generation(), LAGGING_PEER, "the capability route answered HTTP 404");
    return registry;
  }

  private static final String FINGERPRINT = "0f".repeat(32);

  // Regression for #7509: this build advertises that it reads a security precondition
  @Test
  void thisBuildAdvertisesThatItReadsASecurityPrecondition() {
    // Without this a cluster of nodes that can all read one would never agree to write one.
    assertThat(PeerCapabilities.LOCAL).contains(PeerCapabilities.SECURITY_PRECONDITION);
  }

  // Regression for #7509: the fingerprint is written when no peer is missing the capability
  @Test
  void theFingerprintIsWrittenWhenNoPeerIsMissingTheCapability() {
    assertThat(new RaftHAPlugin().preconditionForPeers(FINGERPRINT, List.of())).isEqualTo(FINGERPRINT);
  }

  // Regression for #7509: the fingerprint is withheld while any peer is missing the capability
  @Test
  void theFingerprintIsWithheldWhileAnyPeerIsMissingTheCapability() {
    assertThat(new RaftHAPlugin().preconditionForPeers(FINGERPRINT, List.of("arcadedb2"))).isNull();
  }

  // Regression for #7509: a submission with no precondition stays without one
  /** A seed carries no fingerprint to begin with, gate or no gate. */
  @Test
  void aSubmissionWithNoPreconditionStaysWithoutOne() {
    assertThat(new RaftHAPlugin().preconditionForPeers(null, List.of())).isNull();
  }

  // Regression for #7509: an unknown peer counts as missing the capability
  /**
   * What "missing" means is the registry's answer, and it is fail-closed: a peer that is unknown - never probed,
   * unreachable, or probed and stale - counts as missing exactly like one that answered without the token. That is
   * what makes the gate safe without an operator sequencing the upgrade by hand.
   */
  @Test
  void anUnknownPeerCountsAsMissingTheCapability() {
    final PeerCapabilityRegistry registry = new PeerCapabilityRegistry();
    final long generation = registry.generation();
    registry.record(generation, "arcadedb0", Set.of(PeerCapabilities.SECURITY_PRECONDITION), "26.10.1");

    assertThat(registry.peersMissing(List.of("arcadedb0"), PeerCapabilities.SECURITY_PRECONDITION)).isEmpty();
    assertThat(registry.peersMissing(List.of("arcadedb0", "arcadedb1"), PeerCapabilities.SECURITY_PRECONDITION))
        .as("a peer that has never advertised anything must not be credited with the capability")
        .containsExactly("arcadedb1");
  }

  // Regression for #7509: a peer that advertises without the token counts as missing it
  @Test
  void aPeerThatAdvertisesWithoutTheTokenCountsAsMissingIt() {
    final PeerCapabilityRegistry registry = new PeerCapabilityRegistry();
    final long generation = registry.generation();
    registry.record(generation, "arcadedb1", Set.of(PeerCapabilities.SCHEMA_DELTA), "26.9.1");

    assertThat(registry.peersMissing(List.of("arcadedb1"), PeerCapabilities.SECURITY_PRECONDITION))
        .containsExactly("arcadedb1");
  }
}
