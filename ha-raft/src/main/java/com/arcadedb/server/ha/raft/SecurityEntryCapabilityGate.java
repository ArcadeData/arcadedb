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
import com.arcadedb.log.LogManager;
import com.arcadedb.security.SecurityDatabaseUser.DATABASE_ACCESS;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ClusterCapabilityNotReadyException;
import com.arcadedb.server.security.ServerSecurity;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Level;

/**
 * Refuses to submit a Raft log entry whose TYPE BYTE a peer of the cluster cannot decode (issue #7511).
 *
 * <h2>Why a refusal and not a fallback</h2>
 *
 * {@link PeerCapabilities} was built for #7219, where the thing being negotiated is an optional trailing section
 * of {@code SCHEMA_ENTRY}: a peer that cannot read it still reads the entry, so the leader has somewhere to
 * degrade to - it ships the whole document and logs. An entry TYPE has no such fallback. Either the entry is
 * written, and {@code ArcadeStateMachine} on the older peer halts the node rather than skip a committed entry it
 * cannot decode (the #4798 rule, and the right rule: skipping would diverge the cluster's security state
 * silently), or the entry is not written at all.
 * <p>
 * So this gate is the only place the choice can be made, and it makes it before anything is submitted: on a
 * refusal nothing reaches the Raft log, nothing halts, and the caller's own state is untouched - the request is
 * reissued unchanged once the last node is upgraded.
 *
 * <h2>Which types need a token</h2>
 *
 * {@link #capabilityFor} is an exhaustive {@code switch} over {@link RaftLogEntryType} with no {@code default},
 * on purpose: adding a tenth constant does not compile until whoever adds it has decided whether a peer has to
 * advertise something before the leader may write one. That is the half of #7511 that outlives #7373 - the issue
 * asked for a mechanism that "would cover the next entry type too", and a switch that fails the build is a
 * stronger guarantee than a sentence in a document.
 *
 * <h2>Every unknown is a no, and what that costs</h2>
 *
 * {@link RaftHAServer#peersMissingCapabilityNow} treats unreachable, never-probed, stale and explicitly-incapable
 * as one answer, because at the transport an old build and an unreachable node ARE one answer: a 404 or a
 * timeout. That is what makes the gate safe, and it is also what makes it strict - a group change, a token
 * revocation or an ALTER DATABASE is refused while any node is DOWN, not only while any node is OLD.
 * {@code arcadedb.ha.securityEntryCapabilityGate} is the escape hatch for an operator who knows, from outside the
 * cluster, that the node that cannot be probed does understand the entry; the refusal names it. It is the escape
 * hatch of the SECURITY entries only ({@link #isOverridable}): a {@code DATABASE_CONFIGURATION_ENTRY} can wait for
 * the peer the way a revocation cannot, so it is refused whatever the setting says (issue #11195).
 * <p>
 * The second cost is latency, and it is wider than the gated operations. The security callers of this gate hold
 * the {@code ServerSecurity} monitor across it, and that monitor is shared with USER administration - so an
 * unreachable peer makes the probe round delay the next {@code createUser} as much as the next group change (PR
 * #7555 review). The ALTER DATABASE caller holds no such monitor and calls the gate before taking its own
 * configuration lock, but its statement thread pays the same bounded probe round. Bounded by {@link PeerCapabilityRegistry#PROBE_TIMEOUT_MS} per peer, paid only when the cached
 * answer is not already a full "yes", and logged at FINE by {@link RaftHAServer#peersMissingCapabilityNow} so the
 * stall is attributable rather than mysterious.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class SecurityEntryCapabilityGate {

  /**
   * How often a refusal is reported per capability. The refusal already travels to the caller as a 409, so this
   * log line exists for the operator who is NOT the caller - the one watching the cluster during a rolling
   * upgrade while somebody's deployment script quietly retries a group change (PR #7555 review). Throttled
   * because such a script retries in a loop and a line per attempt would bury the one that matters; a minute is
   * far shorter than the #7219 delta-withheld throttle because this event is an operator action rather than a
   * per-DDL decision, and so is rare by construction.
   */
  private static final long REFUSAL_LOG_THROTTLE_MS = 60_000L;

  /**
   * When each capability's refusal was last reported. Bounded by construction: the keys can only ever be the
   * tokens {@link #capabilityFor} returns and {@link PeerCapabilities#SECURITY_BACKUP_PERMISSION}, which is a closed set.
   */
  private static final Map<String, Long> LAST_REFUSAL_LOG = new ConcurrentHashMap<>();

  /** The key {@link #backupGrants} files a document under when it names the permission and cannot be parsed. */
  private static final String UNREADABLE_DOCUMENT = "unreadable";

  private SecurityEntryCapabilityGate() {
    // utility class
  }

  /**
   * The capability a peer must advertise before this cluster may write {@code type}, or {@code null} when the
   * type needs none.
   * <p>
   * {@code null} is returned for the types that predate the mechanism, each for a reason that was checked rather
   * than assumed:
   * <ul>
   *   <li>{@code TX_ENTRY}, {@code SCHEMA_ENTRY}, {@code INSTALL_DATABASE_ENTRY}, {@code DROP_DATABASE_ENTRY}
   *       and {@code SECURITY_USERS_ENTRY} (ids 1-5) came in with the Raft HA work itself, so no build that has
   *       ever spoken this protocol fails to decode them. {@code SCHEMA_ENTRY}'s optional delta section is
   *       negotiated separately, by {@link PeerCapabilities#SCHEMA_DELTA}, and degrades rather than refuses.</li>
   *   <li>{@code BOOTSTRAP_FINGERPRINT_ENTRY} (id 6) shipped in 26.5.1 and is written only at first cluster
   *       formation, by {@code BootstrapElection}. It is deliberately NOT gated: refusing it would stop the
   *       cluster forming rather than protect a peer, which is the opposite of what this gate is for.</li>
   * </ul>
   */
  // @VisibleForTesting
  static String capabilityFor(final RaftLogEntryType type) {
    return switch (type) {
      case SECURITY_GROUPS_ENTRY -> PeerCapabilities.SECURITY_GROUPS_ENTRY;
      case SECURITY_API_TOKENS_ENTRY -> PeerCapabilities.SECURITY_API_TOKENS_ENTRY;
      case DATABASE_CONFIGURATION_ENTRY -> PeerCapabilities.DATABASE_CONFIGURATION_ENTRY;
      case TX_ENTRY, SCHEMA_ENTRY, INSTALL_DATABASE_ENTRY, DROP_DATABASE_ENTRY, SECURITY_USERS_ENTRY,
          BOOTSTRAP_FINGERPRINT_ENTRY -> null;
    };
  }

  /**
   * Whether {@code arcadedb.ha.securityEntryCapabilityGate} may switch the gate off for {@code type}. Only the
   * security entries: a token revocation can be urgent in the middle of an incident, whereas every other gated
   * entry (a database configuration change) can wait for the peer, so it has no override (issues #9891, #11195).
   */
  // @VisibleForTesting
  static boolean isOverridable(final RaftLogEntryType type) {
    return type == RaftLogEntryType.SECURITY_GROUPS_ENTRY || type == RaftLogEntryType.SECURITY_API_TOKENS_ENTRY;
  }

  /**
   * Throws unless every peer of the current Raft configuration has proved it can decode {@code type}.
   *
   * @param server the local server, read for {@code arcadedb.ha.securityEntryCapabilityGate}. A {@code null}
   *               server reads the setting's default, which is on: a gate that fails open because a field was
   *               not wired is the failure this class exists to prevent.
   * @param raft   the Raft server whose configuration is asked. Never {@code null} here - the caller has already
   *               refused the submit without one.
   * @param type   the entry type about to be written.
   * @param what   what the caller is replicating, named the way an operator would name it ("group document"), for
   *               the refusal message.
   *
   * @throws ClusterCapabilityNotReadyException when at least one peer has not advertised the capability
   */
  static void requireEveryPeerCanDecode(final ArcadeDBServer server, final RaftHAServer raft,
      final RaftLogEntryType type, final String what) {
    final String capability = capabilityFor(type);
    if (capability == null)
      return;

    if (isOverridable(type) && !gateEnabled(server)) {
      // Throttling would be wrong here: this is not a periodic condition, it is one line per admin operation
      // deliberately performed with the interlock off, and each one is a change that may halt a node.
      LogManager.instance().log(SecurityEntryCapabilityGate.class, Level.WARNING,
          "Replicating the %s with the cluster-capability interlock disabled (%s=false): any peer that cannot "
              + "decode a %s HALTS when it applies this entry, and stays halted until it is upgraded (issue #7511)",
          what, GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE.getKey(), type);
      return;
    }

    final List<String> missing = raft.peersMissingCapabilityNow(capability);
    if (missing.isEmpty())
      return;

    final String message = refusal(what, type, capability, missing, raft.getPeerCapabilityRegistry());

    // Also said in THIS node's log, not only to the caller. The caller may be a deployment script that swallows
    // the 409; the operator watching the rolling upgrade is the one who has to act on it (PR #7555 review).
    if (shouldLogRefusal(capability, System.currentTimeMillis()))
      LogManager.instance().log(SecurityEntryCapabilityGate.class, Level.WARNING, "%s", message);

    // The peers and the token travel as FIELDS as well as in the message: production mode conceals the message
    // (AbstractServerHttpHandler.buildErrorBody drops 'detail'), and a refusal that could not name the lagging
    // node is the silence this issue exists to end (PR #7555 review).
    throw new ClusterCapabilityNotReadyException(message, capability, missing);
  }

  /**
   * Throws when {@code document}, a group or an API-token document, ADDS a grant of the {@code backupDatabase} permission and a
   * peer of the current Raft configuration has not proved it knows that name (issue #11334). The same setting that overrides
   * {@link #requireEveryPeerCanDecode} for these documents overrides this check.
   * <p>
   * Both documents are replicated whole, so a grant made while every node knew the permission travels with every later change.
   * Refusing on its mere presence refused the changes that have nothing to do with it, a token revocation and the removal of
   * access from a group included (issue #15977). What is refused is therefore a grant {@code document} holds and
   * {@code current} does not, see {@link #backupGrants}: a new group or token that carries the permission, the permission added
   * to one that exists, or one moved to another database.
   * <p>
   * <b>What a change that is let through costs.</b> It still ships the whole document, the existing grants with it. A peer
   * that knows the permission's name loses nothing, and a 26.12.1 peer logs and ignores the name. A peer older than that
   * (before issue #14077) installs the document and fails the requests of the users who hold the grant. Such a peer that did
   * not hold the grant yet, a node that joined and whose seed was refused, receives it with the first change let through:
   * that is the price of not making a revocation wait for it.
   *
   * @param current  the document in force on this node, the one {@code document} was derived from, or {@code null} when there
   *                 is none to compare with: a seed, which submits the document in force as it is and so adds nothing by this
   *                 measure while delivering every grant to the peer that joined, or a node whose security is not available.
   *                 Every grant of {@code document} then counts as added
   *
   * @throws ClusterCapabilityNotReadyException when at least one peer has not advertised the capability
   */
  static void requireEveryPeerKnowsThePermissions(final ArcadeDBServer server, final RaftHAServer raft, final String current,
      final String document, final String what) {
    if (!namesBackupPermission(document) || !gateEnabled(server))
      return;

    final Map<String, String> added = backupGrants(document);
    if (current != null)
      for (final String held : backupGrants(current).keySet())
        // An unreadable document in force holds no grant this check can vouch for, so it takes nothing out
        if (!UNREADABLE_DOCUMENT.equals(held))
          added.remove(held);
    if (added.isEmpty())
      return;

    final String capability = PeerCapabilities.SECURITY_BACKUP_PERMISSION;
    final List<String> missing = raft.peersMissingCapabilityNow(capability);
    if (missing.isEmpty())
      return;

    final StringBuilder message = new StringBuilder(512);
    message.append("Refusing to replicate the ").append(what).append(": it grants the '")
        .append(DATABASE_ACCESS.BACKUP_DATABASE.name).append("' permission to ").append(added.values())
        .append(current != null ? ", which the document in force does not, " : " ").append("and peer(s) ").append(missing)
        .append(" have not advertised the '").append(capability)
        .append("' capability, so they may not know that permission and could fail the requests of the users who hold it "
            + "(issue #11334). Nothing was submitted, so nothing has changed anywhere in the cluster.");
    appendUnknownReasons(message, missing, raft.getPeerCapabilityRegistry());
    message.append(" Finish the rolling upgrade - or restore contact with those peers - and reissue this request. Set ")
        .append(GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE.getKey()).append("=false only to submit it anyway.");

    if (shouldLogRefusal(capability, System.currentTimeMillis()))
      LogManager.instance().log(SecurityEntryCapabilityGate.class, Level.WARNING, "%s", message);

    throw new ClusterCapabilityNotReadyException(message.toString(), capability, missing);
  }

  /**
   * Whether the document holds the permission name as a JSON string anywhere. Only the cheap way to tell that a document grants
   * nothing: a database, a group or a token can have this very name, so what it grants is read by {@link #backupGrants}.
   */
  private static boolean namesBackupPermission(final String document) {
    return document != null && document.contains('"' + DATABASE_ACCESS.BACKUP_DATABASE.name + '"');
  }

  /**
   * The grants of the {@code backupDatabase} permission in a group or an API-token document, each under a key that names where
   * it applies, with the words a refusal uses for it. Empty when the document grants none.
   * <p>
   * It reads the two places the evaluator reads, and only those: {@code databases.<database>.groups.<group>.access} of a
   * group document ({@code ServerSecurityDatabaseUser.withDatabaseConfiguration}) and {@code tokens[].permissions.database} of
   * a token document, which {@code ServerSecurity.authenticateByApiToken} turns into the {@code access} of the token's one
   * group. A value of another shape there grants nothing to the evaluator either. The key carries the database beside the
   * group name or the token hash, so a grant moved to another database, {@code *} included, is a new one.
   * <p>
   * A document that names the permission and cannot be parsed is filed under one key, which a document in force never takes
   * out: a grant this walk missed would cost a peer that fails its users, a refusal costs a retry.
   */
  // @VisibleForTesting
  static Map<String, String> backupGrants(final String document) {
    final Map<String, String> grants = new LinkedHashMap<>();
    if (!namesBackupPermission(document))
      return grants;

    final JSONObject root;
    try {
      root = new JSONObject(document);
    } catch (final RuntimeException e) {
      grants.put(UNREADABLE_DOCUMENT, "a document that cannot be read");
      return grants;
    }

    if (root.opt("databases") instanceof final JSONObject databases)
      for (final String database : databases.keySet())
        if (databases.opt(database) instanceof final JSONObject entry && entry.opt("groups") instanceof final JSONObject groups)
          addGroupGrants(grants, database, groups);

    if (root.opt("tokens") instanceof final JSONArray tokens)
      for (int i = 0; i < tokens.length(); i++)
        if (tokens.get(i) instanceof final JSONObject token)
          addTokenGrant(grants, token);

    return grants;
  }

  private static void addGroupGrants(final Map<String, String> grants, final String database, final JSONObject groups) {
    for (final String group : groups.keySet())
      if (groups.opt(group) instanceof final JSONObject definition && grantsBackup(definition.opt("access")))
        grants.put(grantKey("group", database, group), "group '" + group + "' of database '" + database + "'");
  }

  private static void addTokenGrant(final Map<String, String> grants, final JSONObject token) {
    if (token.opt("permissions") instanceof final JSONObject permissions && grantsBackup(permissions.opt("database"))) {
      final Object database = token.opt("database");
      grants.put(grantKey("token", database, token.opt("tokenHash")),
          "API token '" + token.opt("name") + "' of database '" + database + "'");
    }
  }

  /** One key per kind, database and name, written as JSON so that no name can be read as part of another. */
  private static String grantKey(final String kind, final Object database, final Object name) {
    return new JSONArray().put(kind).put(String.valueOf(database)).put(String.valueOf(name)).toString();
  }

  /** Whether {@code access}, the value of an access list, is an array that holds the permission name as a string. */
  private static boolean grantsBackup(final Object access) {
    if (access instanceof final JSONArray names)
      for (int i = 0; i < names.length(); i++)
        if (DATABASE_ACCESS.BACKUP_DATABASE.name.equals(names.get(i)))
          return true;
    return false;
  }

  /**
   * Whether a document this node would seed grants the permission {@link #requireEveryPeerKnowsThePermissions} asks about. A
   * seed is refused for any grant, not for an added one, so this asks the same of the documents in force.
   */
  private static boolean seedNamesBackupPermission(final ArcadeDBServer server) {
    final ServerSecurity security = server != null ? server.getSecurity() : null;
    return security != null && (!backupGrants(security.getGroupsJsonPayload()).isEmpty()
        || !backupGrants(security.getApiTokensJsonPayload()).isEmpty());
  }

  /**
   * The peers {@link #requireEveryPeerCanDecode} is refusing the group and the API-token entries for, empty when it
   * would let both through - including when {@code arcadedb.ha.securityEntryCapabilityGate} has switched it off.
   * <p>
   * For the security seed, which is not a caller of the gate but lives downstream of it: a seed the gate refused is
   * run again once this is empty, and the line that reports the failure names these peers (issue #13447). It answers
   * from the registry the capability monitor fills and never probes, unlike the gate itself: it is asked on the
   * monitor's own thread, right after a round, when the registry is as fresh as a probe would make it.
   */
  static List<String> peersWithholdingSecurityEntries(final ArcadeDBServer server, final RaftHAServer raft) {
    if (!gateEnabled(server))
      return List.of();
    final List<String> groups = raft.peersMissingCapability(capabilityFor(RaftLogEntryType.SECURITY_GROUPS_ENTRY));
    final List<String> tokens = raft.peersMissingCapability(capabilityFor(RaftLogEntryType.SECURITY_API_TOKENS_ENTRY));
    final List<String> permission = seedNamesBackupPermission(server) ?
        raft.peersMissingCapability(PeerCapabilities.SECURITY_BACKUP_PERMISSION) :
        List.of();
    final Set<String> withholding = new LinkedHashSet<>(groups);
    withholding.addAll(tokens);
    withholding.addAll(permission);
    return List.copyOf(withholding);
  }

  /**
   * The refusal an operator reads, built from the peers that withheld the answer and the reason each is unknown.
   * <p>
   * Pure, and separated from the decision above, so the sentence an operator is left holding can be pinned by a
   * test: it is the entire remedy this issue delivers, and a message that named neither the peer nor the setting
   * would leave them exactly where the silent halt did.
   */
  // @VisibleForTesting
  static String refusal(final String what, final RaftLogEntryType type, final String capability,
      final List<String> missingPeers, final PeerCapabilityRegistry registry) {
    final StringBuilder message = new StringBuilder(512);
    message.append("Refusing to replicate the ").append(what)
        .append(": peer(s) ").append(missingPeers)
        .append(" have not advertised the '").append(capability)
        .append("' capability, so they cannot decode a ").append(type)
        .append(" and would HALT on applying it rather than skip a committed entry (issue #7511). Nothing was "
            + "submitted, so nothing has changed anywhere in the cluster.");

    appendUnknownReasons(message, missingPeers, registry);

    message.append(" Finish the rolling upgrade - or restore contact with those peers - and reissue this request; "
        + "it succeeds unchanged once every node advertises the capability, with no sequencing by hand. ");
    if (isOverridable(type))
      message.append("Set ").append(GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE.getKey())
          .append("=false only to submit it anyway, knowing that a peer which genuinely cannot decode it will halt.");
    else
      message.append("There is no setting that overrides this refusal (issue #11195): to proceed while a peer is gone "
          + "for good, remove it from the Raft configuration first.");

    return message.toString();
  }

  private static void appendUnknownReasons(final StringBuilder message, final List<String> peers,
      final PeerCapabilityRegistry registry) {
    for (final String peer : peers) {
      final String reason = registry != null ? registry.unknownReasonOf(peer) : null;
      if (reason != null)
        message.append(" Peer '").append(peer).append("': ").append(reason).append('.');
    }
  }

  /**
   * Whether this refusal of {@code capability} is the one to report, at wall-clock {@code now}.
   * <p>
   * Racy by design: two admin threads crossing the window at the same instant cost one duplicate line, which is a
   * better trade than a lock on a path that is about to throw anyway. Package-private and taking the clock so the
   * decision can be pinned without sleeping.
   */
  // @VisibleForTesting
  static boolean shouldLogRefusal(final String capability, final long now) {
    final Long last = LAST_REFUSAL_LOG.get(capability);
    if (last != null && now - last < REFUSAL_LOG_THROTTLE_MS)
      return false;
    LAST_REFUSAL_LOG.put(capability, now);
    return true;
  }

  /** Drops the throttle state, so one test's refusal cannot suppress the next test's log line. */
  // @VisibleForTesting
  static void resetRefusalLogThrottle() {
    LAST_REFUSAL_LOG.clear();
  }

  /**
   * Reads the interlock off the SERVER configuration, the scope the setting is declared in. Also read by
   * {@code RaftHAPlugin.preconditionEveryPeerCanRead}, whose synchronous probe round the same setting switches off
   * (issue #8109).
   */
  static boolean gateEnabled(final ArcadeDBServer server) {
    if (server == null || server.getConfiguration() == null)
      return GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE.getValueAsBoolean();
    return server.getConfiguration().getValueAsBoolean(GlobalConfiguration.HA_SECURITY_ENTRY_CAPABILITY_GATE);
  }
}
