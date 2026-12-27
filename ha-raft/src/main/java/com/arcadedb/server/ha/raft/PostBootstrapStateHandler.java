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
import com.arcadedb.server.DatabaseIdleCloser.KeepOpen;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.handler.AbstractServerHttpHandler;
import com.arcadedb.server.http.handler.ExecutionResponse;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.server.HttpServerExchange;
import org.apache.ratis.server.protocol.TermIndex;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.logging.Level;

/**
 * {@code POST /api/v1/cluster/bootstrap-state} - peer-to-peer pre-bootstrap state RPC.
 * <p>
 * Issued by the bootstrap leader during first cluster formation
 * (see {@code arcadedb.ha.bootstrapFromLocalDatabase}, issue #4147) to collect each peer's local
 * database state. The response shape per database is:
 * <pre>
 *   {
 *     "databases": [
 *       {
 *         "name": "heimdall",
 *         "fingerprint": "&lt;sha256-hex&gt;",
 *         "lastTxId": 123456
 *       },
 *       ...
 *     ],
 *     "snapshotTerm": 7,
 *     "snapshotIndex": 39707283
 *   }
 * </pre>
 * The leader picks the peer with the highest {@code lastTxId} as the bootstrap source. Mismatched
 * followers reinstall from the leader-shipped full snapshot; subsequent transactions are
 * replicated entry-by-entry by Ratis AppendEntries.
 * <p>
 * A request carrying {@code "namesOnly": true} (issue #15526) is answered with the {@code name} of each database alone
 * and the snapshot marker, and {@code "markerOnly": true} (issue #8374) with the marker alone: neither hashes anything.
 * <p>
 * {@code snapshotTerm}/{@code snapshotIndex} (issue #8360) are this peer's own latest Raft snapshot marker -
 * {@link ArcadeStateMachine#getLatestSnapshotTermIndex()} - and are omitted (absent index -1) when this peer has
 * not taken one yet. A leader-driven install ({@code LeaderSnapshotInstall#installSnapshotFromLeader}) reads them from
 * the leader during the very same reconcile call this RPC already serves, so the follower registers the term the
 * leader will actually send as {@code previous} in its next {@code AppendEntries} (Ratis's
 * {@code LogAppender.getPreviousLog()} falls back to this same marker for an index no longer in the leader's log)
 * instead of approximating it from the term of the NEXT log entry, which differs whenever a term change lands
 * exactly at that boundary and otherwise wedges the follower permanently.
 * <p>
 * Authentication is inherited from {@link AbstractServerHttpHandler}: the standard
 * {@code X-ArcadeDB-Cluster-Token} + {@code X-ArcadeDB-Forwarded-User} pair used by every other
 * peer-to-peer cluster RPC. Authorization is the root check below, which that pair satisfies because peers
 * forward as root.
 */
public class PostBootstrapStateHandler extends AbstractServerHttpHandler {

  /**
   * Request flag (issue #8374): answer with this peer's snapshot marker only, skipping the per-database fingerprints.
   * A snapshot install that needs nothing but the marker would otherwise hash every database on the leader.
   */
  static final String MARKER_ONLY = "markerOnly";

  /**
   * Request flag (issue #15526): answer with the NAMES of this peer's databases and its snapshot marker, skipping the
   * per-database fingerprints. What the auto-acquire reconcile and the presence matrix need: which databases the peer
   * holds, never what they hash to. The fingerprinting answer grows with the data the peer holds (185 s cold for 1,805
   * databases), so a reconcile that asked for it timed out where this answer does not. Each entry carries {@code name}
   * alone; a peer that predates the flag ignores it and answers in full, which every caller still reads.
   */
  static final String NAMES_ONLY = "namesOnly";

  private final RaftHAPlugin plugin;

  public PostBootstrapStateHandler(final HttpServer httpServer, final RaftHAPlugin plugin) {
    super(httpServer);
    this.plugin = plugin;
  }

  /**
   * Every request blocks, so this is the handler-wide answer rather than a per-exchange one (issue #7861): the
   * response is a SHA-256 over every database directory on this node, and computing it may open a database that
   * was deliberately left closed. On an Undertow IO thread - a shared selector - that stalls every other
   * connection multiplexed onto it, the kubelet readiness and liveness probes included, for as long as the
   * hashing takes, which on a large database is not bounded by anything this handler controls.
   * <p>
   * Not already covered by {@code AbstractServerHttpHandler}'s idempotency dispatch, although this is a POST:
   * {@code LeaderDatabaseQuery.fetch} sends no {@code X-ArcadeDB-Request-Id}, so that branch never fires for the
   * one caller this route has.
   */
  @Override
  protected boolean mustExecuteOnWorkerThread() {
    return true;
  }

  @Override
  public ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
      final JSONObject payload) {
    // Root-only, like every other cluster RPC: peers reach this endpoint with the cluster token forwarded
    // as root, so the legitimate caller is unaffected, while an ordinary authenticated user has no business
    // here. Filtering the response by authorization would not be enough - the work itself is the problem,
    // since each call computes a SHA-256 over every database directory on the node and may open a database
    // that was deliberately left closed.
    checkRootUser(user);

    final RaftHAServer raftHAServer = plugin.getRaftHAServer();
    if (raftHAServer == null)
      return new ExecutionResponse(400, new JSONObject().put("error", "Raft HA is not enabled").toString());

    if (payload != null && payload.getBoolean(MARKER_ONLY, false)) {
      final JSONObject response = new JSONObject();
      response.put("databases", new JSONArray());
      response.put("peerId", raftHAServer.getLocalPeerId().toString());
      putSnapshotMarker(response, raftHAServer.getStateMachine());
      return new ExecutionResponse(200, response.toString());
    }

    final ArcadeDBServer server = httpServer.getServer();

    if (payload != null && payload.getBoolean(NAMES_ONLY, false)) {
      final JSONObject response = new JSONObject();
      response.put("databases", localDatabaseNames(server));
      response.put("peerId", raftHAServer.getLocalPeerId().toString());
      putSnapshotMarker(response, raftHAServer.getStateMachine());
      return new ExecutionResponse(200, response.toString());
    }

    // Issue #8605: a leader about to reopen a closed copy a resync could not verify asks about this node's copy of that
    // one database. Answered from the registry, the directory and the persisted applied index alone: nothing is opened
    // or hashed, a closed copy included.
    final String copyOf = payload != null ? payload.getString(UnverifiedClosedCopyCheck.COPY_OF, null) : null;
    if (copyOf != null) {
      try {
        server.checkDatabaseNameIsValid(copyOf);
      } catch (final IllegalArgumentException e) {
        return new ExecutionResponse(400, new JSONObject().put("error", e.getMessage()).toString());
      }
      final ArcadeStateMachine stateMachine = raftHAServer.getStateMachine();
      final JSONObject response = new JSONObject();
      response.put("peerId", raftHAServer.getLocalPeerId().toString());
      response.put(UnverifiedClosedCopyCheck.COPY,
          UnverifiedClosedCopyCheck.localCopyState(server, stateMachine, copyOf).toJSON(copyOf));
      // Whether this node's snapshot endpoint would serve it - registered or closed for idleness, and not quarantined (#8468): what a follower
      // re-verifying a copy asks (issue #8606).
      response.put(UnverifiedClosedCopyCheck.SERVES,
          server.isDatabaseOpenOrIdle(copyOf) && (stateMachine == null || stateMachine.quarantineCause(copyOf) == null));
      return new ExecutionResponse(200, response.toString());
    }

    // Issue #8368: the probe of a running first-formation pass says so, and this is the only local signal a
    // follower gets that a pass is under way before the committed baseline reaches it. Taken before the
    // fingerprints below are computed: the pass is already running, and hashing a large database is not quick.
    // Held for twice the leader's collection budget - the probe arrives inside that budget, and the leader commits
    // or transfers right after it - so a leader that dies mid-pass costs a bounded hold, never a wedged node.
    applyPassMarker(payload, raftHAServer.getStateMachine(),
        2L * server.getConfiguration().getValueAsLong(GlobalConfiguration.HA_BOOTSTRAP_TIMEOUT_MS));

    final JSONArray dbs = localDatabaseStates(server);

    final JSONObject response = new JSONObject();
    response.put("databases", dbs);
    response.put("peerId", raftHAServer.getLocalPeerId().toString());

    // Issue #8360: this peer's own latest Raft snapshot boundary, so a leader-driven install elsewhere in the
    // cluster can register the snapshot it just received under the REAL term of the log entry it covers rather
    // than approximating it from the term of the next log entry. Omitted (not zeroed) when this peer has not
    // taken a Raft snapshot yet, so the caller can tell "no data" from "boundary is at term 0, index 0".
    putSnapshotMarker(response, raftHAServer.getStateMachine());

    return new ExecutionResponse(200, response.toString());
  }

  /**
   * The name of every operator-visible database this node holds, as the {@code databases} array of a
   * {@link #NAMES_ONLY} answer (issue #15526): the registered ones and those closed because nobody used them, the same set {@link #localDatabaseStates} walks and
   * the only ones this node's snapshot endpoint serves. Nothing is opened or hashed, so the answer costs the same
   * whatever the databases hold.
   */
  static JSONArray localDatabaseNames(final ArcadeDBServer server) {
    final JSONArray dbs = new JSONArray();
    for (final String dbName : server.getOpenOrIdleDatabaseNames())
      if (!ArcadeDBServer.isReservedDatabaseName(dbName))
        dbs.put(new JSONObject().put("name", dbName));
    return dbs;
  }

  /**
   * This node's {@code (fingerprint, lastTxId)} for every operator-visible database, as the {@code databases} array of
   * the answer. A database whose state cannot be read is reported with an empty fingerprint and {@code lastTxId -1}.
   * One whose fingerprint was computed over files that may miss a committed page carries
   * {@link BootstrapElection#STATE_SETTLED} {@code false} beside the pair (issue #15924).
   */
  static JSONArray localDatabaseStates(final ArcadeDBServer server) {
    final JSONArray dbs = new JSONArray();
    final long settleDeadline = System.currentTimeMillis() + BootstrapFingerprint.SETTLE_MAX_WAIT_MILLIS;

    for (final String dbName : server.getOpenOrIdleDatabaseNames()) {
      // Reserved internal databases (e.g. ".raft") are not part of the operator-visible state and
      // their fingerprint would be meaningless to a peer that's about to seed itself; skip them.
      if (ArcadeDBServer.isReservedDatabaseName(dbName))
        continue;

      // Hashing a large copy is long and moves no activity count
      try (final KeepOpen ignored = server.getDatabaseIdleCloser().keepOpen(dbName)) {
        // Unwraps to the LocalDatabase under the HA wrapper (same pattern as #4144) and fingerprints the SETTLED copy
        // (issue #8843): the same reading the state machine and the election take of their own state.
        final ArcadeStateMachine.BootstrapBaseline local = ArcadeStateMachine.localBootstrapState(server.getDatabaseForOperator(dbName),
            BootstrapDivergenceCheck.settleBudget(settleDeadline));
        if (local == null)
          continue;

        final JSONObject dbJson = new JSONObject();
        dbJson.put("name", dbName);
        dbJson.put("fingerprint", local.fingerprint());
        dbJson.put("lastTxId", local.lastTxId());
        // Only when it is not (issue #15924): a node that predates the member never sends it, which reads as settled, and
        // one that predates it ignores it. The two existing members keep their meaning, so no capability gates it
        if (!local.settled())
          dbJson.put(BootstrapElection.STATE_SETTLED, false);
        dbs.put(dbJson);
      } catch (final Exception e) {
        // A single broken database must not poison the whole RPC: report it with -1 so the
        // bootstrap leader treats this peer as "no usable state for this db" and falls through to
        // the full-snapshot path.
        LogManager.instance().log(PostBootstrapStateHandler.class, Level.WARNING,
            "Could not compute bootstrap state for '%s': %s", dbName, e.getMessage());
        final JSONObject dbJson = new JSONObject();
        dbJson.put("name", dbName);
        dbJson.put("fingerprint", "");
        dbJson.put("lastTxId", -1L);
        dbJson.put("error", e.getMessage());
        dbs.put(dbJson);
      }
    }
    return dbs;
  }

  private static void putSnapshotMarker(final JSONObject response, final ArcadeStateMachine stateMachine) {
    final TermIndex snapshotTermIndex = stateMachine != null ? stateMachine.getLatestSnapshotTermIndex() : null;
    if (snapshotTermIndex != null) {
      response.put("snapshotTerm", snapshotTermIndex.getTerm());
      response.put("snapshotIndex", snapshotTermIndex.getIndex());
    }
  }

  /**
   * Applies what a first-formation bootstrap pass says about itself in the probe's body (issue #8368) - see
   * {@link BootstrapElection#announcePassBody} and {@link BootstrapElection#concludePassBody} for the two shapes.
   * Every other caller of this route sends {@code {}} (the divergence re-check), {@code {"markerOnly": true}} (the #8374
   * snapshot-marker read) or {@code {"namesOnly": true}} (the database reconciler and the presence matrix, issue
   * #15526), the last two answered before this method runs, and so does a leader that predates this change: none of
   * them holds anything, which leaves a
   * mixed-version cluster exactly as ungated as before rather than wedged.
   * <p>
   * Safe to reach from outside a pass only as far as root can already reach: the route is root-only, the announce
   * is ignored by a node past first formation, and every hold it takes lapses on its own.
   */
  static void applyPassMarker(final JSONObject payload, final ArcadeStateMachine stateMachine, final long holdMs) {
    if (payload == null || stateMachine == null)
      return;
    final String marker = payload.getString(BootstrapElection.PASS_MARKER, null);
    if (marker == null)
      return;
    final String passId = payload.getString(BootstrapElection.PASS_ID, null);
    if (BootstrapElection.PASS_ANNOUNCE.equals(marker))
      stateMachine.announceBootstrapPass(passId, names(payload.getJSONArray(BootstrapElection.PASS_DATABASES, null)),
          holdMs);
    else if (BootstrapElection.PASS_CONCLUDE.equals(marker) && passId != null)
      stateMachine.concludeBootstrapPass(passId, names(payload.getJSONArray(BootstrapElection.PASS_COMMITTED, null)));
  }

  private static List<String> names(final JSONArray array) {
    if (array == null || array.isEmpty())
      return Collections.emptyList();
    final List<String> names = new ArrayList<>(array.length());
    for (int i = 0; i < array.length(); i++) {
      final Object name = array.get(i);
      if (name instanceof String s)
        names.add(s);
    }
    return names;
  }
}
