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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.Dictionary;
import com.arcadedb.engine.NodeLocalFiles;
import com.arcadedb.engine.PageSnapshot;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.engine.timeseries.ListedSealedStore;
import com.arcadedb.engine.timeseries.TimeSeriesCompactionPause;
import com.arcadedb.engine.timeseries.TimeSeriesSealedStore;
import com.arcadedb.exception.PageSnapshotException;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.DatabaseIdleCloser.KeepOpen;
import com.arcadedb.server.LeaderForwardContext;
import com.arcadedb.server.PeerRequest;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.handler.AbstractServerHttpHandler;
import com.arcadedb.server.http.handler.ExecutionResponse;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.server.HttpServerExchange;
import org.apache.ratis.protocol.RaftPeer;

import java.util.Locale;
import javax.net.ssl.HttpsURLConnection;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.zip.CRC32;

/**
 * POST /api/v1/cluster/verify/{database} - verifies database consistency across cluster nodes.
 * <p>
 * On the leader it CRCs every file of the local database and fans the same request out to every other peer,
 * comparing their checksums against its own. On any other node - and on any node serving a query a peer fanned
 * out to it - it answers with its local checksums and nothing else.
 * <p>
 * Both halves of that split matter, because this endpoint's whole job is to tell an operator whether the
 * cluster's copies agree, and both ways of getting it wrong point the same way (issue #6221): a node that
 * compares itself against itself matches on every file and is reported as a peer that <em>agrees</em>, and a
 * fan-out that lands back on the leader fans out again, multiplying by (N-1) per level with a full CRC of the
 * database at each. So every peer is dialled through {@link PeerDialAddress}, a peer with no address of its own
 * is reported as unverified rather than consistent, and the query carries the one-hop marker that stops a node
 * from fanning out a request that was itself fanned out.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class PostVerifyDatabaseHandler extends AbstractServerHttpHandler {
  private static final int     PEER_CONNECT_TIMEOUT_MS = 30_000;
  private static final int     PEER_READ_TIMEOUT_MS    = 60_000;
  private static final int     MAX_PEER_RESPONSE_BYTES = 1024 * 1024; // 1 MB
  /**
   * Response flag saying the checksum map covers the TimeSeries sealed stores (issue #7338). Absent on a build
   * that predates it, which is what lets a leader tell "this peer's sealed store differs" apart from "this peer
   * never checksummed it".
   */
  private static final String  SEALED_STORES_INCLUDED  = "sealedStoresIncluded";
  /**
   * Response flag saying this PARTICULAR answer covers every sealed store, as opposed to
   * {@link #SEALED_STORES_INCLUDED}, which says the build knows how to. Absent means complete; present and false
   * means a store could not be read, or compaction could not be paused to read it against a matching page image,
   * so the answer is silently short of one and must not roll up as agreement (CodeRabbit on PR #7474).
   */
  private static final String  SEALED_STORES_COMPLETE  = "sealedStoresComplete";
  /**
   * Budget for pausing TimeSeries compaction while the sealed stores are paired with the page image. The same 60s
   * FullBackupFormat and SnapshotHttpHandler use, and for the same reason: every holder of the write half is
   * bounded, so a longer wait means something is stuck.
   */
  private static final long    COMPACTION_PAUSE_TIMEOUT_MS = 60_000L;
  /**
   * Test seam (issue #7634): runs on the verifying thread once the local checksums are being read, with the window they
   * are read from, or {@code null} on the flush-suspension fallback.
   */
  static volatile Consumer<PageSnapshot> whileChecksummingForTesting;

  private final RaftHAPlugin    plugin;
  /**
   * Dedicated pool for fanning peer verify calls out in parallel. Cached (threads idle out after
   * 60 s by default) so a rarely-invoked endpoint does not keep N idle threads around; daemon so a
   * process exit is never blocked on it. {@link #close()} shuts it down explicitly on a plugin
   * stop/restart within one JVM, where daemon-ness alone would not prevent a leak (issue #5890).
   */
  private final ExecutorService peerQueryExecutor;

  public PostVerifyDatabaseHandler(final HttpServer httpServer, final RaftHAPlugin plugin) {
    super(httpServer);
    this.plugin = plugin;
    final AtomicInteger threadId = new AtomicInteger();
    this.peerQueryExecutor = Executors.newCachedThreadPool(r -> {
      final Thread t = new Thread(r, "arcadedb-verify-peer-" + threadId.incrementAndGet());
      t.setDaemon(true);
      return t;
    });
  }

  /**
   * Shuts down the peer-query pool. Called by {@link RaftHAPlugin#stopService()} so that a server
   * stop/restart cycle within one JVM does not leak the pool (issue #5890): a fresh
   * {@code PostVerifyDatabaseHandler} (and pool) is otherwise created on every restart while the
   * previous one, and any in-flight peer queries on it, are left running.
   * <p>
   * Not instantaneous: {@code shutdownNow()} interrupts pool threads, but a thread blocked in
   * {@link java.net.HttpURLConnection}'s blocking socket read is not woken by {@code Thread.interrupt()},
   * so an in-flight peer query can still linger up to {@code PEER_READ_TIMEOUT_MS} after this returns.
   * Harmless (daemon threads, no new work accepted), just not immediate.
   */
  void close() {
    peerQueryExecutor.shutdownNow();
  }

  /**
   * Whether the server accepts {@code databaseName} as the name of a database: the rule of every HA endpoint that reads a name
   * from its path (verify, resync, accept-copy), which is the server's own ({@link ArcadeDBServer#checkDatabaseNameIsValid}) and
   * no stricter one (issue #15643). A rule of their own refused the names the server lets a database be created under (a space,
   * a {@code #}, a {@code ;}, a {@code %}, a letter outside ASCII), so such a database replicated and could not be verified,
   * resynced or accepted. What is still refused is what the server refuses everywhere: an empty name, a path separator, a
   * {@code ..}, a null byte, a {@code *}, and a name that resolves outside the databases directory.
   */
  static boolean isServedDatabaseName(final ArcadeDBServer server, final String databaseName) {
    try {
      server.checkDatabaseNameIsValid(databaseName);
      return true;
    } catch (final IllegalArgumentException e) {
      return false;
    }
  }

  @Override
  protected boolean mustExecuteOnWorkerThread() {
    return true;
  }

  @Override
  public ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user,
      final JSONObject payload) {
    checkRootUser(user);

    final RaftHAServer raftHAServer = plugin.getRaftHAServer();
    if (raftHAServer == null)
      return new ExecutionResponse(400, "{ \"error\" : \"Raft HA is not enabled\"}");

    // Extract database name from path: /api/v1/cluster/verify/{database}
    final String path = exchange.getRelativePath();
    // The name as it was sent, never trimmed: ' a' is not 'a' (issues #15630, #15643)
    final String databaseName = path.startsWith("/") ? path.substring(1) : path;

    if (databaseName.isEmpty())
      return new ExecutionResponse(400, "{ \"error\" : \"Database name is required in path\"}");

    final var server = httpServer.getServer();
    if (!isServedDatabaseName(server, databaseName))
      return new ExecutionResponse(400, "{ \"error\" : \"Invalid database name\"}");

    if (!server.isDatabaseOpenOrIdle(databaseName))
      // Built as JSON: a name the server accepts can hold a quote
      return new ExecutionResponse(404, new JSONObject().put("error", "Database '" + databaseName + "' not found").toString());

    // Compute local checksums with file type categorization
    final JSONObject localChecksums = new JSONObject();
    final JSONArray localFiles = new JSONArray();
    final boolean sealedStoresCovered;
    // Reading every file is long and moves no activity count (issue #15621)
    try (final KeepOpen ignored = server.getDatabaseIdleCloser().keepOpen(databaseName)) {
      sealedStoresCovered = computeLocalChecksums((DatabaseInternal) server.getDatabaseForOperator(databaseName), localChecksums,
          localFiles);
    }

    final JSONObject response = new JSONObject();

    // Non-leader, or a query a peer already fanned out to us: return local checksums only.
    //
    // The marker is the bound the address checks cannot provide (issue #6221). A resolved peer address can name a
    // real node that is not the one meant - which no local self-check can see - and if that node is a leader it
    // fans out again, multiplying by (N-1) per level and CRC-ing every byte of the database before each fan-out.
    // Honored only on a request that authenticated with the cluster token, so a client cannot use it to suppress
    // a verify of its own; that is the same gate, and the same header, the write-forward paths use, because it
    // states the same thing: a peer already relayed this request, so this node answers it rather than relaying it
    // on.
    if (LeaderForwardContext.isAlreadyForwarded() || !raftHAServer.isLeader()) {
      response.put("localChecksums", localChecksums);
      response.put("files", localFiles);
      response.put("localServer", server.getServerName());
      // Tells the asking leader that this map covers the TimeSeries sealed stores (issue #7338). A peer on a
      // build that predates that omits the flag, and the comparison below then leaves its sealed files out
      // instead of reporting every one of them MISSING - a rolling upgrade must not make the divergence
      // detector cry divergence over a file the other side was never asked to checksum.
      //
      // Deliberately still true when coverage was INCOMPLETE, and the second flag says so separately. The two
      // are different statements - "my build checksums sealed stores" against "this particular answer covers
      // them" - and folding a transient read failure into the version marker would make this peer read as an
      // older build, which is the one thing the marker exists to identify.
      response.put(SEALED_STORES_INCLUDED, true);
      if (!sealedStoresCovered)
        response.put(SEALED_STORES_COMPLETE, false);
      return new ExecutionResponse(200, response.toString());
    }

    final JSONObject result = new JSONObject();
    result.put("database", databaseName);
    result.put("files", localFiles);
    result.put("localServer", server.getServerName());
    result.put("localPeerId", raftHAServer.getLocalPeerId().toString());
    result.put("localChecksums", localChecksums);

    // Fan out peer queries in parallel so wall-clock latency is max(peer) not sum(peers).
    // Each queryPeer call catches its own exceptions and returns an error JSONObject, so the
    // futures themselves never fail; join() below is safe.
    final List<CompletableFuture<JSONObject>> futures = new ArrayList<>();
    final boolean useSsl = server.getConfiguration().getValueAsBoolean(GlobalConfiguration.NETWORK_USE_SSL);
    for (final RaftPeer peer : raftHAServer.knownPeers()) {
      // This node is not a peer of itself: skipped here rather than refused in queryPeer so it is absent from the
      // report instead of listed as a peer that could not be verified. Every OTHER peer is dialled through the
      // guard, because an id that is not ours says nothing about where the address resolved for it points.
      if (peer.getId().equals(raftHAServer.getLocalPeerId()))
        continue;
      futures.add(submitPeerQuery(raftHAServer, peer, databaseName, localChecksums, user, useSsl));
    }

    final JSONArray peerResults = new JSONArray();
    for (final CompletableFuture<JSONObject> f : futures) {
      try {
        peerResults.put(f.join());
      } catch (final CompletionException | CancellationException e) {
        final Throwable cause = e.getCause() != null ? e.getCause() : e;
        final JSONObject err = new JSONObject();
        err.put("status", "ERROR");
        err.put("error", "peer query failed: " + cause.getMessage());
        peerResults.put(err);
      }
    }

    result.put("peers", peerResults);

    // Three outcomes, not two: a peer this node could not compare against is not a peer that agrees with it
    // (issue #6221). Rolling an unverified peer up as ALL_CONSISTENT hands the operator a clean bill of health
    // from the divergence detector at the moment they are asking precisely because they suspect divergence, and
    // rolling it up as INCONSISTENCY_DETECTED sends them looking for a divergence nobody has observed. The
    // distinction is in the peer entries either way; overallStatus is what alerting keys on.
    boolean anyMismatch = false;
    boolean anyUnverified = false;
    for (int i = 0; i < peerResults.length(); i++) {
      final JSONObject peerResult = peerResults.getJSONObject(i);
      final String peerStatus = peerResult.getString("status", "ERROR");
      if ("INCONSISTENT".equals(peerStatus))
        anyMismatch = true;
      else if (!"CONSISTENT".equals(peerStatus))
        anyUnverified = true;
      else if (peerResult.has("uncomparedSealedStores") || peerResult.has("incompleteSealedStores"))
        // A CONSISTENT that did not compare every sealed store is a weaker statement than one that did, and
        // rolling it up as ALL_CONSISTENT hands an operator a clean bill of health from the divergence detector
        // at the moment they are asking precisely because they suspect divergence (CodeRabbit on PR #7474).
        anyUnverified = true;
    }

    // This node's OWN answer can be short of a sealed store too - an unreadable file, or a compaction pause it
    // could not take - and then no peer comparison can be complete, because the leader compares its own keys.
    if (!sealedStoresCovered) {
      anyUnverified = true;
      result.put("incompleteSealedStores", true);
    }

    result.put("overallStatus", anyMismatch ? "INCONSISTENCY_DETECTED"
        : anyUnverified ? "VERIFICATION_INCOMPLETE" : "ALL_CONSISTENT");
    response.put("result", result);
    return new ExecutionResponse(200, response.toString());
  }

  /**
   * Submits a peer query to {@link #peerQueryExecutor}. {@code stopService()}/a repeated {@code registerAPI()}
   * call can shut the pool down concurrently with an in-flight request (issue #5890 follow-up: closing the
   * pool introduced this narrow race, which could not happen while it leaked); {@code ExecutorService.execute()}
   * then throws {@link RejectedExecutionException} synchronously, before {@code queryPeer} ever runs. Catching
   * it here and degrading to a completed ERROR future keeps that one peer's failure inside the normal
   * per-peer error reporting instead of aborting the whole request with an uncaught exception. Package-private
   * for unit testing.
   */
  CompletableFuture<JSONObject> submitPeerQuery(final RaftHAServer raftHAServer, final RaftPeer peer, final String databaseName,
      final JSONObject localChecksums, final ServerSecurityUser user, final boolean useSsl) {
    try {
      return CompletableFuture.supplyAsync(
          () -> queryPeer(raftHAServer, peer, databaseName, localChecksums, user, useSsl), peerQueryExecutor);
    } catch (final RejectedExecutionException e) {
      final JSONObject err = new JSONObject();
      err.put("peerId", peer.getId().toString());
      err.put("status", "ERROR");
      err.put("error", "peer query rejected: server is stopping");
      return CompletableFuture.completedFuture(err);
    }
  }

  /**
   * Queries a single peer for its checksums and compares them against the leader's. Always returns
   * a JSONObject describing the outcome (CONSISTENT, INCONSISTENT, or ERROR); never throws so the
   * caller can safely join on the CompletableFuture.
   * <p>
   * The address it dials is the guarded one (issue #6221). The best-effort {@code getPeerHttpAddress} is still
   * what the report shows - an operator diagnosing the refusal needs to see the address that was refused - but it
   * is not dialled: on a cluster whose nodes share a host and declare no {@code http} port it is this node's own,
   * and comparing this node against itself matches on every file and is reported as the peer agreeing.
   */
  private JSONObject queryPeer(final RaftHAServer raftHAServer, final RaftPeer peer, final String databaseName,
      final JSONObject localChecksums, final ServerSecurityUser user, final boolean useSsl) {
    final JSONObject peerResult = new JSONObject();
    peerResult.put("peerId", peer.getId().toString());
    final String peerHttpAddr = raftHAServer.getPeerHttpAddress(peer.getId());
    peerResult.put("httpAddress", peerHttpAddr);

    final PeerDialAddress dial = PeerDialAddress.resolve(raftHAServer, peer.getId(), "peer");
    if (dial.refused()) {
      peerResult.put("status", "ERROR");
      peerResult.put("error", "not verified: " + dial.refusal());
      return peerResult;
    }

    try {
      // Peers only advertise their plain HTTP port; the HTTPS listener (when SSL is enabled) binds a
      // separate port. Forcing an https scheme onto the plain HTTP port fails with "Unsupported or
      // unrecognized SSL message" (issue #4470). When SSL is enabled, prefer the peer's resolved HTTPS
      // endpoint (explicit 5th field of HA_SERVER_LIST, or derived from the local HTTPS port);
      // otherwise fall back to plain HTTP on the always-present HTTP listener. Both endpoints come from the
      // guard: the HTTPS one is read from a different field of the server list, with its own derive fallback
      // onto THIS node's HTTPS port, so a cluster that declares distinct http ports and omits the https ones
      // passes the HTTP check with every peer's HTTPS endpoint still collapsed onto our own. A withheld HTTPS
      // address arrives here as null and takes the same route an absent one always has (issue #6221).
      String endpoint = dial.httpAddress();
      boolean https = false;
      if (useSsl && dial.httpsAddress() != null) {
        endpoint = dial.httpsAddress();
        https = true;
      }

      final String url = (https ? "https" : "http") + "://" + endpoint
          + "/api/v1/cluster/verify/" + PeerRequest.pathSegment(databaseName);
      // The initiating user's identity is forwarded so that authorization on the peer evaluates against the actual
      // caller (the same substitution LeaderCommandForwarder makes for a session token), together with the token or not
      // at all; and a plain dial on an SSL cluster is said, like every other peer dial (issue #9999).
      final String clusterToken = raftHAServer.getClusterToken();
      final HttpURLConnection conn = PeerRequest.openConnection(url, useSsl, PostVerifyDatabaseHandler.class,
          "asking it to verify database '" + databaseName + "'", clusterToken, user.getName());
      // Validate the peer certificate against the configured trust store, consistent with the
      // snapshot download path.
      if (conn instanceof HttpsURLConnection httpsConn)
        httpsConn.setSSLSocketFactory(SnapshotInstaller.buildSSLContext(httpServer.getServer()).getSocketFactory());
      try {
        conn.setRequestMethod("POST");
        conn.setRequestProperty("Content-Type", "application/json");
        conn.setConnectTimeout(PEER_CONNECT_TIMEOUT_MS);
        conn.setReadTimeout(PEER_READ_TIMEOUT_MS);

        if (PeerRequest.hasToken(clusterToken))
          // One hop, whatever this address turns out to name: the node that serves this query answers with its
          // own checksums instead of fanning out again (issue #6221). Set only with the token because the
          // marker is only honored on a token-authenticated request.
          conn.setRequestProperty(LeaderForwardContext.FORWARDED_TO_LEADER_HEADER, "true");

        conn.setDoOutput(true);
        try (final var os = conn.getOutputStream()) {
          os.write("{}".getBytes(StandardCharsets.UTF_8));
        }

        if (conn.getResponseCode() == 200) {
          final String body;
          try (final var in = conn.getInputStream()) {
            final byte[] bytes = in.readNBytes(MAX_PEER_RESPONSE_BYTES);
            if (bytes.length == MAX_PEER_RESPONSE_BYTES && in.read() != -1) {
              peerResult.put("status", "ERROR");
              peerResult.put("error", "Peer response exceeds " + MAX_PEER_RESPONSE_BYTES + " bytes limit");
              return peerResult;
            }
            body = new String(bytes, StandardCharsets.UTF_8);
          }
          final JSONObject peerResponse = new JSONObject(body);

          if (peerResponse.has("localChecksums")) {
            final JSONObject remoteChecksums = peerResponse.getJSONObject("localChecksums");
            // See SEALED_STORES_INCLUDED: an older peer's map holds no .ts.sealed entry because its build never
            // put one there, which is not the same statement as "that file differs".
            final boolean peerCoversSealedStores = peerResponse.getBoolean(SEALED_STORES_INCLUDED, false);
            int skippedSealedStores = 0;

            int matchCount = 0;
            int mismatchCount = 0;
            final JSONArray mismatches = new JSONArray();

            for (final String fileName : localChecksums.keySet()) {
              if (!peerCoversSealedStores && fileName.endsWith(TimeSeriesSealedStore.FILE_EXTENSION)) {
                skippedSealedStores++;
                continue;
              }
              final long localCrc = localChecksums.getLong(fileName);
              if (remoteChecksums.has(fileName)) {
                final long remoteCrc = remoteChecksums.getLong(fileName);
                if (localCrc == remoteCrc)
                  matchCount++;
                else {
                  mismatchCount++;
                  mismatches.put(new JSONObject()
                      .put("file", fileName)
                      .put("type", categorizeFile(fileName))
                      .put("localChecksum", localCrc)
                      .put("remoteChecksum", remoteCrc));
                }
              } else {
                mismatchCount++;
                mismatches.put(new JSONObject()
                    .put("file", fileName)
                    .put("type", categorizeFile(fileName))
                    .put("localChecksum", localCrc)
                    .put("remoteChecksum", "MISSING"));
              }
            }

            peerResult.put("status", mismatchCount == 0 ? "CONSISTENT" : "INCONSISTENT");
            peerResult.put("matchingFiles", matchCount);
            peerResult.put("mismatchedFiles", mismatchCount);
            if (mismatchCount > 0)
              peerResult.put("mismatches", mismatches);
            // Said rather than silently done: a CONSISTENT that did not compare the sealed stores is a weaker
            // statement than one that did, and an operator running a verify during a rolling upgrade is entitled
            // to know which of the two they got.
            if (skippedSealedStores > 0)
              peerResult.put("uncomparedSealedStores", skippedSealedStores);
            // The peer checksums sealed stores but says THIS answer did not cover them all, which is a different
            // statement from the legacy-build case above and is reported as its own field.
            if (peerCoversSealedStores && !peerResponse.getBoolean(SEALED_STORES_COMPLETE, true))
              peerResult.put("incompleteSealedStores", true);
          } else {
            peerResult.put("status", "ERROR");
            peerResult.put("error", "peer response missing 'localChecksums'");
          }
        } else {
          peerResult.put("status", "ERROR");
          peerResult.put("error", "HTTP " + conn.getResponseCode());
        }
      } finally {
        conn.disconnect();
      }
    } catch (final Exception e) {
      peerResult.put("status", "ERROR");
      peerResult.put("error", e.getMessage());
    }
    return peerResult;
  }

  /**
   * CRCs the TimeSeries sealed stores, which NEITHER of this handler's enumerations can reach (issue #7338).
   * <p>
   * Both paths above are file-list-oriented - the snapshot's own file list, or {@code FileManager.getFiles()} -
   * and {@code TimeSeriesSealedStore} opens {@code <base>.ts.sealed} with raw {@code RandomAccessFile}/
   * {@code FileChannel} I/O and never registers it as a {@code ComponentFile}, so it is in neither. It was
   * therefore never checksummed and never compared, which is exactly the wrong file to omit from a divergence
   * detector: the sealed store is replicated OUT OF BAND, by {@code ArcadeStateMachine.applySealedBlobs} rather
   * than by the page WAL (issue #4382), so it is the side channel a verify exists to police. A follower whose
   * sealed store failed to install, installed a stale slice sequence, or was repaired by hand reported a fully
   * matching checksum set while holding different historical samples from the leader.
   * <p>
   * Read raw off the disk, the same way {@code SnapshotManager.computeFileChecksums} - the directory-oriented
   * twin that serves {@code /checksums} - has always read them. That is consistent whatever the page image came
   * from: a sealed store is replaced as a whole file by an atomic rename, so the path always resolves to a
   * complete file, and it is covered by no window on either path.
   * <p>
   * A file that disappears between the listing and the read does not fail the verify, but it is REPORTED, which
   * is the difference from how the page files above are treated. A missing page file is the same on every node; a
   * sealed store this node could not read leaves its answer silently short of one, and a leader comparing only
   * its own checksum keys would report that as agreement.
   * <p>
   * The same goes for a store whose path names a DIFFERENT file by the time it is read - a TimeSeries type dropped
   * and recreated under the same name after t0 (issue #8738): its bytes read cleanly but describe nothing at t0, so
   * they are left out and the answer says it is short of them.
   *
   * <p>
   * The LISTING is a separate step, {@link #listSealedStores}, because on the window path it has to be taken in the
   * same read-locked frame as the window's t0 while the bytes are read after that lock is released (issue #7634).
   *
   * @param sealedFiles the listing {@link #listSealedStores} returned; {@code null} when the directory could not be
   *                    listed
   *
   * @return {@code false} when the directory could not be listed or any sealed store could not be read, so the
   * caller can say the answer does not cover them rather than implying it does
   */
  private static boolean collectSealedStores(final JSONObject checksums, final JSONArray files,
      final DatabaseInternal db, final List<ListedSealedStore> sealedFiles) {
    if (sealedFiles == null) {
      LogManager.instance().log(PostVerifyDatabaseHandler.class, Level.WARNING,
          "Could not list the database directory of '%s' to checksum its TimeSeries sealed stores", null, db.getName());
      return false;
    }

    boolean complete = true;
    for (final ListedSealedStore sealedFile : sealedFiles)
      try {
        final SealedImage image = readSealedImage(sealedFile);
        collectFileInfo(checksums, files, sealedFile.name(), image.crc(), image.size());
      } catch (final Exception e) {
        // Reported rather than swallowed. A page file that cannot be read is skipped silently above, and that is
        // survivable there because the page enumeration is the same on every node; a sealed store that cannot be
        // read is NOT, because this node then answers a checksum set that silently omits it while still claiming
        // to cover sealed stores - a leader comparing only its own keys would roll that up as ALL_CONSISTENT.
        LogManager.instance().log(PostVerifyDatabaseHandler.class, Level.WARNING,
            "Could not checksum the TimeSeries sealed store '%s' of database '%s': %s", null, sealedFile.name(),
            db.getName(), e.getMessage());
        complete = false;
      }
    return complete;
  }

  /**
   * Lists the TimeSeries sealed stores of {@code db} with the identity of each file at this moment, or returns
   * {@code null} when the directory cannot be listed. The identity is what lets the read, taken later, tell the listed
   * file from a same-named one that replaced it (issue #8738).
   * <p>
   * {@code listSealedFiles} turns an unreadable directory into an EMPTY array, which reads exactly like "this database
   * has no sealed store" - and the difference decides whether this answer covers them. The ...OrNull variant keeps
   * that distinction while still listing the directory ONCE (code review on PR #7474).
   */
  static List<ListedSealedStore> listSealedStores(final DatabaseInternal db) {
    // #14339: not the sealed file of a dropped type that is still on disk and that the schema no longer names, which the snapshot ship
    // leaves out too: a follower installed from it does not have it
    return ListedSealedStore.listOrNull(new File(db.getDatabasePath()), db.getSchema().getEmbedded().getPublishedDropPaths());
  }

  /** One sealed store's checksum and the number of bytes it was computed over. */
  private record SealedImage(long crc, long size) {
  }

  /**
   * CRC32 of a whole file and the size of what was CRC'd, from ONE open handle and streamed so a multi-gigabyte
   * sealed store never lands in heap.
   * <p>
   * The two travel together deliberately (CodeRabbit on PR #7474). Taking the size from {@code File.length()}
   * instead is a SECOND resolution of the path, and a sealed store is replaced by an ATOMIC RENAME - so the two
   * reads can land on different versions and the pair reports a checksum of one beside the size of another:
   * individually correct values describing no file that ever existed, in a report whose whole purpose is to be
   * compared with another node's. Counting the bytes actually read cannot disagree with the checksum computed
   * over them.
   * <p>
   * The compaction pause this handler holds narrows which renames can land here but does not remove them: a
   * repair of a type whose engine never loaded takes no shard lock (issue #7475), and nothing at all excludes an
   * operator replacing the file by hand - which, on an endpoint whose job is to detect exactly that, is not a
   * case to reason away.
   * <p>
   * Checked against the identity the file had when it was listed, before and after the read (issue #8738): the path
   * resolving to a complete file is not the same as it resolving to the LISTED one.
   */
  private static SealedImage readSealedImage(final ListedSealedStore file) throws IOException {
    final CRC32 crc = new CRC32();
    final byte[] buffer = new byte[8192];
    long size = 0;
    try (final FileInputStream in = file.open()) {
      int read;
      while ((read = in.read(buffer)) != -1) {
        crc.update(buffer, 0, read);
        size += read;
      }
    }
    file.verifyUnchanged(size);
    return new SealedImage(crc.getValue(), size);
  }

  /**
   * Records one file's checksum in both shapes the response carries: the flat map peers compare, and the detail list. A dictionary
   * is recorded under the format label every build knows: two nodes holding the same bytes can disagree on it (issue #12234).
   */
  private static void collectFileInfo(final JSONObject checksums, final JSONArray files, final String fileName, final long crc,
      final long size) {
    final String name = Dictionary.comparableFileName(fileName);
    checksums.put(name, crc);

    final JSONObject fileInfo = new JSONObject();
    fileInfo.put("name", name);
    fileInfo.put("checksum", crc);
    fileInfo.put("size", size);
    fileInfo.put("type", categorizeFile(name));
    files.put(fileInfo);
  }

  private static String categorizeFile(final String fileName) {
    if (fileName == null) return "unknown";
    final String lower = fileName.toLowerCase(Locale.ROOT);
    // Ahead of the "index" arm: a sealed store IS a block index over compacted samples, and a name like
    // "cpu_index_shard_0.ts.sealed" would otherwise be reported to an operator as an index file (issue #7338).
    if (lower.endsWith(TimeSeriesSealedStore.FILE_EXTENSION))
      return "timeseries";
    if (lower.endsWith(".json") || "configuration".equals(lower) || lower.contains("schema"))
      return "config";
    if (lower.contains("index") || lower.contains(".idx") || lower.contains(".ridx") || lower.contains(".notunique")
        || lower.contains(".unique") || lower.contains(".dictionary"))
      return "index";
    if (lower.contains("bucket") || lower.contains(".pcf"))
      return "bucket";
    return "data";
  }

  /**
   * CRCs every file of the local database into the two shapes the response carries. Package-private so the
   * enumeration can be asserted without an HTTP exchange or a Raft cluster - which is how {@code .ts.sealed}
   * came to be missing from it unnoticed (issue #7338).
   * <p>
   * <b>TimeSeries compaction is paused for the whole collection</b> (CodeRabbit on PR #7474, the same tear class
   * as issues #7280 and #7337). The page files are fixed at a point in time - the window's t0, or the flush
   * suspension - while {@code .ts.sealed} is read live off the disk, so a compaction landing between the two
   * pairs a post-swap sealed image with a page image whose mutable bucket still holds the same samples. In a
   * backup that restores as duplicates; here it is a checksum set that never described one state of this
   * database, which is worse than useless to a detector whose whole job is to compare it with another node's.
   * <p>
   * Taken OUTSIDE {@code executeInReadLock} and outside the flush suspension, for the two reasons
   * {@code FullBackupFormat.pauseCompaction} sets out: compaction's own order is compaction-lock-then-database-
   * lock, and a compaction in its commit phase cannot finish while this thread holds a suspension.
   * <p>
   * A pause that cannot be taken degrades rather than failing the verify - the page half of the answer is still
   * worth having - but it is reported as incomplete sealed-store coverage rather than passed off as a full one.
   * <p>
   * Both page-file enumerations skip an index-compaction temporary (#7955). This handler reads the REGISTERED files
   * rather than the directory, so none of the scratch families {@code SnapshotManager.isNodeLocalFileName}
   * excludes can reach it - a {@code .tmp} or a {@code .ts.sealed.incoming} is never a {@code ComponentFile}. A
   * {@code temp_*} compaction output is the one exception: {@code PaginatedComponent}'s constructor registers it,
   * so it is in {@code getFiles()} and in every window opened while the compaction runs, and only on the node doing
   * the compacting. Left in, it is a key the peer cannot have, which this handler reports as INCONSISTENT.
   *
   * @return {@code false} when the sealed stores are not fully covered by this answer
   */
  boolean computeLocalChecksums(final DatabaseInternal db, final JSONObject localChecksums, final JSONArray localFiles) {
    TimeSeriesCompactionPause pause = null;
    try {
      pause = TimeSeriesCompactionPause.acquire(db, COMPACTION_PAUSE_TIMEOUT_MS);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not pause TimeSeries compaction for the verify of database '%s' (%s): the sealed stores are left "
              + "out of this answer rather than paired with a page image they may not belong to", null, db.getName(),
          e.getMessage());
    }

    try (final TimeSeriesCompactionPause held = pause) {
      return computeLocalChecksums(db, localChecksums, localFiles, held != null);
    }
  }

  private boolean computeLocalChecksums(final DatabaseInternal db, final JSONObject localChecksums,
      final JSONArray localFiles, final boolean compactionPaused) {
    // #6075: CRC THE FILES THROUGH A POINT-IN-TIME SNAPSHOT INSTEAD OF FREEZING THEM WITH A FLUSH SUSPENSION. A
    // VERIFY OF A LARGE DATABASE READS EVERY BYTE OF EVERY FILE, SO THE OLD PATH THROTTLED WRITERS FOR ITS WHOLE
    // DURATION AND POSTPONED INDEX COMPACTION WITH THEM. THE CHECKSUM IS BYTE-FOR-BYTE THE SAME VALUE, SO A PEER
    // STILL ON THE FALLBACK PATH COMPARES EQUAL
    if (db.getConfiguration().getValueAsBoolean(GlobalConfiguration.PAGE_SNAPSHOT_ENABLED)) {
      final WindowImage image = openWindowImage(db, compactionPaused);
      if (image != null) {
        // COLLECTED ASIDE AND MERGED ONLY ON SUCCESS: A WINDOW INVALIDATED HALFWAY THROUGH MUST NOT LEAVE THE
        // RESPONSE HOLDING A MIX OF SNAPSHOT AND FALLBACK CHECKSUMS
        final JSONObject snapshotChecksums = new JSONObject();
        final JSONArray snapshotFiles = new JSONArray();
        try (final PageSnapshot snapshot = image.snapshot()) {
          runChecksummingHook(snapshot);
          for (final PageSnapshot.SnapshotFile file : snapshot.getFiles())
            try {
              // #7955: AN INDEX COMPACTION IN FLIGHT HAS A REGISTERED temp_* COMPONENT FILE, SO THE WINDOW CARRIES
              // IT - AND ONLY THE NODE THAT HAPPENS TO BE COMPACTING HAS ONE. SEE isTemporaryFileName
              if (isNotCompared(file.fileName()))
                continue;
              collectFileInfo(snapshotChecksums, snapshotFiles, file.fileName(), snapshot.calculateChecksum(file.fileId()),
                  file.size());
            } catch (final PageSnapshotException e) {
              throw e;
            } catch (final Exception e) {
              // skip files that cannot be checksummed (e.g. in-flight creation)
              // NOT NAMED IN THE ANSWER, UNLIKE /checksums' unreadableFiles (#7956). THAT ENDPOINT SCANS THE
              // DIRECTORY, SO IT RACES A FILE DROPPED BETWEEN THE LISTING AND THE READ AND HAS TO SAY WHICH ONE
              // IT MISSED; THIS ONE ENUMERATES THE REGISTRY, WHERE A FILE THAT IS ABSENT IS ABSENT ON EVERY
              // NODE. THE FILES THAT ARE NOT IN THE REGISTRY - THE SEALED STORES - ARE REPORTED, BY
              // collectSealedStores (#7338)
            }

          final boolean sealedStoresCovered =
              compactionPaused && collectSealedStores(snapshotChecksums, snapshotFiles, db, image.sealedFiles());

          for (final String name : snapshotChecksums.keySet())
            localChecksums.put(name, snapshotChecksums.getLong(name));
          for (int i = 0; i < snapshotFiles.length(); i++)
            localFiles.put(snapshotFiles.getJSONObject(i));
          return sealedStoresCovered;
        } catch (final PageSnapshotException e) {
          LogManager.instance().log(this, Level.WARNING,
              "Point-in-time snapshot unusable for the verify of database '%s' (%s): falling back to suspending the page flush",
              null, db.getName(), e.getMessage());
        }
      }
    }

    // THE FALLBACK KEEPS THE READ LOCK OVER THE WHOLE READ (#7634): THE PAGE IMAGE IS THE LIVE ON-DISK ONE, HELD STILL
    // BY THE REFCOUNTED FLUSH SUSPENSION RATHER THAN BY A POINT IN TIME, SO THE SET OF FILES AND SEALED STORES HAS TO
    // BE PINNED FOR AS LONG AS IT IS READ - THERE IS NO t0 TO CAPTURE IT AT
    final boolean[] sealedStoresCovered = { compactionPaused };
    db.executeInReadLock(() -> {
      db.getPageManager().suspendFlushAndExecute(db, () -> {
        runChecksummingHook(null);
        for (final var file : db.getFileManager().getFiles())
          if (file != null && !isNotCompared(file.getFileName())) {
            try {
              collectFileInfo(localChecksums, localFiles, file.getFileName(), file.calculateChecksum(), file.getSize());
            } catch (final Exception e) {
              // skip files that cannot be checksummed (e.g. in-flight creation)
              // NOT NAMED IN THE ANSWER, UNLIKE /checksums' unreadableFiles (#7956). THAT ENDPOINT SCANS THE
              // DIRECTORY, SO IT RACES A FILE DROPPED BETWEEN THE LISTING AND THE READ AND HAS TO SAY WHICH ONE
              // IT MISSED; THIS ONE ENUMERATES THE REGISTRY, WHERE A FILE THAT IS ABSENT IS ABSENT ON EVERY
              // NODE. THE FILES THAT ARE NOT IN THE REGISTRY - THE SEALED STORES - ARE REPORTED, BY
              // collectSealedStores (#7338)
            }
          }
        if (compactionPaused)
          sealedStoresCovered[0] = collectSealedStores(localChecksums, localFiles, db, listSealedStores(db));
      });
      return null;
    });
    return sealedStoresCovered[0];
  }

  /**
   * Whether a registered page file is left out of the comparison because only this node has it, or only this node's
   * copy of it: an index-compaction temporary (#7955), or a component the engine declares node-local - in practice an
   * LSM vector index's {@code .vecgraph}, which every node builds for itself without the WAL, so its pages differ on a
   * healthy cluster (#9751). The vectors it is built from live in the index's own pages, which ARE compared. The same
   * declaration {@code SnapshotManager.computeFileChecksums} applies, so the two collectors cannot disagree on it.
   */
  static boolean isNotCompared(final String fileName) {
    return PaginatedComponent.isTemporaryFileName(fileName) || NodeLocalFiles.isNodeLocalFileName(fileName);
  }

  /**
   * The image one verify reads on the window path: the point-in-time page window, and the TimeSeries sealed stores as
   * they were listed in the same read-locked frame as its t0. {@code sealedFiles} is {@code null} when the compaction
   * pause was not held (the sealed stores are then left out of the answer) or when the directory could not be listed.
   * A carrier only, never compared.
   */
  private record WindowImage(PageSnapshot snapshot, List<ListedSealedStore> sealedFiles) {
  }

  /**
   * Opens the window and lists the sealed stores under ONE database read lock, and releases it before a single byte
   * is CRC'd (issue #7634, the verify's twin of #6114 and #7456/#7671).
   * <p>
   * The read lock used to be held around the whole verify, and a verify CRCs every byte of every file, so it blocked
   * the node's DDL - {@code CREATE TYPE}, {@code DROP TYPE}, {@code CREATE INDEX} - for as long as the verify ran. On
   * this path the page bytes come from the window and nothing else, so the lock has nothing to protect while they are
   * read. What it still protects is the pairing of the window with the sealed-store LISTING: a sealed store is not a
   * registered page file, so the window cannot carry it, and {@code TimeSeriesCompactionPause} excludes a compaction,
   * not a {@code CREATE}/{@code DROP} of a TimeSeries type. Listing inside the frame keeps the answer's sealed set the
   * t0 one. A store listed here and deleted - or replaced by a same-named one (issue #8738) - before it is read is
   * REPORTED as not covered by {@link #collectSealedStores}, never silently dropped or silently passed off as t0.
   *
   * @return the image, or {@code null} when the window could not be opened and the caller must fall back
   */
  private WindowImage openWindowImage(final DatabaseInternal db, final boolean compactionPaused) {
    try {
      return db.executeInReadLock(() -> {
        final PageSnapshot window = db.getPageManager().openSnapshot(db);
        try {
          return new WindowImage(window, compactionPaused ? listSealedStores(db) : null);
        } catch (final RuntimeException | Error e) {
          // A WINDOW THAT NEVER REACHES THE CALLER IS NEVER CLOSED BY IT. SUPPRESSED RATHER THAN REPLACED: THE
          // EXCEPTION THAT GOT US HERE IS THE ONE THAT SAYS WHAT WENT WRONG
          try {
            window.close();
          } catch (final RuntimeException | Error closeFailure) {
            e.addSuppressed(closeFailure);
          }
          throw e;
        }
      });
    } catch (final PageSnapshotException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Point-in-time snapshot unusable for the verify of database '%s' (%s): falling back to suspending the page flush",
          null, db.getName(), e.getMessage());
      return null;
    }
  }

  private static void runChecksummingHook(final PageSnapshot snapshot) {
    final Consumer<PageSnapshot> hook = whileChecksummingForTesting;
    if (hook != null)
      hook.accept(snapshot);
  }
}
