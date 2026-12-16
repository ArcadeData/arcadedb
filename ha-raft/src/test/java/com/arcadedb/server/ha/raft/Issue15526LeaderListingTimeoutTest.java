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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.ServerDatabase;
import com.arcadedb.server.StaticBaseServerTest;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.ratis.server.protocol.TermIndex;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15526: a leader-driven snapshot install whose listing of the leader's databases did not complete within
 * {@code arcadedb.ha.bootstrapTimeoutMs} fell back to refreshing only the databases already present on the follower, and
 * finished as {@code result=ok}. Every database created while the follower was away stayed missing on it, and nothing
 * retried them. The listing timed out because it fingerprinted every database on the leader, which the reconcile never
 * reads.
 * <p>
 * Driven against a stub leader over real HTTP, so the request the follower sends is the one the leader judges: the full
 * listing (the fingerprinting one) stalls past the timeout, as it does on a leader holding a lot of data, and the
 * names-only listing answers at once.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Timeout(120)
class Issue15526LeaderListingTimeoutTest {

  private static final String    PASSWORD       = "DefaultPasswordForTests";
  private static final String    LEADER_ID      = "leader";
  private static final String    EXISTING_DB    = "db15526existing";
  private static final String    NEW_DB         = "db15526new";
  private static final int       LIVE_COUNT     = 3;
  private static final int       SNAPSHOT_COUNT = 11;
  private static final long      TIMEOUT_MS     = 1_000L;
  private static final TermIndex MARKER         = TermIndex.valueOf(3L, 40L);

  @TempDir
  Path root;

  private ArcadeDBServer server;
  private HttpServer     leader;
  private String         leaderAddress;
  private CountDownLatch  releaseStalledListing;
  private ExecutorService leaderExecutor;

  private final Map<String, AtomicInteger> downloads     = new ConcurrentHashMap<>();
  private final AtomicInteger              fullListings  = new AtomicInteger();
  private final AtomicInteger              namesListings = new AtomicInteger();

  @BeforeEach
  void setUp() throws IOException {
    server = startServer();
    createLocalDatabase(EXISTING_DB);

    releaseStalledListing = new CountDownLatch(1);
    leader = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
    // One thread per exchange: a stalled full listing must not hold up the snapshot downloads behind it
    leaderExecutor = Executors.newCachedThreadPool();
    leader.setExecutor(leaderExecutor);
    leader.start();
    leaderAddress = "localhost:" + leader.getAddress().getPort();
  }

  @AfterEach
  void tearDown() {
    if (releaseStalledListing != null)
      releaseStalledListing.countDown();
    if (leader != null)
      leader.stop(0);
    if (leaderExecutor != null)
      leaderExecutor.shutdownNow();
    if (server != null) {
      for (final String name : List.of(EXISTING_DB, NEW_DB))
        try {
          if (server.existsDatabase(name))
            ((DatabaseInternal) server.getDatabaseForOperator(name)).getEmbedded().drop();
        } catch (final Exception ignore) {
          // best-effort cleanup; the @TempDir is removed regardless
        }
      server.stop();
    }
  }

  /**
   * The issue as reported: the leader holds a database the follower has never seen, and fingerprinting every database
   * takes longer than the timeout. The follower now asks for the names alone, so it acquires the new database.
   */
  @Test
  void theInstallAcquiresADatabaseTheFollowerHasNeverSeenWhenTheFullListingWouldTimeOut() throws Exception {
    leaderListing(true, EXISTING_DB, NEW_DB);
    leaderServes(EXISTING_DB);
    leaderServes(NEW_DB);

    final DatabaseReconciler.ReconcileFromLeaderResult result = reconciler().reconcileDatabasesFromLeader(LEADER_ID, leaderAddress,
        null, null, -1L);

    assertThat(server.existsDatabase(NEW_DB)).as("the database created while the follower was away is acquired").isTrue();
    assertThat(liveCount(NEW_DB)).isEqualTo(SNAPSHOT_COUNT);
    assertThat(liveCount(EXISTING_DB)).as("and the one it held is refreshed").isEqualTo(SNAPSHOT_COUNT);
    assertThat(result.notInstalled()).isEmpty();
    assertThat(result.leaderSnapshotTermIndex()).as("the marker comes with the names").isEqualTo(MARKER);
    assertThat(namesListings.get()).isEqualTo(1);
    assertThat(fullListings.get()).as("nothing asks the leader to fingerprint its databases").isZero();
  }

  /**
   * A leader that predates the names-only listing ignores the flag and fingerprints everything, so the listing can still
   * time out. The install must fail, so Ratis re-drives it, instead of finishing as complete with the new database missing.
   */
  @Test
  void theInstallFailsInsteadOfFinishingWithAGapWhenTheLeaderCannotListItsDatabasesInTime() {
    leaderListing(false, EXISTING_DB, NEW_DB);
    leaderServes(EXISTING_DB);
    leaderServes(NEW_DB);

    assertThatThrownBy(() -> reconciler().reconcileDatabasesFromLeader(LEADER_ID, leaderAddress, null, null, -1L))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("#15526")
        .hasMessageContaining(GlobalConfiguration.HA_BOOTSTRAP_TIMEOUT_MS.getKey());

    assertThat(server.existsDatabase(NEW_DB)).isFalse();
    assertThat(downloadsOf(EXISTING_DB)).as("nothing is downloaded before the install fails").isZero();
    assertThat(liveCount(EXISTING_DB)).as("the copy the follower held is untouched").isEqualTo(LIVE_COUNT);
  }

  /** A leader that cannot be reached at all fails the install the same way, whether or not the follower holds databases. */
  @Test
  void theInstallFailsWhenTheLeaderCannotBeReached() {
    // Port 1 (tcpmux) has no listener anywhere this runs, unlike the stub's ephemeral port once released, which another
    // process could take before the dial.
    assertThatThrownBy(() -> reconciler().reconcileDatabasesFromLeader(LEADER_ID, "127.0.0.1:1", null, null, -1L))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("#15526");
    assertThat(liveCount(EXISTING_DB)).isEqualTo(LIVE_COUNT);
  }

  /**
   * An older leader that answers its full listing in time still works: the databases it could read are acquired and the
   * one it reported unreadable is skipped, as before.
   */
  @Test
  void aFullListingFromAnOlderLeaderIsStillHonoured() throws Exception {
    leader.createContext(BootstrapElection.BOOTSTRAP_STATE_ROUTE, exchange -> {
      fullListings.incrementAndGet();
      final JSONArray databases = new JSONArray()
          .put(new JSONObject().put("name", EXISTING_DB).put("fingerprint", "f1").put("lastTxId", 5L))
          .put(new JSONObject().put("name", NEW_DB).put("fingerprint", "f2").put("lastTxId", 7L))
          .put(new JSONObject().put("name", "db15526broken").put("fingerprint", "").put("lastTxId", -1L));
      answer(exchange, new JSONObject().put("peerId", LEADER_ID).put("databases", databases)
          .put("snapshotTerm", MARKER.getTerm()).put("snapshotIndex", MARKER.getIndex()));
    });
    leaderServes(EXISTING_DB);
    leaderServes(NEW_DB);

    final DatabaseReconciler.ReconcileFromLeaderResult result = reconciler().reconcileDatabasesFromLeader(LEADER_ID, leaderAddress,
        null, null, -1L);

    assertThat(server.existsDatabase(NEW_DB)).isTrue();
    assertThat(server.existsDatabase("db15526broken")).as("an unreadable database is not a snapshot source").isFalse();
    assertThat(result.notInstalled()).isEmpty();
    assertThat(result.leaderSnapshotTermIndex()).isEqualTo(MARKER);
  }

  // ------------------------------------------------------------------------------------------------------------------

  private DatabaseReconciler reconciler() {
    final DatabaseReconciler reconciler = new DatabaseReconciler();
    reconciler.setServer(server);
    return reconciler;
  }

  /**
   * The leader's bootstrap-state route. A full listing stalls past the follower's timeout, as fingerprinting a leader that
   * holds a lot of data does. With {@code honoursNamesOnly} the names-only request is answered at once; without it the
   * leader is a build that predates the flag and stalls on every request.
   */
  private void leaderListing(final boolean honoursNamesOnly, final String... names) {
    leader.createContext(BootstrapElection.BOOTSTRAP_STATE_ROUTE, exchange -> {
      final String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
      final JSONObject request = body.isBlank() ? new JSONObject() : new JSONObject(body);
      if (honoursNamesOnly && request.getBoolean(PostBootstrapStateHandler.NAMES_ONLY, false)) {
        namesListings.incrementAndGet();
        final JSONArray databases = new JSONArray();
        for (final String name : names)
          databases.put(new JSONObject().put("name", name));
        answer(exchange, new JSONObject().put("peerId", LEADER_ID).put("databases", databases)
            .put("snapshotTerm", MARKER.getTerm()).put("snapshotIndex", MARKER.getIndex()));
        return;
      }
      fullListings.incrementAndGet();
      try {
        releaseStalledListing.await(60, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      exchange.close();
    });
  }

  private static void answer(final HttpExchange exchange, final JSONObject json) throws IOException {
    final byte[] bytes = json.toString().getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().add("Content-Type", "application/json");
    exchange.sendResponseHeaders(200, bytes.length);
    exchange.getResponseBody().write(bytes);
    exchange.close();
  }

  /** Makes the leader serve a real database with a DIFFERENT record count under {@code name}. */
  private void leaderServes(final String name) {
    final Path source = root.resolve("leader-copy").resolve(name);
    try (final Database snap = new DatabaseFactory(source.toString()).create()) {
      snap.transaction(() -> {
        snap.getSchema().createVertexType("Node");
        for (int i = 0; i < SNAPSHOT_COUNT; i++)
          snap.newVertex("Node").set("v", i).save();
      });
    }
    final byte[] zip = zipDirectory(source);
    final AtomicInteger counter = downloads.computeIfAbsent(name, k -> new AtomicInteger());
    leader.createContext("/api/v1/ha/snapshot/" + name, exchange -> {
      counter.incrementAndGet();
      exchange.sendResponseHeaders(200, zip.length);
      exchange.getResponseBody().write(zip);
      exchange.close();
    });
  }

  private static byte[] zipDirectory(final Path dir) {
    final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (final ZipOutputStream zip = new ZipOutputStream(bytes); final Stream<Path> files = Files.walk(dir)) {
      for (final Path file : files.filter(Files::isRegularFile).toList()) {
        zip.putNextEntry(new ZipEntry(dir.relativize(file).toString().replace('\\', '/')));
        zip.write(Files.readAllBytes(file));
        zip.closeEntry();
      }
    } catch (final IOException e) {
      throw new IllegalStateException(e);
    }
    return bytes.toByteArray();
  }

  private int downloadsOf(final String name) {
    final AtomicInteger count = downloads.get(name);
    return count == null ? 0 : count.get();
  }

  private void createLocalDatabase(final String name) {
    final ServerDatabase live = server.getOrCreateDatabase(name);
    live.transaction(() -> {
      live.getSchema().createVertexType("Node");
      for (int i = 0; i < LIVE_COUNT; i++)
        live.newVertex("Node").set("v", i).save();
    });
  }

  private long liveCount(final String name) {
    return server.getDatabaseForOperator(name).countType("Node", true);
  }

  private ArcadeDBServer startServer() throws IOException {
    final Path databasesDir = root.resolve("databases");
    Files.createDirectories(databasesDir);

    final ContextConfiguration config = new ContextConfiguration();
    config.setValue(GlobalConfiguration.SERVER_NAME, "ArcadeDB_15526");
    config.setValue(GlobalConfiguration.SERVER_DATABASE_DIRECTORY, databasesDir.toString());
    config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, root.toString());
    config.setValue(GlobalConfiguration.SERVER_ROOT_PASSWORD, PASSWORD);
    config.setValue(GlobalConfiguration.SERVER_HTTP_INCOMING_HOST, "localhost");
    config.setValue(GlobalConfiguration.SERVER_HTTP_INCOMING_PORT, String.valueOf(StaticBaseServerTest.allocateFreePorts(1)[0]));
    config.setValue(GlobalConfiguration.HA_ENABLED, false);
    config.setValue(GlobalConfiguration.HA_AUTO_ACQUIRE_DATABASES, true);
    config.setValue(GlobalConfiguration.HA_BOOTSTRAP_TIMEOUT_MS, TIMEOUT_MS);
    config.setValue(GlobalConfiguration.HA_SNAPSHOT_INSTALL_RETRIES, 0);
    config.setValue(GlobalConfiguration.HA_SNAPSHOT_INSTALL_RETRY_BASE_MS, 0L);
    config.setValue(GlobalConfiguration.NETWORK_USE_SSL, false);

    final ArcadeDBServer started = new ArcadeDBServer(config);
    started.start();
    return started;
  }
}
