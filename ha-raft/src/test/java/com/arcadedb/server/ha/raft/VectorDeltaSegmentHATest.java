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
package com.arcadedb.server.ha.raft;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.engine.PageSnapshot;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.vector.LSMVectorIndex;
import com.arcadedb.index.vector.LSMVectorIndexSegmentFile;
import com.arcadedb.index.vector.LSMVectorIndexSegmentList;
import com.arcadedb.integration.backup.Backup;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.Pair;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Enumeration;
import java.util.List;
import java.util.Random;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * LSM_VECTOR delta segments are node-local (issue #13954): the {@code .vecseg}, {@code .vecsegord} and {@code .vecsegs}
 * files are plain files each node writes for itself, so no HA snapshot and no backup carries them, a follower installed
 * from a snapshot opens with no segment and serves every vector from its buffer, and the replica checks (records and
 * file checksums) agree while the nodes hold different segments.
 * <p>
 * Only the leader's database cuts segments ({@code arcadedb.vectorIndex.segmentSize} is set on that database alone, the
 * process-wide default is 0), so the leader holds segments while every follower holds none: any segment file found on
 * the installed follower would have come from the leader's snapshot.
 */
class VectorDeltaSegmentHATest extends BaseRaftHATest {
  private static final String   TYPE_NAME    = "Chunk";
  private static final int      DIMENSIONS   = 16;
  private static final int      VECTORS      = 2_000;
  private static final int      SEGMENT_SIZE = 200;
  private static final int      BATCH        = 50;
  private static final int      QUERIES      = 20;
  private static final int      K            = 5;
  private static final Duration SETTLE       = Duration.ofMinutes(3);

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected void populateDatabase() {
  }

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    // NO FULL REBUILD MAY FOLD THE LEADER'S SEGMENTS INTO ITS MAIN GRAPH, AND NO MERGE MAY CHANGE THEIR COUNT. THE SEGMENT
    // SIZE STAYS 0 PROCESS-WIDE: ONLY THE LEADER'S DATABASE CUTS (RESET BY endTest's resetAll)
    GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(0);
    GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD.setValue(1_000_000);
    GlobalConfiguration.VECTOR_INDEX_MAX_SEGMENTS.setValue(1_000);
    GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE.setValue(0);
  }

  // Regression for #13954: a follower installed from a snapshot gets no segment file and serves every vector
  @Test
  void followerInstalledFromSnapshotServesSegmentVectors() throws Exception {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    final Database leaderDb = getServerDatabase(leader, getDatabaseName());

    leaderDb.transaction(() -> {
      leaderDb.getSchema().buildVertexType().withName(TYPE_NAME).withTotalBuckets(1).create();
      leaderDb.getSchema().getType(TYPE_NAME).createProperty("id", Type.INTEGER);
      leaderDb.getSchema().getType(TYPE_NAME).createProperty("embedding", Type.ARRAY_OF_FLOATS);
    });
    leaderDb.command("sql", "CREATE INDEX ON " + TYPE_NAME + " (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS
        + ", \"similarity\": \"COSINE\", \"maxConnections\": 16, \"beamWidth\": 100}");

    leaderDb.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_SEGMENT_SIZE, SEGMENT_SIZE);
    for (int from = 0; from < VECTORS; from += BATCH) {
      final int start = from;
      leaderDb.transaction(() -> {
        for (int i = start; i < start + BATCH; i++)
          leaderDb.newVertex(TYPE_NAME).set("id", i, "embedding", embedding(i)).save();
      });
    }

    // (1) THE LEADER CUT SEGMENTS, ON DISK
    final LSMVectorIndex leaderIndex = vectorIndex(leaderDb);
    Awaitility.await().atMost(SETTLE).pollInterval(Duration.ofMillis(100))
        .until(() -> leaderIndex.getStats().get("segmentCount") >= VECTORS / SEGMENT_SIZE - 1
            && leaderIndex.getStats().get("deltaVectorsCount") < SEGMENT_SIZE);
    final String leaderPath = ((DatabaseInternal) leaderDb).getDatabasePath();
    assertThat(segmentFiles(leaderPath)).as("the leader's segment files").isNotEmpty()
        .anyMatch(n -> n.endsWith("." + LSMVectorIndexSegmentFile.GRAPH_EXT))
        .anyMatch(n -> n.endsWith("." + LSMVectorIndexSegmentFile.IDS_EXT))
        .anyMatch(n -> n.endsWith("." + LSMVectorIndexSegmentList.FILE_EXT));
    assertEveryQueryFindsItsRecord(leader, "leader");

    assertClusterConsistency();
    final String followerPath = ((DatabaseInternal) getServerDatabase(follower, getDatabaseName())).getDatabasePath();
    assertThat(segmentFiles(followerPath)).as("the fixture: the follower cuts nothing of its own").isEmpty();

    // SNAPSHOT AND BACKUP SELECTION: NEITHER CARRIES A SEGMENT FILE, ON ANY PATH
    assertSnapshotArchiveCarriesNoSegmentFile((DatabaseInternal) leaderDb);
    assertBackupCarriesNoSegmentFile((DatabaseInternal) leaderDb);
    assertThat(SnapshotManager.computeFileChecksums(new File(leaderPath)).keySet())
        .as("the /checksums answer leaves the segment files out").noneMatch(VectorDeltaSegmentHATest::isSegmentFile)
        .anyMatch(n -> n.endsWith(".lsmvecidx"));

    // (2) THE INSTALL REPLACES THE FOLLOWER'S DIRECTORY WITH THE LEADER'S SNAPSHOT: NO SEGMENT FILE COMES WITH IT
    installSnapshot(leader, follower);
    assertThat(segmentFiles(followerPath)).as("segment files on the follower right after the install").isEmpty();
    final long followerSegments = withResyncRetry(follower, db -> vectorIndex(db).getStats().get("segmentCount"));
    assertThat(followerSegments).as("segments the installed follower opened with").isZero();

    // (3) EVERY VECTOR IS SERVED ON THE INSTALLED FOLLOWER
    assertEveryQueryFindsItsRecord(follower, "installed follower");

    // (4) THE REPLICA CHECKS AGREE WHILE THE LEADER HOLDS SEGMENTS AND THE FOLLOWERS DO NOT. The guard is the /checksums assertion
    // above (computeFileChecksums leaves the segment files out): the cluster verify below compares those very checksums, so it
    // only confirms the outcome end to end
    assertThat(segmentFiles(leaderPath)).as("the leader still holds its segments").isNotEmpty();
    assertClusterConsistency();
    assertClusterVerifyIsConsistent(leader);
  }

  private void installSnapshot(final int leader, final int follower) throws Exception {
    final String dbName = getDatabaseName();
    final ArcadeDBServer followerServer = getServer(follower);
    final String dbPath = ((DatabaseInternal) followerServer.getDatabaseForOperator(dbName)).getDatabasePath();
    final String leaderHttpAddress = "localhost:" + getServerHttpPort(leader);
    final String token = getRaftPlugin(follower).getRaftHAServer().getClusterToken();
    SnapshotInstaller.install(dbName, dbPath, leaderHttpAddress, null, token, followerServer);
    assertThat(followerServer.existsDatabase(dbName)).as("the follower's database stays registered after the install").isTrue();
  }

  /** Both ship paths of the HA snapshot: the point-in-time window and the frozen files. */
  private static void assertSnapshotArchiveCarriesNoSegmentFile(final DatabaseInternal db) throws Exception {
    final DatabaseInternal embedded = db.getEmbedded();
    embedded.getPageManager().waitAllPagesOfDatabaseAreFlushed(embedded);
    for (final boolean window : new boolean[] { true, false }) {
      final List<SnapshotManager.ManifestEntry> manifest = new ArrayList<>();
      try (final PageSnapshot snapshot = window ? embedded.getPageManager().openSnapshot(embedded) : null;
          final ZipOutputStream zipOut = new ZipOutputStream(new ByteArrayOutputStream())) {
        SnapshotHttpHandler.addConfigurationToZip(zipOut, embedded, snapshot, manifest);
        SnapshotHttpHandler.addPageFilesToZip(zipOut, embedded, snapshot, manifest);
        zipOut.finish();
      }
      assertThat(manifest).extracting(SnapshotManager.ManifestEntry::name).as("window=%s: snapshot entries", window)
          .noneMatch(VectorDeltaSegmentHATest::isSegmentFile).anyMatch(n -> n.endsWith(".lsmvecidx"));
    }
  }

  private static void assertBackupCarriesNoSegmentFile(final DatabaseInternal db) throws Exception {
    final File backupFile = new File("target/vector-delta-segment-ha-backup.zip");
    FileUtils.deleteRecursively(backupFile);
    try {
      new Backup(db.getEmbedded(), backupFile.getPath()).setVerboseLevel(0).backupDatabase();
      final List<String> names = new ArrayList<>();
      try (final ZipFile zip = new ZipFile(backupFile)) {
        final Enumeration<? extends ZipEntry> entries = zip.entries();
        while (entries.hasMoreElements())
          names.add(entries.nextElement().getName());
      }
      assertThat(names).as("backup entries").noneMatch(VectorDeltaSegmentHATest::isSegmentFile)
          .anyMatch(n -> n.endsWith(".lsmvecidx"));
    } finally {
      FileUtils.deleteRecursively(backupFile);
    }
  }

  private void assertClusterVerifyIsConsistent(final int leader) throws Exception {
    final HttpURLConnection conn = (HttpURLConnection) new URI(
        getServerHttpUrl(leader, "/api/v1/cluster/verify/" + getDatabaseName())).toURL().openConnection();
    try {
      // Bounded: a verify that never answers fails the test instead of hanging it
      conn.setConnectTimeout(10_000);
      conn.setReadTimeout(120_000);
      conn.setRequestMethod("POST");
      conn.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
      assertThat(conn.getResponseCode()).isEqualTo(200);
      final JSONObject result = new JSONObject(new String(conn.getInputStream().readAllBytes(), StandardCharsets.UTF_8))
          .getJSONObject("result");
      final JSONArray peers = result.getJSONArray("peers");
      assertThat(peers.length()).as("peers the cluster verify compared").isEqualTo(getServerCount() - 1);
      for (int i = 0; i < peers.length(); i++) {
        final JSONObject peer = peers.getJSONObject(i);
        assertThat(peer.getString("status", "ERROR")).as("checksums of peer %s: %s", peer.getString("peerId", ""), peer)
            .isEqualTo("CONSISTENT");
      }
    } finally {
      conn.disconnect();
    }
  }

  /** {@value #QUERIES} exact-vector queries, spread over the corpus: each answers its own record. */
  private void assertEveryQueryFindsItsRecord(final int serverIndex, final String node) {
    for (int q = 0; q < QUERIES; q++) {
      final int id = q * (VECTORS / QUERIES) + q % (VECTORS / QUERIES);
      final RID expected = withResyncRetry(serverIndex, db -> {
        try (final var rs = db.query("sql", "SELECT @rid AS rid FROM " + TYPE_NAME + " WHERE id = ?", id)) {
          return rs.next().<RID>getProperty("rid");
        }
      });
      final List<RID> answer = withResyncRetry(serverIndex, db -> {
        final List<RID> rids = new ArrayList<>();
        for (final Pair<RID, Float> row : vectorIndex(db).findNeighborsFromVector(embedding(id), K))
          rids.add(row.getFirst());
        return rids;
      });
      assertThat(answer).as("%s answers the vector of record %d with that record", node, id).contains(expected);
    }
  }

  private static LSMVectorIndex vectorIndex(final Database db) {
    final TypeIndex typeIndex = db.getSchema().getType(TYPE_NAME).getPolymorphicIndexByProperties("embedding");
    return (LSMVectorIndex) typeIndex.getIndexesOnBuckets()[0];
  }

  private static List<String> segmentFiles(final String databasePath) {
    final String[] names = new File(databasePath).list((dir, name) -> isSegmentFile(name));
    // A listing that failed (no such directory, an I/O error) is not an empty one: the follower check would pass without looking
    assertThat(names).as("listing of %s", databasePath).isNotNull();
    return List.of(names);
  }

  /** The three segment extensions, and a staged write of one of them. */
  private static boolean isSegmentFile(final String name) {
    return name.contains("." + LSMVectorIndexSegmentFile.GRAPH_EXT);
  }

  private static float[] embedding(final int id) {
    final Random random = new Random(0x13954L * 31 + id);
    final float[] vector = new float[DIMENSIONS];
    for (int d = 0; d < DIMENSIONS; d++)
      vector[d] = (float) random.nextGaussian();
    return vector;
  }
}
