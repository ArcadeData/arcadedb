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
import com.arcadedb.engine.DroppedFilesManifest;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14592 at the start of a real HA server: a node whose previous run left the marker of a schema session reads it when it
 * starts, before it serves the database, and the copy it speaks of is re-installed from the cluster.
 * {@link SchemaSessionMarkerTest} covers what writes and removes the marker and what the scan decides; this is the wiring of the
 * scan into {@code RaftHAServer.start()}, which nothing else reaches.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SchemaSessionMarkerAtStartHATest extends BaseRaftHATest {
  private static final String TYPE = "Issue14592Doc";

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected boolean persistentRaftStorage() {
    // THE TEST RESTARTS A SERVER, WHICH HAS TO REJOIN THE SAME GROUP
    return true;
  }

  // Regression for #14592: a marker left by the previous run is read at start, and the copy is resynced
  @Test
  void aServerThatStartsOnAMarkerOfItsPreviousRunConsumesItAndIsResynced() throws Exception {
    final int leaderIndex = requireLeaderIndex();
    final Database leader = getServerDatabase(leaderIndex, getDatabaseName());
    leader.getSchema().createDocumentType(TYPE);
    leader.transaction(() -> {
      for (int i = 0; i < 10; i++)
        leader.newDocument(TYPE).set("i", i).save();
    });
    for (int i = 0; i < getServerCount(); i++)
      waitForReplicationIsCompleted(i);

    // What a process killed inside a schema session leaves behind: the marker, and a copy nothing vouches for
    final int restarted = firstFollowerOf(leaderIndex);
    final Path marker = Path.of(getServer(restarted).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY))
        .resolve(".raft").resolve(AppliedIndexFile.SCHEMA_SESSION_MARKER_PREFIX + getDatabaseName());
    getServer(restarted).stop();
    assertThat(marker).as("a clean stop leaves no marker").doesNotExist();
    Files.createDirectories(marker.getParent());
    Files.write(marker, new byte[] { 1 });

    // Every copy this JVM stages from a leader, by database: the restarted server is the only one with a reason to
    final Set<String> staged = ConcurrentHashMap.newKeySet();
    SnapshotInstaller.snapshotStagedForTesting = staged::add;
    try {
      restartServer(restarted);

      assertThat(marker).as("the start read the marker").doesNotExist();

      // The quarantine the marker raised is lifted by the resync it asked for, and by nothing else: a start that only removed
      // the marker would leave a healthy follower that never downloads its database again
      final long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
      while ((!staged.contains(getDatabaseName()) || isDatabaseQuarantined(restarted, getDatabaseName()))
          && System.nanoTime() < deadline)
        Thread.sleep(100);
      assertThat(staged).as("the copy was re-installed from the cluster").contains(getDatabaseName());
      assertThat(isDatabaseQuarantined(restarted, getDatabaseName())).as("resynced from the cluster").isFalse();
    } finally {
      SnapshotInstaller.snapshotStagedForTesting = null;
    }

    assertThat(awaitCountOn(restarted, TYPE, 10)).isEqualTo(10);
    assertClusterConsistency();
  }

  /**
   * Issue #14339: a leader that dies once the schema without the type is on its disk, and before the entry of the drop is in the log.
   * The type is gone from its copy alone, and from none of the others: it comes back with it. What the dead process leaves is copied at
   * that moment, as the test cannot kill the JVM of the cluster, and put back before the restart.
   */
  @Test
  void aLeaderKilledAfterPublishingADropLocallyIsResynced() throws Exception {
    final int killed = requireLeaderIndex();
    final Database leader = getServerDatabase(killed, getDatabaseName());
    leader.getSchema().createDocumentType("Doomed").createProperty("id", Type.INTEGER);
    leader.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Doomed", "id");
    leader.transaction(() -> {
      for (int i = 0; i < 10; i++)
        leader.newDocument("Doomed").set("id", i).save();
    });
    for (int i = 0; i < getServerCount(); i++)
      waitForReplicationIsCompleted(i);

    final Path databases = Path.of(getServer(killed).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY));
    final Path atTheKill = Files.createTempDirectory("killed-leader");
    try {
      FailPoints.arm(FailPoints.SCHEMA_AFTER_DROP_PUBLISHED, point -> {
        FailPoints.disarm(point);
        copyDirectory(databases, atTheKill);
        throw new FailPoints.FailPointException(point);
      });
      assertThatThrownBy(() -> leader.getSchema().dropType("Doomed")).hasStackTraceContaining(FailPoints.SCHEMA_AFTER_DROP_PUBLISHED);
      getServer(killed).stop();

      final Path copy = atTheKill.resolve(getDatabaseName());
      assertThat(Files.readString(copy.resolve(LocalSchema.SCHEMA_FILE_NAME))).doesNotContain("Doomed");
      assertThat(copy.resolve(DroppedFilesManifest.FILE_NAME)).exists();
      assertThat(atTheKill.resolve(".raft").resolve(AppliedIndexFile.SCHEMA_SESSION_MARKER_PREFIX + getDatabaseName())).exists();
      FileUtils.deleteRecursively(databases.toFile());
      copyDirectory(atTheKill, databases);

      final Set<String> staged = ConcurrentHashMap.newKeySet();
      SnapshotInstaller.snapshotStagedForTesting = staged::add;
      restartServer(killed);

      final long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
      while ((!staged.contains(getDatabaseName()) || isDatabaseQuarantined(killed, getDatabaseName())) && System.nanoTime() < deadline)
        Thread.sleep(100);
      assertThat(staged).as("the copy was re-installed from the cluster").contains(getDatabaseName());
      assertThat(isDatabaseQuarantined(killed, getDatabaseName())).as("resynced from the cluster").isFalse();

      for (int server = 0; server < getServerCount(); server++) {
        assertThat(awaitCountOn(server, "Doomed", 10)).as("server %d", server).isEqualTo(10);
        assertThat(getServerDatabase(server, getDatabaseName()).getSchema().getIndexByName("Doomed[id]").countEntries())
            .as("server %d", server).isEqualTo(10);
        assertThat(Path.of(getServerDatabase(server, getDatabaseName()).getDatabasePath(), DroppedFilesManifest.FILE_NAME))
            .as("server %d", server).doesNotExist();
      }
      assertClusterConsistency();
    } finally {
      FailPoints.disarmAll();
      SnapshotInstaller.snapshotStagedForTesting = null;
      FileUtils.deleteRecursively(atTheKill.toFile());
    }
  }

  /** A WAL file retired meanwhile is left out, as its pages are on disk. */
  private static void copyDirectory(final Path from, final Path to) {
    try (final Stream<Path> files = Files.walk(from)) {
      for (final Path file : files.toList()) {
        final Path target = to.resolve(from.relativize(file).toString());
        if (Files.isDirectory(file))
          Files.createDirectories(target);
        else
          try {
            Files.copy(file, target, StandardCopyOption.REPLACE_EXISTING);
          } catch (final NoSuchFileException e) {
            if (!file.toString().endsWith(".wal"))
              throw e;
          }
      }
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
