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
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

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
}
