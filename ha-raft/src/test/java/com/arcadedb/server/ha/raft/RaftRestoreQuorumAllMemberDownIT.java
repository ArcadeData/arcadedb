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
import com.arcadedb.exception.TransactionCommittedRemotelyException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.ServerControlPlane;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Issue #15760: with {@code arcadedb.ha.quorum=all} and one member down, the drop and the install a
 * {@code restore backup ... overwrite} submits are both committed by the majority and both reported as not confirmed by every
 * peer. The restore used to stop at the drop, which discarded the restored files, and to drop the restored copy at the install:
 * either way the cluster was left with neither the previous database nor the restored one.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
@Tag("slow")
class RaftRestoreQuorumAllMemberDownIT extends BaseRaftHATest {
  private static final String TYPE = "Restored15760";

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.HA_QUORUM, "all");
    // Bounds how long the ALL confirmation is awaited once a follower is down.
    config.setValue(GlobalConfiguration.HA_QUORUM_TIMEOUT, 3_000L);
  }

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected int[] getServerToCheck() {
    // The test stops a follower on purpose: compare only the servers still running.
    return startedServers();
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aRestoreTheMajorityCommittedIsKeptAndReachesTheRunningFollower() {
    final int leader = requireLeaderIndex();
    final Database leaderDb = getServerDatabase(leader, getDatabaseName());
    leaderDb.command("sql", "CREATE DOCUMENT TYPE " + TYPE);
    leaderDb.command("sql", "INSERT INTO " + TYPE + " SET name = 'archived'");

    final String backupFileName;
    try (final ResultSet result = leaderDb.command("sql", "BACKUP DATABASE")) {
      backupFileName = result.next().getProperty("backupFile");
    }
    // Not in the archive: a node that still counts 2 holds the previous database, not the restored one
    leaderDb.command("sql", "INSERT INTO " + TYPE + " SET name = 'later'");
    assertClusterConsistency();

    final int stopped = firstFollowerOf(leader);
    getServer(stopped).stop();

    assertThatThrownBy(() -> new ServerControlPlane(getServer(leader)).restoreBackup(getDatabaseName(), backupFileName,
        getDatabaseName(), true, ServerControlPlane.ProgressListener.NOOP))
        .isInstanceOf(TransactionCommittedRemotelyException.class);

    assertRestored(leader);
    assertRestored(3 - leader - stopped);
  }

  private void assertRestored(final int server) {
    await().atMost(Duration.ofSeconds(60)).ignoreExceptions().untilAsserted(() -> {
      assertThat(getServer(server).existsDatabase(getDatabaseName())).as("server %d has the database", server).isTrue();
      assertThat(getServer(server).getDatabaseForOperator(getDatabaseName()).countType(TYPE, true)).as("server %d", server)
          .isEqualTo(1);
    });
  }
}
