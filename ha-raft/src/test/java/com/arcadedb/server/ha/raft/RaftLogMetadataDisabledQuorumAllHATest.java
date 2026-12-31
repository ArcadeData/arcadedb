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
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The {@code ALL} quorum with {@link GlobalConfiguration#HA_RAFT_LOG_METADATA} off: a commit returns once every follower
 * knows it is committed, which must not take until the next heartbeat.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class RaftLogMetadataDisabledQuorumAllHATest extends BaseRaftHATest {
  private static final int COMMITS = 20;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.HA_RAFT_LOG_METADATA, false);
    config.setValue(GlobalConfiguration.HA_QUORUM, "all");
  }

  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  void aCommitDoesNotWaitForTheHeartbeat() {
    final int leader = requireLeaderIndex();
    final Database db = getServerDatabase(leader, getDatabaseName());
    db.command("sql", "CREATE DOCUMENT TYPE QuorumAll").close();

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    for (int i = 0; i < COMMITS; i++)
      db.transaction(() -> db.newDocument("QuorumAll").save());
    // the heartbeat is 2.5 s apart: waiting for it costs more than a second a commit
    stopwatch.assertGaveUpWithin(COMMITS * 500L, "followers told of each commit at once, rather than at the next heartbeat");

    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(getServerDatabase(i, getDatabaseName()).countType("QuorumAll", false)).as("server %d", i).isEqualTo(COMMITS);
  }
}
