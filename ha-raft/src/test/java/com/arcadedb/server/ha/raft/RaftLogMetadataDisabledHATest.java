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
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The scenarios of {@link RaftLogMetadataEnabledHATest} with the setting off, and a cluster whose nodes disagree on it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Tag("slow")
class RaftLogMetadataDisabledHATest extends RaftLogMetadataEnabledHATest {

  @Override
  protected boolean logMetadata() {
    return false;
  }

  /** A rolling restart changes the setting one node at a time: the value of the node that leads is the one in force. */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  void nodesWithDifferentValuesReplicateToEachOther() throws Exception {
    final int first = requireLeaderIndex();
    final int changed = firstFollowerOf(first);
    createType(first);
    getServer(changed).getConfiguration().setValue(GlobalConfiguration.HA_RAFT_LOG_METADATA, true);
    restartServer(changed);

    lead(first);
    long before = lastRaftLogIndex(raft(first));
    commitRecords(first, 10);
    waitForAllServers();
    assertThat(commitIndexEntriesAfter(first, before)).as("the leader has it off").isZero();

    lead(changed);
    before = lastRaftLogIndex(raft(changed));
    commitRecords(changed, 10);
    final long from = before;
    Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> commitIndexEntriesAfter(changed, from) > 0);

    lead(first);
    commitRecords(first, 10);
    waitForAllServers();
    assertClusterConsistency();
  }

  private void lead(final int server) {
    final int leader = requireLeaderIndex();
    if (leader != server)
      raft(leader).transferLeadership(peerIdForIndex(server), 10_000);
    Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> raft(server).isLeader() && raft(server).isLeaderReady());
  }
}
