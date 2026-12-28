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

import com.arcadedb.database.Database;
import com.arcadedb.utility.FileUtils;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16213, the other side: one node loses its Raft storage while the cluster keeps its log. The leader sends the same log
 * again, its first entry is recognised, and the applied positions of the node still hold.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue16213WipedNodeSameLogIT extends BaseRaftHATest {

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected boolean persistentRaftStorage() {
    return true;
  }

  @Test
  void aNodeThatLostItsRaftStorageKeepsItsPositionsWhenTheLogIsTheSame() {
    final int leader = requireLeaderIndex();
    final int follower = firstFollowerOf(leader);
    getServerDatabase(leader, getDatabaseName()).command("sql", "CREATE VERTEX TYPE T_1");
    awaitType(follower, "T_1");

    final RaftHAServer before = getRaftPlugin(follower).getRaftHAServer();
    final long position = before.getStateMachine().readPersistedAppliedIndex(getDatabaseName());
    assertThat(position).isPositive();
    final File storage = before.storageFiles.getRaftStorageDir();
    getServer(follower).stop();
    assertThat(storage).isDirectory();
    FileUtils.deleteRecursively(storage);
    assertThat(storage).as("a storage left behind would make this an ordinary restart").doesNotExist();
    startServer(follower);

    getServerDatabase(requireLeaderIndex(), getDatabaseName()).command("sql", "CREATE VERTEX TYPE T_2");
    awaitType(follower, "T_2");

    final AppliedIndexFile positions = getRaftPlugin(follower).getRaftHAServer().getStateMachine().appliedIndexes;
    assertThat(positions.arePositionsOfUnverifiedLog()).as("the first entry settled the log").isFalse();
    assertThat(positions.appliedByPreviousSession(getDatabaseName(), position)).as("the positions of the same log hold").isTrue();
    assertThat(getServerDatabase(follower, getDatabaseName()).getSchema().existsType("T_1")).isTrue();
    assertThat(isDatabaseQuarantined(follower, getDatabaseName())).isFalse();
  }

  private void awaitType(final int server, final String type) {
    Awaitility.await().atMost(60, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS).ignoreExceptions().untilAsserted(() -> {
      final Database db = getServerDatabase(server, getDatabaseName());
      assertThat(db.getSchema().existsType(type)).as("type %s on server %d", type, server).isTrue();
    });
  }
}
