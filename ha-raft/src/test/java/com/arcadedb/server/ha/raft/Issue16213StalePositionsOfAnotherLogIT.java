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
import com.arcadedb.serializer.json.JSONObject;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16213: the three nodes start with an empty Raft storage, while the database directory still holds the
 * {@code .raft/applied-index} an earlier cluster wrote (the two live on different volumes, and only one was emptied). Its
 * positions are of a log that no longer exists. Read as positions of the new log, every schema entry below them was taken for
 * one a previous session had applied: the followers applied its pages without creating its files, so a type created on the
 * leader never reached them, and nothing said so.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue16213StalePositionsOfAnotherLogIT extends BaseRaftHATest {
  private static final long STALE_POSITION = 100_000L;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    final Path raftDir = Path.of(config.getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY), ".raft");
    try {
      Files.createDirectories(raftDir);
      Files.writeString(raftDir.resolve("applied-index"), new JSONObject().put("global", STALE_POSITION)
          .put("db", new JSONObject().put(getDatabaseName(), STALE_POSITION)).toString());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Test
  void aTypeCreatedOnTheLeaderReachesEveryNode() {
    final Database leaderDb = getServerDatabase(requireLeaderIndex(), getDatabaseName());
    leaderDb.command("sql", "CREATE VERTEX TYPE T_1");
    leaderDb.transaction(() -> {
      for (int i = 0; i < 10; i++)
        leaderDb.newVertex("T_1").set("id", i).save();
    });

    for (int i = 0; i < getServerCount(); i++) {
      final int server = i;
      Awaitility.await().atMost(30, TimeUnit.SECONDS).pollInterval(200, TimeUnit.MILLISECONDS).untilAsserted(() -> {
        final Database db = getServerDatabase(server, getDatabaseName());
        assertThat(db.getSchema().existsType("T_1")).as("type T_1 on server %d", server).isTrue();
        assertThat(db.countType("T_1", true)).as("records of T_1 on server %d", server).isEqualTo(10L);
      });
    }

    // The copies were verified against each other too: the leftover file no longer passes for a cluster that already ran
    Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
      for (int i = 0; i < getServerCount(); i++)
        assertThat(getRaftPlugin(i).getRaftHAServer().getStateMachine().getBootstrapBaseline(getDatabaseName()))
            .as("bootstrap baseline on server %d", i).isNotNull();
    });
  }
}
