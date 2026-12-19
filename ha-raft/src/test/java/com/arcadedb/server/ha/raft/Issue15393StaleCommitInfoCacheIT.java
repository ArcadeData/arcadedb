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
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.concurrent.TimeUnit;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15393: a Ratis server answers a group-info or ReadIndex request with the commit index of a cache that never
 * decreases, and the cache learns every figure the other peers report, about itself included. A figure left over from a
 * longer history (a Raft storage rebuilt under a leader that stayed up) therefore survives the restart of any single node
 * and keeps both followers 310242 entries "behind" a leader whose log is at 185778, a snapshot download after another.
 * <p>
 * The cache is poisoned here through the private state of the leader's Ratis division, the only way to put such a figure
 * in a live cluster: the figure the follower learns, the lag it measures, and the ReadIndex of both roles must stay the
 * leader's real commit index.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Tag("slow")
class Issue15393StaleCommitInfoCacheIT extends BaseRaftHATest {

  private static final String TYPE            = "Issue15393";
  private static final long   STALE_FIGURE    = 5_000_000L;
  private static final long   LAG_THRESHOLD   = 1_000L;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Test
  void aStaleCommitInfoCacheOfTheLeaderDoesNotMakeAFollowerLag() throws Exception {
    final int leaderIndex = findLeaderIndex();
    assertThat(leaderIndex).as("a Raft leader must be elected").isGreaterThanOrEqualTo(0);
    final int followerIndex = (leaderIndex + 1) % getServerCount();

    final RaftHAServer leader = getRaftPlugin(leaderIndex).getRaftHAServer();
    final RaftHAServer follower = getRaftPlugin(followerIndex).getRaftHAServer();

    final Database leaderDb = getServerDatabase(leaderIndex, getDatabaseName());
    leaderDb.transaction(() -> {
      if (!leaderDb.getSchema().existsType(TYPE))
        leaderDb.getSchema().createVertexType(TYPE);
    });
    for (int i = 0; i < 20; i++) {
      final int idx = i;
      leaderDb.transaction(() -> leaderDb.newVertex(TYPE).set("idx", idx).save());
    }
    assertClusterConsistency();

    poisonCommitInfoCache(leader, leader.getLocalPeerId(), STALE_FIGURE);
    poisonCommitInfoCache(leader, follower.getLocalPeerId(), STALE_FIGURE);

    // What the follower learns from the leader is the leader's real commit index, never the cached one.
    Awaitility.await().atMost(30, TimeUnit.SECONDS).pollInterval(500, TimeUnit.MILLISECONDS).until(() -> {
      follower.refreshLeaderCommitIndex();
      return follower.getLeaderReportedCommitIndex() >= 0L;
    });
    assertThat(follower.getLeaderReportedCommitIndex()).as("the figure the follower learned").isLessThanOrEqualTo(leader.getCommitIndex());
    assertThat(follower.getFollowerCommitIndex()).as("what the follower measures its lag against")
        .isLessThanOrEqualTo(leader.getCommitIndex());
    assertThat(follower.isFollowerLaggingBeyond(LAG_THRESHOLD)).isFalse();
    assertThat(follower.isFollowerLaggingBeyond(LAG_THRESHOLD)).as("and not on the next tick either").isFalse();

    // The ReadIndex of the leader is bounded by its own log
    assertThat(leader.fetchReadIndex(true)).as("ReadIndex of the leader").isLessThanOrEqualTo(leader.getCommitIndex());

    // A LINEARIZABLE read does not wait for an entry that never existed, on either role.
    leader.ensureLinearizableRead();
    follower.ensureLinearizableFollowerRead();

    leaderDb.transaction(() -> leaderDb.command("sql", "DELETE FROM " + TYPE));
  }

  /** Puts {@code figure} in the commit info cache of {@code holder}'s Ratis division, as an append from an older history does. */
  private static void poisonCommitInfoCache(final RaftHAServer holder, final RaftPeerId about, final long figure) throws Exception {
    final RaftServer.Division division = holder.getRaftServerForTesting().getDivision(holder.getRaftGroup().getGroupId());
    final Field cacheField = division.getClass().getDeclaredField("commitInfoCache");
    cacheField.setAccessible(true);
    final Object cache = cacheField.get(division);
    final Method update = cache.getClass().getDeclaredMethod("update", RaftPeerId.class, long.class);
    update.setAccessible(true);
    update.invoke(cache, about, figure);
  }
}
