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

import java.util.List;
import org.apache.ratis.proto.RaftProtos;
import org.apache.ratis.protocol.ClientId;
import org.apache.ratis.protocol.GroupInfoReply;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.util.ProtoUtils;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15393: the commit index a leader reports in the commit infos of a Ratis group-info reply comes from a cache that
 * never decreases ({@code CommitInfoCache}), and it spreads between peers on every append, so a figure left over from a
 * longer history survives any single restart and keeps a follower "lagging" behind entries that never existed. The reply
 * carries the figure of the real log beside it ({@code LogInfoProto}): {@link LeaderCommitIndex} must read that one.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class LeaderCommitIndexTest {

  private static final long STALE_CACHED = 496_020L;
  private static final long REAL_COMMIT  = 185_778L;

  private final RaftPeer leader = RaftPeer.newBuilder().setId("leader").setAddress("localhost:2434").build();
  private final RaftPeer other  = RaftPeer.newBuilder().setId("other").setAddress("localhost:2435").build();

  // Regression for #15393: the figure of the cache is ahead of the log, the log's is the one that counts
  @Test
  void theCommitIndexOfTheLogWinsOverAStaleCachedFigure() {
    final GroupInfoReply reply = reply(STALE_CACHED, logInfo(REAL_COMMIT, REAL_COMMIT, REAL_COMMIT, -1L));

    final LeaderCommitIndex.Reading reading = LeaderCommitIndex.read(reply, leader.getId());

    assertThat(reading.committed()).isEqualTo(REAL_COMMIT);
    assertThat(reading.cached()).isEqualTo(STALE_CACHED);
    assertThat(reading.cacheIsAhead()).isTrue();
  }

  // Regression for #15393: an honest cache is left alone
  @Test
  void anHonestCacheAgreesWithTheLog() {
    final GroupInfoReply reply = reply(REAL_COMMIT, logInfo(REAL_COMMIT, REAL_COMMIT, REAL_COMMIT, -1L));

    final LeaderCommitIndex.Reading reading = LeaderCommitIndex.read(reply, leader.getId());

    assertThat(reading.committed()).isEqualTo(REAL_COMMIT);
    assertThat(reading.cacheIsAhead()).isFalse();
  }

  // The reply is built cache first, log second, and the leader keeps committing in between: a log that moved on is not a stale cache
  @Test
  void aLogThatMovedPastTheCacheIsNotAStaleCache() {
    final GroupInfoReply reply = reply(REAL_COMMIT, logInfo(REAL_COMMIT + 7, REAL_COMMIT + 7, REAL_COMMIT + 7, -1L));

    final LeaderCommitIndex.Reading reading = LeaderCommitIndex.read(reply, leader.getId());

    assertThat(reading.committed()).isEqualTo(REAL_COMMIT + 7);
    assertThat(reading.cacheIsAhead()).isFalse();
  }

  // The committed entry may no longer be held by the log (purged): a log purges only what a snapshot covers and a snapshot
  // covers only what is committed, so the commit index is the snapshot index, and an entry past it is not counted (review of
  // PR #15394: entries still in flight must not read as lag on a follower that has applied everything committed)
  @Test
  void withoutACommittedEntryTheSnapshotIsTheCommitIndexAndNotTheLastEntry() {
    final GroupInfoReply reply = reply(STALE_CACHED, logInfoWithoutCommitted(REAL_COMMIT + 200, REAL_COMMIT));

    final LeaderCommitIndex.Reading reading = LeaderCommitIndex.read(reply, leader.getId());

    assertThat(reading.committed()).isEqualTo(REAL_COMMIT);
    assertThat(reading.cacheIsAhead()).isTrue();
  }

  @Test
  void withoutACommittedEntryTheSnapshotIsTheCommitIndexWhenTheLogIsEmpty() {
    final GroupInfoReply reply = reply(STALE_CACHED, logInfoWithoutCommitted(-1L, REAL_COMMIT));

    final LeaderCommitIndex.Reading reading = LeaderCommitIndex.read(reply, leader.getId());

    assertThat(reading.committed()).isEqualTo(REAL_COMMIT);
    assertThat(reading.cacheIsAhead()).isTrue();
  }

  @Test
  void withoutACommittedEntryAnHonestCacheAgreesWithTheSnapshot() {
    final GroupInfoReply reply = reply(REAL_COMMIT, logInfoWithoutCommitted(REAL_COMMIT, REAL_COMMIT));

    final LeaderCommitIndex.Reading reading = LeaderCommitIndex.read(reply, leader.getId());

    assertThat(reading.committed()).isEqualTo(REAL_COMMIT);
    assertThat(reading.cacheIsAhead()).isFalse();
  }

  // Neither a committed entry nor a snapshot: nothing proves a commit index, and the cache is the figure in doubt
  @Test
  void aLogWithNeitherACommittedEntryNorASnapshotProvesNothing() {
    final GroupInfoReply reply = reply(STALE_CACHED, logInfoWithoutCommitted(REAL_COMMIT, -1L));

    final LeaderCommitIndex.Reading reading = LeaderCommitIndex.read(reply, leader.getId());

    assertThat(reading.isKnown()).isFalse();
    assertThat(reading.committed()).isEqualTo(LeaderCommitIndex.UNKNOWN);
    assertThat(reading.cacheIsAhead()).isFalse();
  }

  @Test
  void aReplyWithoutALogInfoUsesTheCachedFigure() {
    final GroupInfoReply reply = reply(REAL_COMMIT, null);

    final LeaderCommitIndex.Reading reading = LeaderCommitIndex.read(reply, leader.getId());

    assertThat(reading.committed()).isEqualTo(REAL_COMMIT);
    assertThat(reading.cacheIsAhead()).isFalse();
  }

  // The log is authoritative even when the commit infos carry nothing for the server
  @Test
  void theLogAnswersWhenTheCommitInfosCarryNothingForTheServer() {
    final GroupInfoReply reply = new GroupInfoReply(ClientId.randomId(), leader.getId(), RaftGroupId.randomId(), 1L,
        List.of(ProtoUtils.toCommitInfoProto(other, STALE_CACHED)), RaftGroup.valueOf(RaftGroupId.randomId(), leader, other),
        RaftProtos.RoleInfoProto.getDefaultInstance(), true, null, logInfo(REAL_COMMIT, REAL_COMMIT, REAL_COMMIT, -1L));

    final LeaderCommitIndex.Reading reading = LeaderCommitIndex.read(reply, leader.getId());

    assertThat(reading.committed()).isEqualTo(REAL_COMMIT);
    assertThat(reading.cached()).isEqualTo(LeaderCommitIndex.UNKNOWN);
    assertThat(reading.cacheIsAhead()).isFalse();
  }

  @Test
  void nothingKnownIsUnknown() {
    final GroupInfoReply reply = new GroupInfoReply(ClientId.randomId(), leader.getId(), RaftGroupId.randomId(), 1L, List.of(),
        RaftGroup.valueOf(RaftGroupId.randomId(), leader, other), RaftProtos.RoleInfoProto.getDefaultInstance(), true, null,
        RaftProtos.LogInfoProto.getDefaultInstance());

    final LeaderCommitIndex.Reading reading = LeaderCommitIndex.read(reply, leader.getId());

    assertThat(reading.isKnown()).isFalse();
    assertThat(reading.committed()).isEqualTo(LeaderCommitIndex.UNKNOWN);
  }

  // The follower's own figure of the leader's commit never exceeds what the leader's own log holds
  @Test
  void aStaleFigureAlsoBoundsTheReadIndexOfALeader() {
    assertThat(LeaderCommitIndex.boundReadIndex(STALE_CACHED, REAL_COMMIT)).isEqualTo(REAL_COMMIT);
    assertThat(LeaderCommitIndex.boundReadIndex(REAL_COMMIT - 5, REAL_COMMIT)).as("an honest read index is kept").isEqualTo(REAL_COMMIT - 5);
    assertThat(LeaderCommitIndex.boundReadIndex(STALE_CACHED, LeaderCommitIndex.UNKNOWN)).as("nothing to bound it with").isEqualTo(STALE_CACHED);
  }

  private GroupInfoReply reply(final long cachedCommit, final RaftProtos.LogInfoProto logInfo) {
    return new GroupInfoReply(ClientId.randomId(), leader.getId(), RaftGroupId.randomId(), 1L,
        List.of(ProtoUtils.toCommitInfoProto(other, cachedCommit), ProtoUtils.toCommitInfoProto(leader, cachedCommit)),
        RaftGroup.valueOf(RaftGroupId.randomId(), leader, other), RaftProtos.RoleInfoProto.getDefaultInstance(), true, null,
        logInfo);
  }

  private static RaftProtos.LogInfoProto logInfo(final long committed, final long applied, final long lastEntry,
      final long lastSnapshot) {
    final RaftProtos.LogInfoProto.Builder builder = RaftProtos.LogInfoProto.newBuilder()
        .setCommitted(termIndex(committed))
        .setApplied(termIndex(applied))
        .setLastEntry(termIndex(lastEntry));
    if (lastSnapshot >= 0)
      builder.setLastSnapshot(termIndex(lastSnapshot));
    return builder.build();
  }

  private static RaftProtos.LogInfoProto logInfoWithoutCommitted(final long lastEntry, final long lastSnapshot) {
    final RaftProtos.LogInfoProto.Builder builder = RaftProtos.LogInfoProto.newBuilder();
    if (lastEntry >= 0)
      builder.setLastEntry(termIndex(lastEntry));
    if (lastSnapshot >= 0)
      builder.setLastSnapshot(termIndex(lastSnapshot));
    return builder.build();
  }

  private static RaftProtos.TermIndexProto termIndex(final long index) {
    return RaftProtos.TermIndexProto.newBuilder().setTerm(3L).setIndex(index).build();
  }
}
