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
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.StallAwareStopwatch;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.server.raftlog.RaftLog;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link GlobalConfiguration#HA_RAFT_LOG_METADATA} on, the default; {@link RaftLogMetadataDisabledHATest} runs the same
 * scenarios with it off. Off must not cost an acknowledged commit, nor delay it on the followers. The one difference allowed
 * is a node restarted without a majority: on, it replays its log up to the last commit; off, it waits for a leader.
 * <p>
 * The crash is a power loss that takes the data pages written since a point in time and leaves the Raft log, which is forced
 * to disk: the database directory is copied before the commits, the Raft storage after them, and the cluster is started again
 * on the two copies. A plain stop is no crash: it writes a snapshot marker, after which nothing is left to replay.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
// slow: several starts of a three-node cluster
@Tag("slow")
class RaftLogMetadataEnabledHATest extends BaseRaftHATest {
  private static final String TYPE    = "LogMetadata";
  private static final int    COMMITS = 30;

  protected boolean logMetadata() {
    return true;
  }

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  protected boolean persistentRaftStorage() {
    return true;
  }

  @Override
  protected int[] getServerToCheck() {
    return startedServers();
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    config.setValue(GlobalConfiguration.HA_RAFT_LOG_METADATA, logMetadata());
    // no marker while the test runs: the crash images are taken around it
    config.setValue(GlobalConfiguration.HA_SNAPSHOT_INTERVAL, 0L);
  }

  /**
   * The followers learn of each commit with nothing written after it, from the leader's next message and not from its next
   * heartbeat, and the log holds the extra entries only if asked.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  void everyNodeAppliesTheLastCommit() throws Exception {
    final int leader = requireLeaderIndex();
    createType(leader);
    waitForAllServers();
    final long before = lastRaftLogIndex(raft(leader));

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    for (int commit = 1; commit <= COMMITS; commit++) {
      commitRecords(leader, 1);
      final int expected = commit;
      Awaitility.await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(5)).until(() -> {
        for (int i = 0; i < getServerCount(); i++)
          if (localCount(i) != expected)
            return false;
        return true;
      });
    }
    // half the minimum election timeout is the heartbeat, 2.5 s: waiting for it costs more than a second a commit
    stopwatch.assertGaveUpWithin(COMMITS * 500L, "followers told of each commit at once, rather than at the next heartbeat");

    if (logMetadata())
      Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> commitIndexEntriesAfter(leader, before) > 0);
    else
      assertThat(commitIndexEntriesAfter(leader, before)).isZero();
    assertClusterConsistency();
  }

  /** Every node loses its unflushed pages at once: all the acknowledged commits come back from the log. */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aCrashOfTheWholeClusterLosesNoAcknowledgedCommit() throws Exception {
    commitThenCrashTheCluster();

    for (int i = 0; i < getServerCount(); i++)
      startServer(i);
    assertAllCommitsOnEveryNode();
  }

  /** One node comes back alone, without a majority. Whatever it could replay by then, it has everything once a leader is back. */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aNodeRestartedWithoutAMajority() throws Exception {
    commitThenCrashTheCluster();

    startServer(0);
    final RaftLog log = raft(0).getRaftDivision().getRaftLog();
    assertThat(raft(0).getLeaderId()).as("one node of three elects no leader").isNull();
    assertThat(log.getLastEntryTermIndex().getIndex()).as("the commits are in its log").isGreaterThanOrEqualTo(COMMITS);
    if (logMetadata())
      assertThat(awaitValue(COMMITS, () -> localCount(0))).as("replayed without a leader").isEqualTo(COMMITS);
    else {
      assertThat(log.getLastCommittedIndex()).as("it does not know what is committed").isEqualTo(RaftLog.INVALID_LOG_INDEX);
      assertThat(localCount(0)).as("so it replays nothing").isZero();
    }

    for (int i = 1; i < getServerCount(); i++)
      startServer(i);
    assertAllCommitsOnEveryNode();
  }

  /** Leaves every server stopped, with the data files as they were before the commits and the Raft log as it was after. */
  private void commitThenCrashTheCluster() throws Exception {
    final int leader = requireLeaderIndex();
    createType(leader);
    waitForAllServers();

    final int servers = getServerCount();
    final File[] live = new File[servers];
    final File[] raftStorage = new File[servers];
    final File[] images = new File[servers];
    for (int i = 0; i < servers; i++) {
      assertThat(raft(i).getStateMachine().getLatestSnapshotTermIndex()).as("no marker on server %d", i).isNull();
      live[i] = new File(getServerDatabase(i, getDatabaseName()).getDatabasePath()).getParentFile();
      raftStorage[i] = raft(i).getRaftStorageDir();
      images[i] = new File("target", "raft-log-metadata-crash-" + i);
      FileUtils.deleteRecursively(images[i]);
      FileUtils.copyDirectory(live[i], new File(images[i], "data"));
    }
    try {
      commitRecords(leader, COMMITS);
      waitForAllServers();
      if (logMetadata())
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(this::everyLogEndsWithACommitIndexEntry);
      for (int i = 0; i < servers; i++) {
        assertThat(raft(i).getStateMachine().getLatestSnapshotTermIndex()).as("no marker on server %d", i).isNull();
        FileUtils.copyDirectory(raftStorage[i], new File(images[i], "raft"));
      }

      for (int i = 0; i < servers; i++)
        getServer(i).stop();
      for (int i = 0; i < servers; i++) {
        FileUtils.deleteRecursively(live[i]);
        FileUtils.copyDirectory(new File(images[i], "data"), live[i]);
        FileUtils.deleteRecursively(raftStorage[i]);
        FileUtils.copyDirectory(new File(images[i], "raft"), raftStorage[i]);
      }
    } finally {
      for (final File image : images)
        FileUtils.deleteRecursively(image);
    }
  }

  private void assertAllCommitsOnEveryNode() throws Exception {
    assertThat(findLeaderIndex()).as("a leader is elected after the restart").isGreaterThanOrEqualTo(0);
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(awaitCountOn(i, TYPE, COMMITS)).as("server %d", i).isEqualTo(COMMITS);
    commitRecords(findLeaderIndex(), 1);
    for (int i = 0; i < getServerCount(); i++)
      assertThat(awaitCountOn(i, TYPE, COMMITS + 1)).as("server %d after one more commit", i).isEqualTo(COMMITS + 1);
    assertClusterConsistency();
  }

  protected void createType(final int server) {
    getServerDatabase(server, getDatabaseName()).command("sql", "CREATE DOCUMENT TYPE " + TYPE).close();
  }

  /** One commit per record. */
  protected void commitRecords(final int server, final int commits) {
    final Database db = getServerDatabase(server, getDatabaseName());
    for (int i = 0; i < commits; i++) {
      final int id = i;
      db.transaction(() -> db.newDocument(TYPE).set("id", id).save());
    }
  }

  protected RaftHAServer raft(final int server) {
    return getRaftPlugin(server).getRaftHAServer();
  }

  /** The log entries after {@code afterIndex} that only record the commit index. */
  protected long commitIndexEntriesAfter(final int server, final long afterIndex) throws IOException {
    final RaftLog log = raft(server).getRaftDivision().getRaftLog();
    final long last = log.getLastEntryTermIndex().getIndex();
    long found = 0;
    for (long i = afterIndex + 1; i <= last; i++) {
      final LogEntryProto entry = log.get(i);
      assertThat(entry).as("log entry %d", i).isNotNull();
      if (entry.hasMetadataEntry())
        ++found;
    }
    return found;
  }

  private boolean everyLogEndsWithACommitIndexEntry() throws IOException {
    for (int i = 0; i < getServerCount(); i++) {
      final RaftLog log = raft(i).getRaftDivision().getRaftLog();
      if (!log.get(log.getLastEntryTermIndex().getIndex()).hasMetadataEntry())
        return false;
    }
    return true;
  }

  /** What this node's own copy holds, asking no other node. */
  private long localCount(final int server) {
    return getServerDatabase(server, getDatabaseName()).countType(TYPE, false);
  }
}
