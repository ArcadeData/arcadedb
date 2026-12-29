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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * HA replication of the disjoint-slot page merge (TX_PAGE_SLOT_MERGE) against a real 3-node cluster: a page merged on
 * the leader must replay identically on every follower.
 */
class SlotMergeReplicationIT extends BaseRaftHATest {
  private static final int RECORDS            = 12;
  private static final int UPDATES_PER_RECORD = 60;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.TX_PAGE_SLOT_MERGE.setValue(true);
  }

  /**
   * HA replication regression for the disjoint-slot merge (#5381). The whole fix rests on one property: a page rebased
   * on the LEADER at commit ships its post-merge image in the WAL buffer, and followers replay that image verbatim in
   * Raft log order, so no replica can diverge. Every other test for this fix runs embedded/single-JVM; this one locks
   * the property in against a real 3-node cluster.
   * <p>
   * The workload mirrors the engine-level
   * {@code ConcurrentEdgeWriteRegressionTest.FalseConflict#concurrentInPlaceUpdatesOfDistinctCoLocatedRecords}: several records packed onto
   * a single bucket page (BUCKETS 1), one owner thread per record hammering same-width in-place updates - the same
   * shape as #5381's fixed-width RID->RID head-pointer flip. Because owners are disjoint, every page-version conflict
   * is provably false, and with 3-phase commit's lock-free replication window those conflicts really do occur on the
   * leader. The merge must fire there (asserted via the leader's txPageSlotMerges counter). Afterwards every node must hold,
   * for every record, EXACTLY the last value written - checked per-replica by value and byte-for-byte by
   * {@link #assertClusterConsistency()}: a merged page that replayed wrong on a follower would break both.
   */
  // Regression for #5381: distinct slot updates merge and replicate intact
  @Test
  void distinctSlotUpdatesMergeAndReplicateIntact() throws Exception {
    final int leaderIndex = 0;

    // Single bucket: every Doc lands on the same page(s), so in-place updates to DIFFERENT records collide falsely
    // at page granularity - the exact #5381 shape. Fixed-width tag => every update is a same-size overwrite (the
    // merge deliberately does not cover record growth).
    executeCommand(leaderIndex, "sql", "CREATE document TYPE Doc BUCKETS 1");
    executeCommand(leaderIndex, "sql", "CREATE PROPERTY Doc.id INTEGER");
    executeCommand(leaderIndex, "sql", "CREATE PROPERTY Doc.tag STRING");
    for (int r = 0; r < RECORDS; r++)
      executeCommand(leaderIndex, "sql", "INSERT INTO Doc SET id = " + r + ", tag = '" + String.format("%08d", 0) + "'");
    waitForReplicationIsCompleted(leaderIndex);

    final AtomicInteger successCount = new AtomicInteger();
    final ExecutorService executor = Executors.newFixedThreadPool(RECORDS);
    final List<Future<?>> futures = new ArrayList<>();

    for (int t = 0; t < RECORDS; t++) {
      final int recordId = t;
      futures.add(executor.submit(() -> {
        for (int i = 1; i <= UPDATES_PER_RECORD; i++) {
          try {
            // "commit retry" keeps the workload robust under HA hiccups (leader step-down etc.); the disjoint-slot
            // merge is what actually absorbs the false page conflicts, proven below by the leader's merge counter.
            final JSONObject response = executeCommand(leaderIndex, "sqlscript",
                "BEGIN;UPDATE Doc SET tag = '" + String.format("%08d", i) + "' WHERE id = " + recordId + ";commit retry 100;");
            assertThat(response).withFailMessage("Update returned null: record=%d seq=%d", recordId, i).isNotNull();
            successCount.incrementAndGet();
          } catch (final Exception e) {
            fail("Update failed: record=" + recordId + " seq=" + i + " error=" + e.getMessage());
          }
        }
      }));
    }

    for (final Future<?> f : futures)
      f.get(120, TimeUnit.SECONDS);
    executor.shutdown();
    assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    assertThat(successCount.get()).isEqualTo(RECORDS * UPDATES_PER_RECORD);

    // The merge must actually have fired on the leader (0 would mean no false conflict ever hit the merge path).
    final long merges = ((DatabaseInternal) getServerDatabase(leaderIndex, getDatabaseName())).getPageManager().getStats().txPageSlotMerges;
    assertThat(merges).as("disjoint-slot merge must fire on the leader").isGreaterThan(0);

    // Byte-for-byte replica equality (the property the whole fix rests on).
    assertClusterConsistency();

    // PER-REPLICA VALUE CHECK: every record holds EXACTLY its owner's last written value on EVERY node. A merged
    // page that replayed wrong on a follower (lost/torn/cross-record byte) would fail here.
    final String expected = String.format("%08d", UPDATES_PER_RECORD);
    for (int s = 0; s < getServerCount(); s++)
      for (int r = 0; r < RECORDS; r++) {
        final JSONObject result = executeCommand(s, "sql", "SELECT tag FROM Doc WHERE id = " + r);
        final String tag = result.getJSONObject("result").getJSONArray("records").getJSONObject(0).getString("tag");
        assertThat(tag).as("server %d record %d", s, r).isEqualTo(expected);
      }
  }

  private static final int SURVIVORS          = 10;
  private static final int DELETE_UPDATES_PER_RECORD = 40;

  private static final int CHURN_THREADS      = 5;
  private static final int CHURN_ROUNDS       = 20;

  /**
   * HA replication regression for the DELETE half of the disjoint-slot merge (#5569), the counterpart of
   * {@link SlotMergeReplicationIT}. A delete rebased on the LEADER frees a slot on a page image the followers never
   * computed themselves: they replay the leader's post-merge page verbatim in Raft log order. If a merged delete
   * produced a page the leader alone considered correct - a freed slot, a wiped record body, a shifted layout after the
   * commit-time compression - the replicas would diverge on the very first one.
   * <p>
   * The workload packs everything onto a single bucket page (BUCKETS 1): survivor records are hammered with same-width
   * in-place updates while other threads keep inserting and deleting short-lived records on the same page. Every
   * page-version conflict between the two is provably false, so the merge must fire on the leader, and afterwards the
   * three nodes must be byte-for-byte identical and hold exactly the survivors with their last written value.
   */
  // Regression for #5569: merged deletes replicate intact
  @Test
  void mergedDeletesReplicateIntact() throws Exception {
    final int leaderIndex = 0;

    executeCommand(leaderIndex, "sql", "CREATE document TYPE Doc BUCKETS 1");
    executeCommand(leaderIndex, "sql", "CREATE PROPERTY Doc.id INTEGER");
    executeCommand(leaderIndex, "sql", "CREATE PROPERTY Doc.tag STRING");
    for (int r = 0; r < SURVIVORS; r++)
      executeCommand(leaderIndex, "sql", "INSERT INTO Doc SET id = " + r + ", tag = '" + String.format("%08d", 0) + "'");
    waitForReplicationIsCompleted(leaderIndex);

    final AtomicInteger updates = new AtomicInteger();
    final AtomicInteger deletes = new AtomicInteger();
    final ExecutorService executor = Executors.newFixedThreadPool(SURVIVORS + CHURN_THREADS);
    final List<Future<?>> futures = new ArrayList<>();

    // Fixed-width tag => every update is a same-size in-place overwrite of ONE slot.
    for (int t = 0; t < SURVIVORS; t++) {
      final int recordId = t;
      futures.add(executor.submit(() -> {
        for (int i = 1; i <= DELETE_UPDATES_PER_RECORD; i++) {
          try {
            assertThat(executeCommand(leaderIndex, "sqlscript",
                "BEGIN;UPDATE Doc SET tag = '" + String.format("%08d", i) + "' WHERE id = " + recordId + ";commit retry 100;"))
                .withFailMessage("Update returned null: record=%d seq=%d", recordId, i).isNotNull();
            updates.incrementAndGet();
          } catch (final Exception e) {
            fail("Update failed: record=" + recordId + " seq=" + i + " error=" + e.getMessage());
          }
        }
      }));
    }

    // Short-lived records created and then deleted on the same page the updaters are writing to. The delete is the
    // operation under test; the insert only keeps feeding the page fresh victims.
    for (int t = 0; t < CHURN_THREADS; t++) {
      final int churnId = 1000 + t * CHURN_ROUNDS;
      futures.add(executor.submit(() -> {
        for (int i = 0; i < CHURN_ROUNDS; i++) {
          final int id = churnId + i;
          try {
            executeCommand(leaderIndex, "sqlscript",
                "BEGIN;INSERT INTO Doc SET id = " + id + ", tag = '" + String.format("%08d", id) + "';commit retry 100;");
            executeCommand(leaderIndex, "sqlscript", "BEGIN;DELETE FROM Doc WHERE id = " + id + ";commit retry 100;");
            deletes.incrementAndGet();
          } catch (final Exception e) {
            fail("Churn failed: id=" + id + " error=" + e.getMessage());
          }
        }
      }));
    }

    for (final Future<?> f : futures)
      f.get(180, TimeUnit.SECONDS);
    executor.shutdown();
    assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    assertThat(updates.get()).isEqualTo(SURVIVORS * DELETE_UPDATES_PER_RECORD);
    assertThat(deletes.get()).isEqualTo(CHURN_THREADS * CHURN_ROUNDS);

    // The merge must actually have fired on the leader (0 would mean no false conflict ever reached the merge path).
    final long merges = ((DatabaseInternal) getServerDatabase(leaderIndex,
        getDatabaseName())).getPageManager().getStats().txPageSlotMerges;
    assertThat(merges).as("disjoint-slot merge must fire on the leader").isGreaterThan(0);

    // Byte-for-byte replica equality: the property a merged delete could break on its own.
    assertClusterConsistency();

    // PER-REPLICA CHECK: only the survivors are left, each with EXACTLY its owner's last written value.
    final String expected = String.format("%08d", DELETE_UPDATES_PER_RECORD);
    for (int s = 0; s < getServerCount(); s++) {
      final JSONObject count = executeCommand(s, "sql", "SELECT count(@rid) AS total FROM Doc");
      assertThat(count.getJSONObject("result").getJSONArray("records").getJSONObject(0).getLong("total"))
          .as("server %d must hold only the survivors", s).isEqualTo(SURVIVORS);

      for (int r = 0; r < SURVIVORS; r++) {
        final JSONObject result = executeCommand(s, "sql", "SELECT tag FROM Doc WHERE id = " + r);
        final String tag = result.getJSONObject("result").getJSONArray("records").getJSONObject(0).getString("tag");
        assertThat(tag).as("server %d record %d", s, r).isEqualTo(expected);
      }
    }
  }

  /**
   * Issue #15843: a merge on the leader that replays nothing on a page (its only record there was created and deleted again) must not
   * advance the version of the page. The followers are never sent that version, so they refused the next commit to the page as a WAL
   * version gap, quarantined the database and installed a snapshot, all of them at once.
   */
  // Regression for #15843: a merge that changes nothing leaves no version gap
  @Test
  void mergedPagesWithoutChangesLeaveNoVersionGapOnTheFollowers() throws Exception {
    final Database leader = getServerDatabase(findLeaderIndex(), getDatabaseName());
    leader.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 1").close();
    leader.command("sql", "CREATE VERTEX TYPE Node BUCKETS 1").close();
    leader.command("sql", "CREATE EDGE TYPE Link BUCKETS 1").close();
    leader.transaction(() -> {
      leader.command("sql", "INSERT INTO Doc SET k = 1, n = 0").close();
      for (int i = 0; i < 4; i++)
        leader.command("sql", "INSERT INTO Node SET id = " + i).close();
      leader.command("opencypher", "MATCH (a:Node {id: 0}), (b:Node {id: 1}) CREATE (a)-[:Link]->(b)").close();
      leader.command("opencypher", "MATCH (a:Node {id: 2}), (b:Node {id: 3}) CREATE (a)-[:Link]->(b)").close();
    });

    final AtomicInteger gaps = new AtomicInteger();
    ArcadeStateMachine.TEST_WAL_GAP_COUNTER = gaps;
    try {
      leader.begin();
      leader.command("sql", "INSERT INTO Doc SET k = 2").close();
      leader.command("sql", "DELETE FROM Doc WHERE k = 2").close();
      commitFromAnotherThread(leader, "sql", "UPDATE Doc SET n = 1 WHERE k = 1");
      leader.commit();
      commitFromAnotherThread(leader, "sql", "UPDATE Doc SET n = 2 WHERE k = 1");

      final String link = "MATCH (a:Node {id: 2}), (b:Node {id: 3}) CREATE (a)-[:Link]->(b)";
      leader.begin();
      leader.command("opencypher", "MATCH (a:Node {id: 0}), (b:Node {id: 1}) CREATE (a)-[:Link {tmp: true}]->(b)").close();
      leader.command("opencypher", "MATCH (:Node {id: 0})-[e:Link {tmp: true}]->() DELETE e").close();
      commitFromAnotherThread(leader, "opencypher", link);
      leader.commit();
      commitFromAnotherThread(leader, "opencypher", link);

      assertClusterConsistency();
      assertThat(gaps.get()).as("WAL version gaps met by the followers").isZero();
    } finally {
      ArcadeStateMachine.TEST_WAL_GAP_COUNTER = null;
    }

    for (int s = 0; s < getServerCount(); s++) {
      final Database replica = getServerDatabase(s, getDatabaseName());
      try (final ResultSet rs = replica.query("sql", "SELECT n FROM Doc")) {
        assertThat(rs.next().<Integer>getProperty("n")).as("server %d", s).isEqualTo(2);
        assertThat(rs.hasNext()).as("server %d", s).isFalse();
      }
      try (final ResultSet rs = replica.query("opencypher", "MATCH (:Node)-[e:Link]->(:Node) RETURN count(e) AS c")) {
        assertThat(rs.next().<Long>getProperty("c")).as("server %d", s).isEqualTo(4L);
      }
    }
  }

  private static void commitFromAnotherThread(final Database database, final String language, final String command) throws Exception {
    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      executor.submit(() -> database.transaction(() -> database.command(language, command).close())).get(60, TimeUnit.SECONDS);
    } finally {
      executor.shutdown();
    }
  }
}
