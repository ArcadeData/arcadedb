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
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.utility.FailPoints;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14339: a {@code TRUNCATE TYPE} is bound to the leadership session it started in. It drops the indexes of the type, keeps
 * their definitions for the leader to rebuild, and deletes the records in committed batches. A leader that steps down while alive
 * could go on committing those batches through the new leader, deleting records under the indexes the new leader rebuilds (the hazard
 * of #4352). So before each batch the truncate checks that this node still leads in the term it started in, and fails with a
 * retryable error when it does not. A batch already on its way when leadership moves meets the refusal of a transaction prepared
 * before a schema change ({@link ReplicatedSchemaConflictException}).
 */
class TruncateTypeLeaderChangeHATest extends BaseRaftHATest {
  private static final String TYPE    = "Truncated";
  private static final String UNIQUE  = TYPE + "[id]";
  private static final int    BATCH   = 10;
  private static final int    RECORDS = 5 * BATCH;

  private int batchSizeBefore;

  @Override
  protected int getServerCount() {
    return 3;
  }

  @BeforeEach
  void createTheType() {
    batchSizeBefore = GlobalConfiguration.TRUNCATE_BATCH_SIZE.getValueAsInteger();
    GlobalConfiguration.TRUNCATE_BATCH_SIZE.setValue(BATCH);

    final Database db = getServerDatabase(requireLeaderIndex(), getDatabaseName());
    db.command("sql", "CREATE DOCUMENT TYPE " + TYPE).close();
    db.command("sql", "CREATE PROPERTY " + TYPE + ".id INTEGER").close();
    db.command("sql", "CREATE PROPERTY " + TYPE + ".v INTEGER").close();
    db.command("sql", "CREATE INDEX ON " + TYPE + " (id) UNIQUE").close();
    db.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        db.newDocument(TYPE).set("id", i).set("v", i).save();
    });
    waitForAllServers();
  }

  @AfterEach
  void restore() {
    FailPoints.disarmAll();
    RaftReplicatedDatabase.TEST_PRE_DISPATCH_HOOK = null;
    GlobalConfiguration.TRUNCATE_BATCH_SIZE.setValue(batchSizeBefore);
  }

  /** The leader hands its leadership over after the first batch: the truncate stops, and the new leader receives no more deletes. */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  void aLeaderThatStepsDownStopsDeleting() {
    final int leader = requireLeaderIndex();
    final int next = firstFollowerOf(leader);
    final AtomicInteger batches = new AtomicInteger();
    FailPoints.arm(FailPoints.TRUNCATE_AFTER_BATCH, point -> {
      if (batches.incrementAndGet() == 1)
        moveLeadership(leader, next);
    });

    final Database db = getServerDatabase(leader, getDatabaseName());
    assertThatThrownBy(() -> db.command("sql", "TRUNCATE TYPE " + TYPE).close()).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining("not deleted");

    assertThat(batches.get()).as("no batch may be committed once the transfer was observed").isEqualTo(1);
    waitForAllServers();
    final List<Integer> bucketIds = getServerDatabase(leader, getDatabaseName()).getSchema().getType(TYPE).getBucketIds(false);
    for (int i = 0; i < getServerCount(); i++) {
      final Database node = getServerDatabase(i, getDatabaseName());
      assertThat(node.countType(TYPE, false)).as("records left on server %d", i).isEqualTo(RECORDS - BATCH);
      // a definition names the bucket file ids of its type, and the new leader discards one whose type holds none of them: the ids
      // are the leader's on every node, so the node that leads next does not take a valid definition for one of another type
      assertThat(node.getSchema().getType(TYPE).getBucketIds(false)).as("bucket ids on server %d", i).isEqualTo(bucketIds);
    }
    // the refusal of the rebuild on the node that no longer leads is retryable and marks nothing: the new leader rebuilds the index
    // over the records left, and the creation reaches every node
    awaitTheIndexRebuiltOnEveryServer(RECORDS - BATCH);
  }

  /**
   * The leadership moves after the last FULL batch: the records left make a partial batch, which only the final commit of the deletion
   * would commit. It is checked like the others, so none of its records is deleted through the new leader.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aLeaderThatStepsDownBeforeThePartialLastBatchStopsDeleting() {
    final int leader = requireLeaderIndex();
    final int next = firstFollowerOf(leader);
    final int partial = BATCH / 2;
    final int records = RECORDS - BATCH + partial;
    final Database db = getServerDatabase(leader, getDatabaseName());
    db.transaction(() -> db.command("sql", "DELETE FROM " + TYPE + " WHERE id >= ?", records).close());
    waitForAllServers();
    final int fullBatches = records / BATCH;

    final AtomicInteger batches = new AtomicInteger();
    FailPoints.arm(FailPoints.TRUNCATE_AFTER_BATCH, point -> {
      if (batches.incrementAndGet() == fullBatches)
        moveLeadership(leader, next);
    });

    assertThatThrownBy(() -> db.command("sql", "TRUNCATE TYPE " + TYPE).close()).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining("not deleted");

    assertThat(batches.get()).as("the leadership moved after the last full batch").isEqualTo(fullBatches);
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(getServerDatabase(i, getDatabaseName()).countType(TYPE, false))
          .as("no record of the partial batch is deleted on server %d", i).isEqualTo(partial);
    awaitTheIndexRebuiltOnEveryServer(partial);
  }

  /**
   * The old leader ends its truncate while it applies the entry with which the new leader creates the index again (issue #16274). The
   * truncate has read its definition and is about to create the index when the apply thread starts to load the schema: that load must
   * not let it create the index too, on this node only and over the one the load publishes. The creation is refused as on any node that
   * does not lead, and every node serves the index of the new leader.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void theOldLeaderDoesNotCreateTheIndexWhileItLoadsTheOneOfTheNewLeader() {
    final int leader = requireLeaderIndex();
    final int next = firstFollowerOf(leader);
    final LocalSchema oldLeaderSchema = (LocalSchema) getServerDatabase(leader, getDatabaseName()).getSchema().getEmbedded();

    final Thread truncating = Thread.currentThread();
    final CountDownLatch aboutToCreate = new CountDownLatch(1);
    final CountDownLatch loading = new CountDownLatch(1);
    final AtomicBoolean moved = new AtomicBoolean();
    final AtomicBoolean triedDuringTheLoad = new AtomicBoolean();
    final AtomicBoolean changedDuringTheLoad = new AtomicBoolean();
    FailPoints.arm(FailPoints.TRUNCATE_AFTER_BATCH, point -> {
      if (moved.compareAndSet(false, true))
        moveLeadership(leader, next);
    });
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (Thread.currentThread() == truncating) {
        aboutToCreate.countDown();
        awaitLatch(loading, 60);
      } else
        // the new leader: its index reaches the old one only once the truncate there is past the read of the definition
        awaitLatch(aboutToCreate, 60);
    });
    FailPoints.arm(FailPoints.SCHEMA_READING_CONFIGURATION, point -> {
      if (aboutToCreate.getCount() > 0 || loading.getCount() == 0 || !oldLeaderSchema.isLoadingOnCurrentThread())
        return;
      loading.countDown();
      // Refused or not, the truncate then needs the monitor of the schema, which this load holds. Bounded, as a truncate that goes on
      // creating the index here commits through the cluster, which can need this very thread
      for (int i = 0; i < 1_000 && !triedDuringTheLoad.get(); i++) {
        triedDuringTheLoad.set(truncating.getState() == Thread.State.BLOCKED);
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
      }
      // where it waits tells the two apart whatever comes next: inside the schema change, or after its refusal
      changedDuringTheLoad.set(
          Stream.of(truncating.getStackTrace()).anyMatch(frame -> "recordFileChanges".equals(frame.getMethodName())));
    });

    final Database db = getServerDatabase(leader, getDatabaseName());
    assertThatThrownBy(() -> db.command("sql", "TRUNCATE TYPE " + TYPE).close()).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining("not deleted");
    assertThat(loading.getCount()).as("the old leader applied the index of the new one during the truncate").isZero();
    assertThat(triedDuringTheLoad).as("the creation was tried while the load was held").isTrue();
    assertThat(changedDuringTheLoad).as("the schema change runs on a node that does not lead").isFalse();

    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(getServerDatabase(i, getDatabaseName()).countType(TYPE, false)).as("records left on server %d", i)
          .isEqualTo(RECORDS - BATCH);
    awaitTheIndexRebuiltOnEveryServer(RECORDS - BATCH);
    final List<String> bucketIndexes = bucketIndexesOn(next);
    for (int i = 0; i < getServerCount(); i++)
      assertThat(bucketIndexesOn(i)).as("server %d serves the index of the new leader", i).isEqualTo(bucketIndexes);
  }

  /**
   * A truncate run on a node that does not lead, without forwarding it (on the embedded database of a follower), reads no leadership
   * term: it is refused before it claims or drops anything.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aTruncateOnANodeThatDoesNotLeadDropsNothing() {
    final int follower = firstFollowerOf(requireLeaderIndex());
    final DatabaseInternal served = (DatabaseInternal) getServerDatabase(follower, getDatabaseName());
    assertThat(served.getLeadershipTerm()).isEqualTo(-1L);
    // the point is reached right before the claim: the refusal comes first. The schema guard of a follower would refuse the drop
    // after the claim anyway, so the state below alone cannot tell the two apart
    final AtomicInteger claims = new AtomicInteger();
    FailPoints.arm(FailPoints.TRUNCATE_BEFORE_CLAIM, point -> claims.incrementAndGet());

    assertThatThrownBy(() -> served.getEmbedded().command("sql", "TRUNCATE TYPE " + TYPE).close()).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining("was not run").hasMessageContaining("Nothing was deleted");
    assertThat(claims.get()).as("refused before the claim").isZero();

    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++) {
      final Database node = getServerDatabase(i, getDatabaseName());
      assertThat(node.countType(TYPE, false)).as("records on server %d", i).isEqualTo(RECORDS);
      assertThat(node.getSchema().existsIndex(UNIQUE)).as("the index is still there on server %d", i).isTrue();
      assertThat(node.getSchema().getIndexByName(UNIQUE).countEntries()).isEqualTo(RECORDS);
      assertThat(((LocalSchema) node.getSchema().getEmbedded()).getPendingIndexRebuilds()).as("no definition kept on server %d", i)
          .isEmpty();
    }
  }

  /**
   * The node loses its leadership after the first batch and wins it back before the next one: it leads again, but in another term, and
   * another leader may have started rebuilding meanwhile. The truncate stops all the same, and its own rebuild succeeds on the node.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aLeaderThatLosesAndRegainsLeadershipStopsDeleting() {
    final int leader = requireLeaderIndex();
    final int other = firstFollowerOf(leader);
    final AtomicInteger batches = new AtomicInteger();
    final AtomicLong termBefore = new AtomicLong(-1);
    final AtomicLong termAfter = new AtomicLong(-1);
    FailPoints.arm(FailPoints.TRUNCATE_AFTER_BATCH, point -> {
      if (batches.incrementAndGet() == 1) {
        termBefore.set(raft(leader).getCurrentTerm());
        moveLeadership(leader, other);
        moveLeadership(other, leader);
        termAfter.set(raft(leader).getCurrentTerm());
      }
    });

    final Database db = getServerDatabase(leader, getDatabaseName());
    assertThatThrownBy(() -> db.command("sql", "TRUNCATE TYPE " + TYPE).close()).isInstanceOf(NeedRetryException.class)
        .hasMessageContaining("not deleted");

    assertThat(raft(leader).isLeader()).as("the node leads again").isTrue();
    assertThat(termAfter.get()).as("in another term").isGreaterThan(termBefore.get());
    assertThat(batches.get()).as("no batch may be committed once the leadership was lost").isEqualTo(1);
    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++)
      assertThat(getServerDatabase(i, getDatabaseName()).countType(TYPE, false)).as("records left on server %d", i)
          .isEqualTo(RECORDS - BATCH);
    awaitTheIndexRebuiltOnEveryServer(RECORDS - BATCH);
  }

  /**
   * A batch prepared by the old leader is held between its preparation and its dispatch while leadership moves and the new leader
   * creates an index on the type. The batch carries no entry for that index, and the new leader refuses it as prepared before a
   * schema change: index and records agree on every node.
   */
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES)
  void aBatchInFlightMeetsTheSchemaConflict() throws Exception {
    final int leader = requireLeaderIndex();
    final int next = firstFollowerOf(leader);
    final AtomicReference<Thread> truncating = new AtomicReference<>();
    final CountDownLatch held = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicBoolean droppedWhenHeld = new AtomicBoolean();
    RaftReplicatedDatabase.TEST_PRE_DISPATCH_HOOK = name -> {
      if (Thread.currentThread() != truncating.get() || held.getCount() == 0)
        return;
      droppedWhenHeld.set(!getServerDatabase(leader, getDatabaseName()).getSchema().existsIndex(UNIQUE));
      held.countDown();
      try {
        release.await();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<?> truncate = executor.submit(() -> {
        truncating.set(Thread.currentThread());
        getServerDatabase(leader, getDatabaseName()).command("sql", "TRUNCATE TYPE " + TYPE).close();
        return null;
      });
      assertThat(held.await(2, TimeUnit.MINUTES)).as("the first batch reaches its dispatch").isTrue();
      assertThat(droppedWhenHeld).as("the held commit is a batch: the indexes are dropped").isTrue();

      moveLeadership(leader, next);
      // the new leader creates the dropped index in the background: a batch released meanwhile meets the refusal of a leader running a
      // schema change instead, retryable too but not the one under test
      awaitTheIndexRebuiltOnEveryServer(RECORDS);
      getServerDatabase(next, getDatabaseName()).command("sql", "CREATE INDEX ON " + TYPE + " (v) NOTUNIQUE").close();
      release.countDown();

      final Throwable failure = catchFailure(truncate);
      assertThat(conflictIn(failure)).as("the batch is refused as prepared before the schema change: %s", failure).isTrue();
    } finally {
      release.countDown();
      executor.shutdown();
      assertThat(executor.awaitTermination(2, TimeUnit.MINUTES)).isTrue();
    }

    waitForAllServers();
    for (int i = 0; i < getServerCount(); i++) {
      final Database node = getServerDatabase(i, getDatabaseName());
      final long records = node.countType(TYPE, false);
      assertThat(records).as("no record of the refused batch is deleted on server %d", i).isEqualTo(RECORDS);
      assertThat(node.getSchema().getIndexByName(TYPE + "[v]").countEntries()).as("index and records agree on server %d", i)
          .isEqualTo(records);
    }
    awaitTheIndexRebuiltOnEveryServer(RECORDS);
  }

  /**
   * Waits until every server has the {@link #UNIQUE} index again, over {@code records} records, and no definition left to rebuild.
   * The leader creates the index in the background, so {@link #waitForAllServers()} cannot wait for it: the creation may not be in the
   * log yet. A test that ends before it is replicated has its databases compared while only some of them have the index (issue #15845).
   */
  private void awaitTheIndexRebuiltOnEveryServer(final long records) {
    for (int i = 0; i < getServerCount(); i++) {
      final int server = i;
      Awaitility.await().atMost(Duration.ofMinutes(2)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
        final Database node = getServerDatabase(server, getDatabaseName());
        assertThat(((LocalSchema) node.getSchema().getEmbedded()).getPendingIndexRebuilds()).as("no definition left on server %d",
            server).isEmpty();
        assertThat(node.getSchema().existsIndex(UNIQUE)).as("the index is rebuilt on server %d", server).isTrue();
        assertThat(node.getSchema().getIndexByName(UNIQUE).countEntries()).as("over the records left on server %d", server)
            .isEqualTo(records);
      });
    }
  }

  /** Transfers the leadership from {@code from} to {@code to} and waits until {@code from} no longer leads and {@code to} is ready. */
  private void moveLeadership(final int from, final int to) {
    raft(from).transferLeadership(peerIdForIndex(to), 10_000);
    Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(50))
        .until(() -> !raft(from).isLeader() && raft(to).isLeaderReady());
  }

  private List<String> bucketIndexesOn(final int server) {
    final TypeIndex index = (TypeIndex) getServerDatabase(server, getDatabaseName()).getSchema().getIndexByName(UNIQUE);
    return Stream.of(index.getIndexesOnBuckets()).map(Index::getName).sorted().toList();
  }

  private static boolean awaitLatch(final CountDownLatch latch, final int seconds) {
    try {
      return latch.await(seconds, TimeUnit.SECONDS);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  private RaftHAServer raft(final int serverIndex) {
    return getRaftPlugin(serverIndex).getRaftHAServer();
  }

  private static Throwable catchFailure(final Future<?> future) throws InterruptedException {
    try {
      future.get(2, TimeUnit.MINUTES);
      return null;
    } catch (final ExecutionException e) {
      return e.getCause();
    } catch (final TimeoutException e) {
      throw new AssertionError("the truncate did not end", e);
    }
  }

  private static boolean conflictIn(Throwable failure) {
    for (int depth = 0; failure != null && depth < 16; depth++, failure = failure.getCause())
      if (failure instanceof ReplicatedSchemaConflictException)
        return true;
    return false;
  }
}
