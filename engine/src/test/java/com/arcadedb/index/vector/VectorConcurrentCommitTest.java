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
package com.arcadedb.index.vector;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.Pair;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.offset;

/**
 * Commits that run while a vector index is rebuilt or searched: a rebuild keeps the location of an entry a commit
 * replayed before its snapshot and drops a record removed while it ran, and a search neither misses a record whose vector
 * is replaced nor caches a stale read of it. Each nested class keeps the fixture of the regression test it was folded from.
 */
class VectorConcurrentCommitTest {
  /**
   * A commit replays its index operations in its first phase, which hands out the new vector id and records its location, and
   * writes the pages in its second phase, which is when a reader of the pages can see them. A full rebuild that takes its snapshot
   * of the id sequence in between reads pages without the entry and carries over only the ids from the snapshot on, so the id
   * of the update it never read, and was not handed after the snapshot, got no location: the record held a vector in the pages
   * and none in the location index, and the index counted one record short until the next rebuild (issue #12828).
   */
  @Nested
  class RebuildSnapshotInFlightCommit {
    private static final String DB_PATH    = "target/test-databases/Issue12828RebuildSnapshotInFlightCommitTest";
    private static final int    DIMENSIONS = 8;
    private static final int    BASE       = 120;

    private final Random    random = new Random(12828);
    private final List<RID> rids   = new ArrayList<>();

    @BeforeEach
    void setUp() {
      FileUtils.deleteRecursively(new File(DB_PATH));
    }

    @AfterEach
    void tearDown() {
      FileUtils.deleteRecursively(new File(DB_PATH));
    }

    // Regression: #12828
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void anUpdateReplayedBeforeTheRebuildSnapshotAndFlushedAfterItKeepsItsLocation() throws Exception {
      withIndex((db, index) -> {
        final RID updated = rids.get(7);
        final float[] newVector = vector();
        rebuildWhileACommitIsBetweenItsPhases(db, index, () -> {
          final MutableDocument document = db.lookupByRID(updated, true).asDocument().modify();
          document.set("vector", newVector);
          document.save();
        });

        assertThat(index.residentLocationsForTest().getVectorIdsForRid(updated)).as("the updated record keeps a live vector id").hasSize(1);
        assertThat(index.countEntries()).as("one vector per record").isEqualTo(BASE);
        // The record is found by its new vector: the id the publish carried over is live, so the delta entry of the update is kept
        assertNearestIs(db, index, newVector, updated);
      });
    }

    // Regression: #12828
    /**
     * The same window for an insert: its id was handed out before the snapshot and its page was written after the read.
     */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void anInsertReplayedBeforeTheRebuildSnapshotAndFlushedAfterItKeepsItsLocation() throws Exception {
      withIndex((db, index) -> {
        final float[] vector = vector();
        final AtomicReference<RID> inserted = new AtomicReference<>();
        rebuildWhileACommitIsBetweenItsPhases(db, index,
            () -> inserted.set(db.newDocument("Doc").set("vector", vector).save().getIdentity()));

        assertThat(index.residentLocationsForTest().getVectorIdsForRid(inserted.get())).as("the inserted record has a live vector id")
            .hasSize(1);
        assertThat(index.countEntries()).as("one vector per record").isEqualTo(BASE + 1);
        assertNearestIs(db, index, vector, inserted.get());

        // The location is what the delete writes its tombstone from: without it the next rebuild finds the vector live on the pages
        db.transaction(() -> db.lookupByRID(inserted.get(), false).asDocument().delete());
        index.buildVectorGraphNow();
        assertThat(index.countEntries()).isEqualTo(BASE);
      });
    }

    // Regression: #12828
    /**
     * The delete mix of the issue: a delete and an update in the same in-flight commit. The deleted record must stay deleted (the
     * extra pass must not bring back an id the replay tombstoned) and the surviving one must keep its location.
     */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aDeleteAndAnUpdateReplayedBeforeTheRebuildSnapshotLeaveOnlyTheSurvivorLive() throws Exception {
      withIndex((db, index) -> {
        final RID deleted = rids.get(3);
        final RID updated = rids.get(11);
        final float[] newVector = vector();
        rebuildWhileACommitIsBetweenItsPhases(db, index, () -> {
          db.lookupByRID(deleted, false).asDocument().delete();
          final MutableDocument document = db.lookupByRID(updated, true).asDocument().modify();
          document.set("vector", newVector);
          document.save();
        });

        final VectorLocationIndex locations = index.residentLocationsForTest();
        assertThat(locations.getVectorIdsForRid(deleted)).as("the deleted record has no live vector id").isEmpty();
        assertThat(locations.getVectorIdsForRid(updated)).as("the updated record keeps a live vector id").hasSize(1);
        assertThat(index.countEntries()).as("one vector per surviving record").isEqualTo(BASE - 1);
        assertNearestIs(db, index, newVector, updated);

        // A second rebuild with no commit in flight agrees with the first
        index.buildVectorGraphNow();
        assertThat(index.countEntries()).isEqualTo(BASE - 1);
        assertThat(index.residentLocationsForTest().getVectorIdsForRid(deleted)).isEmpty();
      });
    }

    /**
     * Runs {@code changes} in a transaction on another thread, stops that commit between its first phase (the index replay) and its
     * second (the page writes), runs a full rebuild, and lets the commit write its pages once the rebuild has read them and before it
     * publishes.
     */
    private static void rebuildWhileACommitIsBetweenItsPhases(final Database db, final LSMVectorIndex index, final Runnable changes)
        throws InterruptedException {
      final CountDownLatch replayed = new CountDownLatch(1);
      final CountDownLatch pagesRead = new CountDownLatch(1);
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread committer = new Thread(() -> {
        try {
          db.begin();
          changes.run();
          final TransactionContext transaction = ((DatabaseInternal) db).getTransaction();
          // Phase 1 replays the index operations: the new vector has its id and its location, its page is not visible yet
          final TransactionContext.TransactionPhase1 phase1 = transaction.commit1stPhase(true);
          replayed.countDown();
          if (!pagesRead.await(1, TimeUnit.MINUTES))
            throw new IllegalStateException("the rebuild did not read the pages");
          transaction.commit2ndPhase(phase1);
        } catch (final Throwable t) {
          failure.set(t);
          replayed.countDown();
        }
      });
      committer.start();
      assertThat(replayed.await(1, TimeUnit.MINUTES)).isTrue();
      assertThat(failure.get()).isNull();

      // The rebuild has taken its snapshot and read the pages, which lack the commit: let the commit write them now, and publish
      index.graphBuilder().setAfterLiveSetReadForTest(() -> {
        pagesRead.countDown();
        try {
          committer.join(TimeUnit.MINUTES.toMillis(1));
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      try {
        index.buildVectorGraphNow();
      } finally {
        index.graphBuilder().setAfterLiveSetReadForTest(null);
      }
      assertThat(committer.isAlive()).isFalse();
      assertThat(failure.get()).isNull();
    }

    private static void assertNearestIs(final Database db, final LSMVectorIndex index, final float[] query, final RID expected) {
      db.transaction(() -> {
        final List<Pair<RID, Float>> found = index.findNeighborsFromVector(query, 1);
        assertThat(found).hasSize(1);
        assertThat(found.getFirst().getFirst()).as("the record holding the query vector is the nearest").isEqualTo(expected);
      });
    }

    private void withIndex(final IndexTest test) throws Exception {
      try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH)) {
        final Database db = factory.create();
        try {
          db.transaction(() -> {
            db.getSchema().createDocumentType("Doc", 1).createProperty("vector", Type.ARRAY_OF_FLOATS);
            db.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
                + ", \"similarity\": \"EUCLIDEAN\" }");
          });
          db.transaction(() -> {
            for (int i = 0; i < BASE; i++)
              rids.add(db.newDocument("Doc").set("vector", vector()).save().getIdentity());
          });
          final LSMVectorIndex index = (LSMVectorIndex) db.getSchema().getType("Doc").getPolymorphicIndexByProperties("vector")
              .getIndexesOnBuckets()[0];
          index.buildVectorGraphNow();
          test.run(db, index);
        } finally {
          db.drop();
        }
      }
    }

    @FunctionalInterface
    private interface IndexTest {
      void run(Database db, LSMVectorIndex index) throws Exception;
    }

    private float[] vector() {
      final float[] vector = new float[DIMENSIONS];
      for (int i = 0; i < vector.length; i++)
        vector[i] = (float) random.nextGaussian();
      return vector;
    }
  }

  /**
   * A delete, or a SET of the vector property to NULL, committed while a full rebuild of the index runs could leave the removed
   * record's vector live in the index for good: {@code countEntries()} stayed above the number of records that carry a vector, and
   * a search answered a record that is gone (issue #13148).
   * <p>
   * The rebuild reads the pages without the index lock, and when they show fewer vectors than the bucket has records (always the
   * case for a vector property only some records carry) it scans the records for the ones the pages lack. A record found there
   * was handed a second id of the build's own, which no commit could tombstone, because a commit tombstones the ids its location
   * index holds for the RID. The tests here keep the build in the window with the test hooks, so the interleaving is the same on
   * every run, and one test lets a writer and a rebuilder race for a few seconds.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class RebuildRemovedRecord {
    private static final String DB_PATH    = "target/test-databases/Issue13148RebuildRemovedRecordTest";
    private static final int    DIMENSIONS = 8;
    /** Records: the even ones carry a vector, so the pages hold half of the bucket and a rebuild of a freshly armed index scans the records. */
    private static final int    BASE       = 100;

    private final Random    random     = new Random(13148);
    private final List<RID> withVector = new ArrayList<>();

    @BeforeEach
    void setUp() {
      FileUtils.deleteRecursively(new File(DB_PATH));
    }

    @AfterEach
    void tearDown() {
      FileUtils.deleteRecursively(new File(DB_PATH));
    }

    // Regression: #13148
    /**
     * A record committed after the rebuild parsed the pages is in the location index (its commit replayed there) and in the records
     * the scan reads, but not in the pages. It keeps the one id it has: a second id of the build's own was carried over next to
     * the first and counted the record twice.
     */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aRecordCommittedAfterThePagesWereParsedHasOneId() {
      withIndex((db, index) -> {
        final float[] vector = vector();
        final RID[] inserted = new RID[1];
        rebuildWith(index, () -> commitInAnotherThread(db, () -> inserted[0] = insert(db, vector)), null);

        assertThat(index.residentLocationsForTest().getVectorIdsForRid(inserted[0])).as("one live id for the new record").hasSize(1);
        assertThat(index.countEntries()).as("one vector per record that carries one").isEqualTo(recordsWithVector(db));
        assertThat(index.countEntries()).isEqualTo(BASE / 2 + 1);
        assertFound(db, index, vector, inserted[0]);

        // The id is the one its delete tombstones, so the next rebuild does not bring the vector back from the pages
        commitInAnotherThread(db, () -> db.lookupByRID(inserted[0], false).asDocument().delete());
        index.buildVectorGraphNow();
        assertThat(index.countEntries()).isEqualTo(BASE / 2);
        assertThat(index.countEntries()).isEqualTo(recordsWithVector(db));
      });
    }

    // Regression: #13148
    /**
     * The case of the issue: the scan has read the record when it is deleted, before the rebuild publishes. The delete tombstones
     * the id the location index has; an id minted by the scan had nobody to tombstone it and was published live.
     */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aDeleteCommittedAfterTheScanReadTheRecordLeavesNoVector() {
      withIndex((db, index) -> {
        final RID[] inserted = new RID[1];
        rebuildWith(index, () -> commitInAnotherThread(db, () -> inserted[0] = insert(db, vector())),
            () -> commitInAnotherThread(db, () -> db.lookupByRID(inserted[0], false).asDocument().delete()));

        assertThat(index.residentLocationsForTest().getVectorIdsForRid(inserted[0])).as("the deleted record has no live id").isEmpty();
        assertThat(index.countEntries()).as("one vector per record that carries one").isEqualTo(recordsWithVector(db));
        assertThat(index.countEntries()).isEqualTo(BASE / 2);

        index.buildVectorGraphNow();
        assertThat(index.countEntries()).as("a second rebuild agrees").isEqualTo(BASE / 2);
      });
    }

    // Regression: #13148
    /** The same with a SET of the vector to NULL: the record stays, without a vector. */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aNullCommittedAfterTheScanReadTheRecordLeavesNoVector() {
      withIndex((db, index) -> {
        final RID[] inserted = new RID[1];
        rebuildWith(index, () -> commitInAnotherThread(db, () -> inserted[0] = insert(db, vector())), () -> commitInAnotherThread(db, () -> {
          final MutableDocument document = db.lookupByRID(inserted[0], false).asDocument().modify();
          document.set("vector", null);
          document.save();
        }));

        assertThat(index.residentLocationsForTest().getVectorIdsForRid(inserted[0])).as("the record has no live id").isEmpty();
        assertThat(index.countEntries()).as("one vector per record that carries one").isEqualTo(recordsWithVector(db));
        assertThat(index.countEntries()).isEqualTo(BASE / 2);
      });
    }

    // Regression: #13148
    /**
     * A record the pages and the location index both lack (what the scan exists for: pages that lost entries) gets an id of the
     * build's own. A commit that removes the record afterwards has no id to tombstone, so the rebuild has to find out by the record
     * that it was removed, and leave the id out.
     */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aRecordTheIndexLostIsRecoveredAndDroppedWhenItIsDeletedBeforeThePublish() {
      withIndex((db, index) -> {
        final RID lost = forgetInTheIndex(db, index, 4);

        rebuildWith(index, null, () -> commitInAnotherThread(db, () -> db.lookupByRID(lost, false).asDocument().delete()));

        assertThat(index.residentLocationsForTest().getVectorIdsForRid(lost)).as("the deleted record has no live id").isEmpty();
        assertThat(index.countEntries()).as("one vector per record that carries one").isEqualTo(recordsWithVector(db));
        assertThat(index.countEntries()).isEqualTo(BASE / 2 - 1);
      });
    }

    // Regression: #13148
    /** And without a removal, the record is recovered with an id that the next rebuild keeps instead of minting another. */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aRecordTheIndexLostIsRecoveredAndKeepsItsIdAcrossRebuilds() {
      withIndex((db, index) -> {
        final RID lost = forgetInTheIndex(db, index, 4);

        index.buildVectorGraphNow();
        final int[] recovered = index.residentLocationsForTest().getVectorIdsForRid(lost);
        assertThat(recovered).as("the scan recovered the record").hasSize(1);
        assertThat(index.countEntries()).isEqualTo(BASE / 2);

        index.buildVectorGraphNow();
        assertThat(index.residentLocationsForTest().getVectorIdsForRid(lost)).as("the next rebuild keeps the id").containsExactly(recovered);
        assertThat(index.countEntries()).isEqualTo(BASE / 2);

        // Known to the location index, so a delete tombstones it
        commitInAnotherThread(db, () -> db.lookupByRID(lost, false).asDocument().delete());
        assertThat(index.residentLocationsForTest().getVectorIdsForRid(lost)).isEmpty();
        assertThat(index.countEntries()).isEqualTo(BASE / 2 - 1);
      });
    }

    // Regression: #13148
    /**
     * The rebuild remembers the records removed while it runs up to a bound, and drops the ids it minted when it cannot vouch for
     * them any more. The record is recovered by the next rebuild, which is cheaper than keeping an id for a record that may be gone.
     */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aRebuildThatOutlivesTheBoundOfRemovalsDropsTheIdsItMinted() {
      withIndex((db, index) -> {
        final RID lost = forgetInTheIndex(db, index, 4);
        index.setMaxTrackedRemovalsForTest(2);
        try {
          rebuildWith(index, null, () -> commitInAnotherThread(db, () -> {
            for (int i = 1; i <= 3; i++)
              db.lookupByRID(withVector.get(10 + i), false).asDocument().delete();
          }));
        } finally {
          index.setMaxTrackedRemovalsForTest(1 << 20);
        }

        assertThat(index.residentLocationsForTest().getVectorIdsForRid(lost)).as("not vouched for, so not published").isEmpty();
        assertThat(index.countEntries()).isEqualTo(BASE / 2 - 1 - 3);

        index.buildVectorGraphNow();
        assertThat(index.residentLocationsForTest().getVectorIdsForRid(lost)).as("recovered by the next rebuild").hasSize(1);
        assertThat(index.countEntries()).isEqualTo(recordsWithVector(db));
      });
    }

    // Regression: #13148
    /**
     * One writer (tombstone, re-set, delete, insert and update of a vector only some records carry) races a rebuilder, as in the
     * issue. Nothing runs when it stops: the index must hold exactly the records that carry a vector, and a search must not answer a
     * record that does not.
     */
    @Test
    @Tag("slow")
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    void aWriterRacingRebuildsLeavesOneVectorPerRecord() throws Exception {
      withIndex((db, index) -> {
        final AtomicBoolean stop = new AtomicBoolean();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread rebuilder = new Thread(() -> {
          while (!stop.get())
            try {
              index.buildVectorGraphNow();
              Thread.sleep(10);
            } catch (final NeedRetryException ignored) {
              // the index is busy with another rebuild or a compaction: the next round
            } catch (final InterruptedException e) {
              return;
            } catch (final Throwable t) {
              failure.set(t);
              return;
            }
        }, "rebuilder");
        rebuilder.start();

        try {
          write(db, 4_000);
        } finally {
          stop.set(true);
          try {
            rebuilder.join(TimeUnit.MINUTES.toMillis(1));
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
        assertThat(rebuilder.isAlive()).isFalse();
        assertThat(failure.get()).as("the rebuilds succeed").isNull();

        final long expected = recordsWithVector(db);
        assertThat(index.countEntries()).as("one vector per record that carries one").isEqualTo(expected);

        index.buildVectorGraphNow();
        assertThat(index.countEntries()).as("and after a rebuild with nothing running").isEqualTo(expected);

        db.transaction(() -> {
          for (final Pair<RID, Float> hit : index.findNeighborsFromVector(vector(), (int) expected + 100))
            assertThat(db.lookupByRID(hit.getFirst(), false).asDocument().get("vector")).as("%s answered by a search carries a vector", hit.getFirst())
                .isNotNull();
        });
      });
    }

    /** The writer of the issue: tombstone, re-set, delete, insert and update, one commit at a time, for {@code millis}. */
    private void write(final Database db, final long millis) {
      final Random writer = new Random(7);
      final List<RID> tombstoned = new ArrayList<>();
      final List<RID> without = new ArrayList<>();
      final long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
      while (System.nanoTime() < until) {
        final int op = writer.nextInt(100);
        if (op < 30 && withVector.size() > 20) {
          final RID rid = withVector.remove(writer.nextInt(withVector.size()));
          db.transaction(() -> {
            final MutableDocument document = db.lookupByRID(rid, false).asDocument().modify();
            document.set("vector", null);
            document.save();
          });
          tombstoned.add(rid);
        } else if (op < 50 && !tombstoned.isEmpty()) {
          final RID rid = tombstoned.remove(writer.nextInt(tombstoned.size()));
          final float[] vector = vector(writer);
          db.transaction(() -> {
            final MutableDocument document = db.lookupByRID(rid, false).asDocument().modify();
            document.set("vector", vector);
            document.save();
          });
          withVector.add(rid);
        } else if (op < 60 && withVector.size() + without.size() > 60) {
          final boolean fromVectors = writer.nextBoolean() && withVector.size() > 20;
          final RID rid = fromVectors ? withVector.remove(writer.nextInt(withVector.size())) : without.isEmpty() ? withVector.remove(0) :
              without.remove(writer.nextInt(without.size()));
          db.transaction(() -> db.lookupByRID(rid, false).asDocument().delete());
        } else if (op < 75) {
          final boolean has = writer.nextBoolean();
          final float[] vector = vector(writer);
          final RID[] inserted = new RID[1];
          db.transaction(() -> {
            final MutableDocument document = db.newDocument("Doc");
            if (has)
              document.set("vector", vector);
            inserted[0] = document.save().getIdentity();
          });
          (has ? withVector : without).add(inserted[0]);
        } else if (!withVector.isEmpty()) {
          final RID rid = withVector.get(writer.nextInt(withVector.size()));
          final float[] vector = vector(writer);
          db.transaction(() -> {
            final MutableDocument document = db.lookupByRID(rid, false).asDocument().modify();
            document.set("vector", vector);
            document.save();
          });
        }
      }
    }

    /**
     * Makes the index forget the {@code n}-th record that carries a vector: its entry is tombstoned on the pages and in memory, and the
     * record keeps its vector, which is the state the scan of a rebuild exists to repair.
     */
    private RID forgetInTheIndex(final Database db, final LSMVectorIndex index, final int n) {
      final RID lost = withVector.get(n);
      final int id = index.residentLocationsForTest().getVectorIdsForRid(lost)[0];
      db.transaction(() -> index.persistTombstoneForTest(id, lost));
      index.residentLocationsForTest().markDeleted(id);
      assertThat(index.countEntries()).as("precondition: the index lost the record").isEqualTo(BASE / 2 - 1);
      return lost;
    }

    private RID insert(final Database db, final float[] vector) {
      return db.newDocument("Doc").set("vector", vector).save().getIdentity();
    }

    private static long recordsWithVector(final Database db) {
      try (final ResultSet rs = db.query("sql", "SELECT count(@rid) AS c FROM Doc WHERE vector IS NOT NULL")) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    /**
     * A full rebuild that runs {@code afterPagesParsed} once it has parsed the pages, which is before it reads the records, and
     * {@code afterLiveSetRead} once it has read them all, which is before it publishes.
     */
    private static void rebuildWith(final LSMVectorIndex index, final Runnable afterPagesParsed, final Runnable afterLiveSetRead) {
      index.graphBuilder().setAfterPagesParsedForTest(afterPagesParsed);
      index.graphBuilder().setAfterLiveSetReadForTest(afterLiveSetRead);
      try {
        index.buildVectorGraphNow();
      } finally {
        index.graphBuilder().setAfterPagesParsedForTest(null);
        index.graphBuilder().setAfterLiveSetReadForTest(null);
      }
    }

    /** Commits {@code writes} from another thread, as a concurrent client would, and waits for it. */
    private static void commitInAnotherThread(final Database db, final Runnable writes) {
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread writer = new Thread(() -> {
        try {
          db.transaction(writes::run);
        } catch (final Throwable t) {
          failure.set(t);
        }
      });
      writer.start();
      try {
        writer.join();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      assertThat(failure.get()).as("the concurrent commit succeeds").isNull();
    }

    private static void assertFound(final Database db, final LSMVectorIndex index, final float[] query, final RID expected) {
      db.transaction(() -> assertThat(index.findNeighborsFromVector(query, 5).stream().map(Pair::getFirst))
          .as("%s is found by its own vector", expected).contains(expected));
    }

    private interface IndexTest {
      void run(Database db, LSMVectorIndex index);
    }

    private void withIndex(final IndexTest test) {
      try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH)) {
        final Database db = factory.create();
        try {
          db.transaction(() -> {
            db.getSchema().createDocumentType("Doc", 1).createProperty("vector", Type.ARRAY_OF_FLOATS);
            db.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
                + ", \"similarity\": \"EUCLIDEAN\", \"mutationsBeforeRebuild\": 100000000, \"inactivityRebuildTimeoutMs\": 3600000 }");
          });
          db.transaction(() -> {
            for (int i = 0; i < BASE; i++) {
              final MutableDocument document = db.newDocument("Doc");
              if (i % 2 == 0)
                document.set("vector", vector());
              final RID rid = document.save().getIdentity();
              if (i % 2 == 0)
                withVector.add(rid);
            }
          });
          final LSMVectorIndex index = (LSMVectorIndex) db.getSchema().getType("Doc").getPolymorphicIndexByProperties("vector")
              .getIndexesOnBuckets()[0];
          index.buildVectorGraphNow();
          assertThat(index.countEntries()).as("precondition").isEqualTo(BASE / 2);
          // The build above scanned the half-sparse bucket and recovered nothing, which turns the scan off until the index is
          // loaded again (issue #11938). Every test here is about the scan, so it starts as a fresh load does: with it armed
          index.rearmDocumentScanForTest();
          test.run(db, index);
        } finally {
          db.drop();
        }
      }
    }

    private float[] vector() {
      return vector(random);
    }

    private static float[] vector(final Random source) {
      final float[] v = new float[DIMENSIONS];
      for (int d = 0; d < DIMENSIONS; d++)
        v[d] = source.nextFloat();
      return v;
    }
  }

  /**
   * A record whose vector a commit replaces stays in the index before and after the commit, so a search that runs while the commit
   * replays must find it with the old vector or the new one, never with neither (issue #13229).
   * <p>
   * A commit replays the REMOVE of the old vector and the ADD of the new one in two separate sections under the index write lock, and
   * the rows of a search are checked with {@link LSMVectorIndex#hasLiveVector} after the search released its read lock, a read that
   * takes no lock. A search landing between the two sections, or that check landing in the middle of the replay, dropped the record.
   * The test updates one record in a loop on one thread and searches for it on another: by a filter that names only that record
   * (k=1, the answer is one row or the record is missing) and by an exhaustive search.
   */
  @Nested
  class ReplacedVectorStaysVisible {
    private static final String DB_PATH    = "target/test-databases/Issue13229ReplacedVectorStaysVisibleTest";
    private static final int    DIMENSIONS = 16;
    /** Above the 1,000 vectors under which a search rebuilds the graph on its own thread. */
    private static final int    RECORDS    = 1200;
    /** Rounds of the reader: each is a filtered search and an exhaustive one, while the writer commits without pause. */
    private static final int    ROUNDS     = 400;
    /**
     * Commits the writer must have made before the reader stops, whatever the number of rounds: on a loaded host the writer can be
     * scheduled less than the reader, and the rounds have to overlap commits for the test to say anything.
     */
    private static final int    MIN_COMMITS = ROUNDS / 4;

    @BeforeEach
    void setUp() {
      FileUtils.deleteRecursively(new File(DB_PATH));
    }

    @AfterEach
    void tearDown() {
      FileUtils.deleteRecursively(new File(DB_PATH));
    }

    // Regression: #13229
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aRecordWhoseVectorIsReplacedIsNeverMissingFromASearch() throws Exception {
      final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
      try (final Database db = factory.create()) {
        db.transaction(() -> {
          db.getSchema().buildVertexType().withName("Chunk").withTotalBuckets(1).create().createProperty("embedding", Type.ARRAY_OF_FLOATS);
          db.command("sql", "CREATE INDEX ON Chunk (embedding) LSM_VECTOR METADATA {\"dimensions\": " + DIMENSIONS
              + ", \"similarity\": \"COSINE\", \"quantization\": \"INT8\", \"maxConnections\": 16, \"beamWidth\": 80}");
        });
        final RID[] target = new RID[1];
        for (int from = 0; from < RECORDS; from += 400) {
          final int first = from;
          db.transaction(() -> {
            for (int i = first; i < Math.min(RECORDS, first + 400); i++) {
              final RID rid = db.newVertex("Chunk").set("embedding", vector(i)).save().getIdentity();
              if (i == 0)
                target[0] = rid;
            }
          });
        }
        final TypeIndex typeIndex = db.getSchema().getType("Chunk").getPolymorphicIndexByProperties("embedding");
        for (final Index bucketIndex : typeIndex.getIndexesOnBuckets())
          ((LSMVectorIndex) bucketIndex).buildVectorGraphNow();

        final AtomicBoolean done = new AtomicBoolean();
        final AtomicInteger commits = new AtomicInteger();
        final AtomicReference<Throwable> writerFailure = new AtomicReference<>();
        final Thread writer = new Thread(() -> {
          try {
            for (int update = 0; !done.get(); update++) {
              final float[] replacement = vector(1_000_000 + update);
              db.transaction(() -> {
                final MutableDocument document = db.lookupByRID(target[0], true).asDocument().modify();
                document.set("embedding", replacement);
                document.save();
              });
              commits.incrementAndGet();
            }
          } catch (final Throwable t) {
            writerFailure.set(t);
            done.set(true);
          }
        }, "writer");
        writer.start();

        final String rid = target[0].toString();
        final Random random = new Random(13229);
        int filtered = 0, filteredMissing = 0, exhaustive = 0, exhaustiveMissing = 0;
        for (int round = 0; (round < ROUNDS || commits.get() < MIN_COMMITS) && !done.get(); round++) {
          final float[] query = vector(random.nextInt(100_000));
          int rows = 0;
          try (final ResultSet resultSet = db.query("sql", "SELECT @rid AS rid FROM (SELECT expand(vector.neighbors('Chunk[embedding]', :query, 1, {filter: :rids})))",
              Map.of("query", query, "rids", List.of(rid)))) {
            while (resultSet.hasNext()) {
              resultSet.next();
              rows++;
            }
          }
          ++filtered;
          if (rows != 1)
            ++filteredMissing;

          boolean found = false;
          try (final ResultSet resultSet = db.query("sql", "SELECT @rid AS rid FROM (SELECT expand(vector.neighbors('Chunk[embedding]', :query, :k)))",
              Map.of("query", query, "k", RECORDS + 5))) {
            while (resultSet.hasNext())
              if (rid.equals(resultSet.next().getProperty("rid").toString()))
                found = true;
          }
          ++exhaustive;
          if (!found)
            ++exhaustiveMissing;
        }
        done.set(true);
        writer.join();

        assertThat(writerFailure.get()).as("the writer").isNull();
        assertThat(filtered).as("rounds that ran").isGreaterThanOrEqualTo(ROUNDS);
        assertThat(commits.get()).as("commits that replaced the vector while the rounds ran").isGreaterThanOrEqualTo(MIN_COMMITS);
        assertThat(filteredMissing).as("of " + filtered + " searches by a filter naming only the record, the ones that found no row").isZero();
        assertThat(exhaustiveMissing).as("of " + exhaustive + " exhaustive searches, the ones that did not find the record").isZero();
      }
    }

    private static float[] vector(final long seed) {
      final Random random = new Random(seed);
      final float[] vector = new float[DIMENSIONS];
      double norm = 0;
      for (int i = 0; i < DIMENSIONS; i++) {
        vector[i] = (float) random.nextGaussian();
        norm += (double) vector[i] * vector[i];
      }
      for (int i = 0; i < DIMENSIONS; i++)
        vector[i] = (float) (vector[i] / Math.sqrt(norm));
      return vector;
    }
  }

  /**
   * A search of an index without quantization reads the vector of a graph node from its record, and keeps what it read in the
   * index-scoped search cache, keyed by the vector id. Two reads of a record do not see the version that id stands for, and the
   * cache used to keep them anyway, so every later search scored the record by an older vector until the next rebuild cleared the
   * cache: a search made inside a transaction that holds the record's page (it wrote a record of its own on the same page, and the
   * page it holds hides what other transactions commit there afterwards), and a read made while the commit that put the vector
   * has made the id live and not yet published the record (issue #13396).
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class SearchCacheStaleRecordRead {
    private static final String DB_PATH    = "target/test-databases/Issue13396SearchCacheStaleRecordReadTest";
    private static final int    DIMENSIONS = 8;
    private static final int    BASE       = 40;

    private final Random    random = new Random(13396);
    private final List<RID> rids   = new ArrayList<>();

    @BeforeEach
    void setUp() {
      FileUtils.deleteRecursively(new File(DB_PATH));
    }

    @AfterEach
    void tearDown() {
      FileUtils.deleteRecursively(new File(DB_PATH));
    }

    // Regression: #13396
    /**
     * The shape of the issue: two writers whose records share a page. One re-embeds its record and the graph is rebuilt; the other,
     * in a transaction that wrote its own record on that page before the re-embed, searches, and the walk scores the re-embedded
     * record through the page that transaction holds.
     */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aSearchInsideATransactionHoldingTheRecordPageDoesNotCacheTheVersionItHolds() throws Exception {
      withIndex((db, index) -> {
        final RID reEmbedded = rids.get(10);
        final RID neighbour = rids.get(11);
        final LocalBucket bucket = (LocalBucket) db.getSchema().getBucketById(reEmbedded.getBucketId());
        assertThat(reEmbedded.getPosition() / bucket.getMaxRecordsInPage()).as("both records lie on one page")
            .isEqualTo(neighbour.getPosition() / bucket.getMaxRecordsInPage());

        final float[] newVector = vector();
        final CountDownLatch pageHeld = new CountDownLatch(1);
        final CountDownLatch reEmbeddedAndRebuilt = new CountDownLatch(1);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread holder = new Thread(() -> {
          try {
            db.begin();
            try {
              // A write of a record of its own: the transaction holds the page, as it was before the re-embed below
              final MutableDocument document = db.lookupByRID(neighbour, true).asDocument().modify();
              document.set("name", "changed");
              document.save();
              pageHeld.countDown();
              if (!reEmbeddedAndRebuilt.await(1, TimeUnit.MINUTES))
                throw new IllegalStateException("the re-embed did not commit");
              // Scores every node of the graph, the re-embedded record among them, inside the transaction
              assertThat(index.findNeighborsFromVector(vector(), BASE)).hasSize(BASE);
            } finally {
              db.rollback();
            }
          } catch (final Throwable t) {
            failure.set(t);
            pageHeld.countDown();
          }
        });
        holder.start();
        assertThat(pageHeld.await(1, TimeUnit.MINUTES)).isTrue();

        db.transaction(() -> {
          final MutableDocument document = db.lookupByRID(reEmbedded, true).asDocument().modify();
          document.set("vector", newVector);
          document.save();
        });
        // The new vector id becomes a node of the graph, and the publish clears the search cache
        index.buildVectorGraphNow();
        reEmbeddedAndRebuilt.countDown();
        holder.join(TimeUnit.MINUTES.toMillis(1));
        assertThat(holder.isAlive()).isFalse();
        assertThat(failure.get()).isNull();

        // Committed and searched for by its own vector: the record is at distance zero, not at the distance of its old vector
        final List<Pair<RID, Float>> found = index.findNeighborsFromVector(newVector, 1);
        assertThat(found).hasSize(1);
        assertThat(found.getFirst().getFirst()).isEqualTo(reEmbedded);
        assertThat(found.getFirst().getSecond()).as("the distance of the record to its current vector").isCloseTo(0f,
            offset(1e-5f));
      });
    }

    // Regression: #13396
    /**
     * The other read the cache must not keep: the commit of the re-embed has replayed its index operations and not yet published
     * its pages, so the record still reads as the version before. The replay holds the new id back until the commit concludes
     * (issue #11962): no reader can pair it with the version before, and the committed id goes on standing for the record.
     */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aReadWhileTheCommitOfTheVectorIsInFlightIsNotCached() throws Exception {
      withIndex((db, index) -> {
        final RID reEmbedded = rids.get(7);
        final int[] committedIds = index.residentLocationsForTest().getVectorIdsForRid(reEmbedded);
        assertThat(committedIds).hasSize(1);
        final int committedId = committedIds[0];
        final float[] newVector = vector();
        final CountDownLatch replayed = new CountDownLatch(1);
        final CountDownLatch read = new CountDownLatch(1);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread committer = new Thread(() -> {
          try {
            db.begin();
            final MutableDocument document = db.lookupByRID(reEmbedded, true).asDocument().modify();
            document.set("vector", newVector);
            document.save();
            final TransactionContext transaction = ((DatabaseInternal) db).getTransaction();
            final TransactionContext.TransactionPhase1 phase1 = transaction.commit1stPhase(true);
            replayed.countDown();
            if (!read.await(1, TimeUnit.MINUTES))
              throw new IllegalStateException("the vector was not read");
            transaction.commit2ndPhase(phase1);
          } catch (final Throwable t) {
            failure.set(t);
            replayed.countDown();
          }
        });
        committer.start();
        assertThat(replayed.await(1, TimeUnit.MINUTES)).isTrue();
        assertThat(failure.get()).isNull();

        final FlatVectorCache cache = index.searchCaches().getSearchVectorCache();
        assertThat(cache).isNotNull();
        try {
          assertThat(index.residentLocationsForTest().getVectorIdsForRid(reEmbedded)).as("the replay holds the new id back")
              .containsExactly(committedId);
          // A search reader over the id that stands for the record: the version before, which is committed
          assertThat(searchReaderOf(db, index, committedId).getVector(0)).isNotNull();
        } finally {
          read.countDown();
          committer.join(TimeUnit.MINUTES.toMillis(1));
        }
        assertThat(committer.isAlive()).isFalse();
        assertThat(failure.get()).isNull();

        final int[] liveIds = index.residentLocationsForTest().getVectorIdsForRid(reEmbedded);
        assertThat(liveIds).as("the commit published the new id").hasSize(1).doesNotContain(committedId);
        final int newId = liveIds[0];
        assertThat(cache.get(newId)).as("no read made while the commit was in flight is cached for the new id").isNull();

        // Concluded: the read is the version the id stands for, and is cached
        final VectorFloat<?> committed = searchReaderOf(db, index, newId).getVector(0);
        for (int i = 0; i < DIMENSIONS; i++)
          assertThat(committed.get(i)).isEqualTo(newVector[i]);
        final VectorFloat<?> cached = cache.get(newId);
        assertThat(cached).as("a read made once the commit concluded is cached").isNotNull();
        for (int i = 0; i < DIMENSIONS; i++)
          assertThat(cached.get(i)).isEqualTo(newVector[i]);
      });
    }

    private static ArcadePageVectorValues searchReaderOf(final Database db, final LSMVectorIndex index, final int vectorId) {
      return ArcadePageVectorValues.forSearch((DatabaseInternal) db, DIMENSIONS, "vector", index.residentLocationsForTest(),
          new int[] { vectorId }, index, index.searchCaches().getSearchVectorCache());
    }

    private void withIndex(final IndexTest test) throws Exception {
      try (final DatabaseFactory factory = new DatabaseFactory(DB_PATH)) {
        final Database db = factory.create();
        try {
          db.transaction(() -> {
            final var type = db.getSchema().createDocumentType("Doc", 1);
            type.createProperty("name", Type.STRING);
            type.createProperty("vector", Type.ARRAY_OF_FLOATS);
            db.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
                + ", \"similarity\": \"COSINE\" }");
          });
          db.transaction(() -> {
            for (int i = 0; i < BASE; i++)
              rids.add(db.newDocument("Doc").set("name", "doc" + i).set("vector", vector()).save().getIdentity());
          });
          final LSMVectorIndex index = (LSMVectorIndex) db.getSchema().getType("Doc").getPolymorphicIndexByProperties("vector")
              .getIndexesOnBuckets()[0];
          index.buildVectorGraphNow();
          test.run(db, index);
        } finally {
          db.drop();
        }
      }
    }

    @FunctionalInterface
    private interface IndexTest {
      void run(Database db, LSMVectorIndex index) throws Exception;
    }

    private float[] vector() {
      final float[] vector = new float[DIMENSIONS];
      for (int i = 0; i < vector.length; i++)
        vector[i] = (float) random.nextGaussian();
      return vector;
    }
  }
}
