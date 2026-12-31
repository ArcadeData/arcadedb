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
package com.arcadedb.index.sparsevector;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.index.IndexBuildTestHooks;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code REBUILD INDEX} of an {@code LSM_SPARSE_VECTOR} index dropped the index, saved the schema and built a new one, so a process
 * stopped between the drop and the end of the build reopened with no sparse vector index at all (every record still there), and
 * until then {@code vector.sparseNeighbors} answered "No sparse vector index found". The index is rebuilt in place now, as the
 * other kinds are: the postings of the records are written into new segments and swapped in for the previous ones in one step.
 * <p>
 * The pause is the build seam {@link IndexBuildTestHooks}, reached at the same point by both rebuild paths.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SparseVectorInPlaceRebuildTest extends TestHelper {
  private static final String TYPE    = "SparseDoc";
  private static final String INDEX   = TYPE + "[tokens,weights]";
  private static final int    BUCKETS = 2;
  private static final int    DIMS    = 64;
  private static final int    RECORDS = 400;

  private final List<RID> rids = new ArrayList<>();

  @AfterEach
  void clearHook() {
    IndexBuildTestHooks.onRecordIndexed = null;
  }

  @Test
  void theIndexKeepsAnsweringWhileItIsRebuilt() {
    createSchemaAndData();
    final TypeIndex before = (TypeIndex) database.getSchema().getIndexByName(INDEX);
    final IndexInternal[] bucketIndexesBefore = before.getIndexesOnBuckets();
    final long expectedOnDimZero = recordsHoldingEachDim().getOrDefault(0, Map.of()).size();
    assertThat(expectedOnDimZero).isPositive();

    final AtomicInteger seen = new AtomicInteger();
    final AtomicReference<Object> indexSeenMidRebuild = new AtomicReference<>();
    final AtomicReference<Object> answerMidRebuild = new AtomicReference<>();
    IndexBuildTestHooks.onRecordIndexed = (index, rid) -> {
      if (seen.incrementAndGet() == RECORDS / 4) {
        // taken from inside the rebuild, on its own thread: what a reader finds at that moment
        indexSeenMidRebuild.set(database.getSchema().existsIndex(INDEX) ? database.getSchema().getIndexByName(INDEX) : "no index");
        try {
          answerMidRebuild.set(searchDim(0).size());
        } catch (final RuntimeException e) {
          answerMidRebuild.set(e.getClass().getSimpleName() + ": " + e.getMessage());
        }
      }
    };

    database.command("sql", "REBUILD INDEX `" + INDEX + "`").close();
    IndexBuildTestHooks.onRecordIndexed = null;

    assertThat(seen.get()).as("the build seam was reached by the rebuild").isGreaterThanOrEqualTo(RECORDS / 4);
    assertThat(indexSeenMidRebuild.get()).as("the index is still in the schema in the middle of the rebuild").isSameAs(before);
    assertThat(answerMidRebuild.get()).as("and answers from its previous content").isEqualTo((int) expectedOnDimZero);

    final TypeIndex after = (TypeIndex) database.getSchema().getIndexByName(INDEX);
    assertThat(after).isSameAs(before);
    assertThat(after.getIndexesOnBuckets()).containsExactly(bucketIndexesBefore);
    assertThat(after.isValid()).isTrue();
    assertIndexHoldsExactlyWhatTheRecordsHold();
  }

  @Test
  void aRebuildRestoresWhatTheRecordsHoldAndDropsWhatTheyDoNot() {
    createSchemaAndData();
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(INDEX);
    // the index drifts from the records: a record whose posting is gone, and a posting no record holds
    final Map.Entry<RID, Float> victim = recordsHoldingEachDim().get(3).entrySet().iterator().next();
    for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets()) {
      final PaginatedSparseVectorEngine engine = ((LSMSparseVectorIndex) bucketIndex).getEngine();
      if (bucketIndex.getAssociatedBucketId() == victim.getKey().getBucketId()) {
        engine.remove(3, victim.getKey());
        engine.put(40, victim.getKey(), 9f);
      }
      engine.flush();
    }
    assertThat(searchDim(3)).as("the drifted index lost a posting").doesNotContainKey(victim.getKey());
    assertThat(searchDim(40)).as("and holds one no record has").containsKey(victim.getKey());

    database.command("sql", "REBUILD INDEX `" + INDEX + "`").close();

    assertIndexHoldsExactlyWhatTheRecordsHold();
    assertThat(searchDim(40)).doesNotContainKey(victim.getKey());
    assertThat(searchDim(3)).containsKey(victim.getKey());
  }

  @Test
  void aRebuildThatFailsLeavesTheIndexAsItWas() {
    createSchemaAndData();
    // sealed beforehand: the rebuild seals what the memtable holds first, which is no part of what a failure has to leave alone
    flushEveryBucketIndex();
    final TypeIndex before = (TypeIndex) database.getSchema().getIndexByName(INDEX);
    final long[][] segmentsBefore = new long[BUCKETS][];
    final IndexInternal[] bucketIndexes = before.getIndexesOnBuckets();
    for (int i = 0; i < bucketIndexes.length; i++)
      segmentsBefore[i] = ((LSMSparseVectorIndex) bucketIndexes[i]).getEngine().segmentIds();
    assertIndexHoldsExactlyWhatTheRecordsHold();

    final AtomicInteger seen = new AtomicInteger();
    IndexBuildTestHooks.onRecordIndexed = (index, rid) -> {
      // in the first bucket index: the ones rebuilt before a failure hold their new content, the others the previous one
      if (seen.incrementAndGet() == RECORDS / 10)
        throw new IllegalStateException("stopped in the middle of the rebuild");
    };
    assertThatThrownBy(() -> database.command("sql", "REBUILD INDEX `" + INDEX + "`").close()).hasStackTraceContaining(
        "stopped in the middle of the rebuild");
    IndexBuildTestHooks.onRecordIndexed = null;

    assertThat(database.getSchema().getIndexByName(INDEX)).isSameAs(before);
    final IndexInternal[] after = before.getIndexesOnBuckets();
    assertThat(after).containsExactly(bucketIndexes);
    for (int i = 0; i < after.length; i++)
      assertThat(((LSMSparseVectorIndex) after[i]).getEngine().segmentIds()).as("no segment of the failed rebuild is left")
          .isEqualTo(segmentsBefore[i]);
    assertIndexHoldsExactlyWhatTheRecordsHold();
  }

  @Test
  void theEngineWritesTheNewContentInChunksAndRetiresEverythingElse() throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    final String name = "RebuildChunks";
    try (final PaginatedSparseVectorEngine engine = new PaginatedSparseVectorEngine(db, name, SegmentParameters.defaults(),
        /* memtableFlushThreshold */ 40L, /* tierFanout */ 1_000_000, /* tierBasePostings */ 1L)) {
      // previous content: two segments and a memtable, none of it in the new content
      for (int i = 0; i < 30; i++)
        engine.put(0, new RID(1, 500 + i), 1f);
      engine.flush();
      for (int i = 0; i < 30; i++)
        engine.put(1, new RID(1, 600 + i), 1f);
      engine.flush();
      engine.put(2, new RID(1, 700), 1f);
      final long[] previousIds = engine.segmentIds();
      assertThat(previousIds).hasSize(2);

      // a rebuild that stops half way leaves the previous content and no segment of its own
      assertThatThrownBy(() -> engine.rebuildFrom(sink -> {
        for (int i = 0; i < 100; i++)
          sink.put(i % 3, new RID(1, i), 2f);
        throw new IllegalStateException("stopped");
      })).isInstanceOf(IllegalStateException.class);
      assertThat(componentsOf(db, name)).as("the segments written before the stop are dropped").isEqualTo(previousIds.length + 1L);
      assertThat(topKRids(engine, 0)).hasSize(30);

      final long written = engine.rebuildFrom(sink -> {
        for (int i = 0; i < 100; i++)
          sink.put(i % 3, new RID(1, i), 2f);
      });
      assertThat(written).isEqualTo(100L);
      assertThat(engine.segmentCount()).as("100 postings in chunks of 40").isEqualTo(3);
      assertThat(engine.memtablePostings()).isZero();
      assertThat(componentsOf(db, name)).isEqualTo(3L);
      for (final long previous : previousIds)
        assertThat(engine.segmentIds()).doesNotContain(previous);
      assertContentOfRebuild(engine);
    }

    // reopened: the segments of the rebuild are what the engine finds
    try (final PaginatedSparseVectorEngine reopened = new PaginatedSparseVectorEngine(db, name, SegmentParameters.defaults(),
        40L, 1_000_000, 1L)) {
      assertContentOfRebuild(reopened);
    }
  }

  /**
   * A record that holds a dimension twice is indexed at the last weight. A chunk sealed between the two postings would hold the
   * first: a process stopped before the swap reopens on the sealed chunks, which is what a second engine over the same files
   * reads. The chunk is sealed when the second record starts, and holds the whole first record.
   */
  @Test
  void aChunkSealedInTheMiddleOfARebuildNeverHoldsAnEarlierWeightOfARepeatedDimension() throws Exception {
    final LSMSparseVectorIndex bucketIndex = indexWithRecords(1, "FP32", new int[] { 0, 7, 0 }, new float[] { 1f, 3f, 2f },
        new int[] { 5 }, new float[] { 1f });
    final RID rid = onlyRecord();
    final DatabaseInternal db = (DatabaseInternal) database;
    final List<Float> weightsReopenedMidRebuild = new ArrayList<>();
    final long[] segmentsMidRebuild = { -1L };
    final long segmentsBefore = bucketIndex.getEngine().segmentCount();

    // chunks of 2 postings: the first record fills one before its last posting
    bucketIndex.rebuildInPlace(database.getSchema().getBucketById(rid.getBucketId()), (document, total) -> {
      if (total != 2L)
        return;
      // the second record is in the chunk being filled, the first in a chunk that is sealed and not published yet
      try (final PaginatedSparseVectorEngine reopened = new PaginatedSparseVectorEngine(db, bucketIndex.getName(),
          bucketIndex.getEngine().parameters())) {
        segmentsMidRebuild[0] = reopened.segmentCount();
        for (final RidScore hit : reopened.topK(new int[] { 0 }, new float[] { 1f }, 10))
          weightsReopenedMidRebuild.add(hit.score());
      } catch (final Exception e) {
        throw new IllegalStateException(e);
      }
    }, 2L);

    assertThat(segmentsMidRebuild[0]).as("a reopen before the swap finds a sealed chunk beside the previous segments")
        .isGreaterThan(segmentsBefore);
    assertThat(weightsReopenedMidRebuild).as("what a reopen finds before the swap").containsExactly(2f);
    assertThat(bucketIndex.getEngine().topK(new int[] { 0 }, new float[] { 1f }, 10)).extracting(RidScore::score).containsExactly(2f);
  }

  /** A same-thread query from a callback of the rebuild answers from the previous content, and does not adopt the chunks written. */
  @Test
  void aQueryFromTheRebuildItselfDoesNotAdoptTheChunksNotPublishedYet() throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    final String name = "RebuildReentrant";
    try (final PaginatedSparseVectorEngine engine = new PaginatedSparseVectorEngine(db, name, SegmentParameters.defaults(), 40L,
        1_000_000, 1L)) {
      for (int i = 0; i < 30; i++)
        engine.put(0, new RID(1, 500 + i), 1f);
      engine.flush();
      final long[] previousIds = engine.segmentIds();

      final List<Long> positionsMidRebuild = new ArrayList<>();
      engine.rebuildFrom(sink -> {
        for (int i = 0; i < 100; i++) {
          sink.put(i % 3, new RID(1, i), 2f);
          if (i == 90)
            // two chunks are sealed by now (a full chunk is sealed when the next record starts: at 40 and at 80)
            try {
              for (final RidScore hit : engine.topK(new int[] { 0 }, new float[] { 1f }, 1000))
                positionsMidRebuild.add(hit.rid().getPosition());
            } catch (final Exception e) {
              throw new IllegalStateException(e);
            }
        }
      }, 40L);

      assertThat(positionsMidRebuild).as("the previous content, before the swap").hasSize(30).allMatch(position -> position >= 500L);
      assertThat(engine.segmentIds()).doesNotContain(previousIds);
      assertThat(engine.segmentCount()).isEqualTo(3);
      assertContentOfRebuild(engine);
      assertThat(componentsOf(db, name)).isEqualTo(3L);
    }
  }

  /**
   * The issue's scenario: a process killed in the middle of {@code REBUILD INDEX}. The files of the database are copied as they
   * are on disk at that moment (WAL and lock file included, so the copy opens as after a crash) and the copy is opened: the
   * index is in its schema and answers exactly what the records hold. The drop-and-create rebuild left it without the index.
   */
  @Test
  void aProcessKilledInTheMiddleOfTheRebuildReopensWithTheIndex() throws Exception {
    createSchemaAndData();
    final File crashCopy = new File(database.getDatabasePath() + "-crash");
    FileUtils.deleteRecursively(crashCopy);

    final AtomicInteger seen = new AtomicInteger();
    IndexBuildTestHooks.onRecordIndexed = (index, rid) -> {
      if (seen.incrementAndGet() == RECORDS / 4)
        copyAsOnDisk(crashCopy);
    };
    database.command("sql", "REBUILD INDEX `" + INDEX + "`").close();
    IndexBuildTestHooks.onRecordIndexed = null;
    assertThat(crashCopy).as("the copy was taken in the middle of the rebuild").isDirectory();

    assertCrashCopyHoldsTheIndex(crashCopy, copy -> {
    });
  }

  /**
   * As {@link #aProcessKilledInTheMiddleOfTheRebuildReopensWithTheIndex}, with chunks small enough that the copy holds new segments
   * the swap has not published yet beside the previous ones: the copy answers what the records hold all the same.
   */
  @Test
  void aProcessKilledAfterSomeChunksAreSealedReopensWithTheIndex() throws Exception {
    createSchemaAndData();
    final File crashCopy = new File(database.getDatabasePath() + "-crash");
    FileUtils.deleteRecursively(crashCopy);
    final IndexInternal bucketIndex = ((TypeIndex) database.getSchema().getIndexByName(INDEX)).getIndexesOnBuckets()[0];
    final long segmentsBefore = ((LSMSparseVectorIndex) bucketIndex).getEngine().segmentCount();

    // chunks of 30 postings, 3 per record: the copy taken at the 50th record of the bucket holds 4 sealed chunks
    ((LSMSparseVectorIndex) bucketIndex).rebuildInPlace(database.getSchema().getBucketById(bucketIndex.getAssociatedBucketId()),
        (document, total) -> {
          if (total == 50L)
            copyAsOnDisk(crashCopy);
        }, 30L);
    assertThat(crashCopy).as("the copy was taken in the middle of the rebuild").isDirectory();

    assertCrashCopyHoldsTheIndex(crashCopy, copy -> assertThat(componentsOf(copy, bucketIndex.getName()))
        .as("the copy holds sealed chunks of the rebuild beside the previous segments").isGreaterThan(segmentsBefore));
  }

  /** Copies the files of the database as they are on disk now, as a process killed now would leave them. */
  private void copyAsOnDisk(final File destination) {
    final DatabaseInternal db = (DatabaseInternal) database;
    assertThat(db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db)).isTrue();
    try {
      FileUtils.copyDirectory(new File(database.getDatabasePath()), destination);
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /** Opens the crash copy (a recovery), runs {@code check} on it, checks its index against its records, and drops it. */
  private static void assertCrashCopyHoldsTheIndex(final File crashCopy, final Consumer<DatabaseInternal> check) {
    try (final DatabaseFactory copyFactory = new DatabaseFactory(crashCopy.getPath())) {
      final DatabaseInternal copy = (DatabaseInternal) copyFactory.open();
      try {
        check.accept(copy);
        assertThat(copy.getSchema().existsIndex(INDEX)).as("the index is in the schema after the crash").isTrue();
        assertIndexHoldsExactlyWhatTheRecordsHold(copy);
      } finally {
        copy.drop();
      }
    }
  }

  /**
   * The index of the bucket of the first record of a type of {@code buckets} buckets, with its postings sealed. The records given
   * are {@code tokens, weights} pairs; their rids are left in {@link #rids}.
   */
  private LSMSparseVectorIndex indexWithRecords(final int buckets, final String quantization, final Object... tokensAndWeights) {
    database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(buckets).create();
    database.command("sql", "CREATE PROPERTY " + TYPE + ".tokens ARRAY_OF_INTEGERS").close();
    database.command("sql", "CREATE PROPERTY " + TYPE + ".weights ARRAY_OF_FLOATS").close();
    database.command("sql", "CREATE INDEX ON " + TYPE + " (tokens, weights) LSM_SPARSE_VECTOR METADATA {dimensions: " + DIMS
        + ", weightQuantization: '" + quantization + "'}").close();
    database.transaction(() -> {
      for (int i = 0; i < tokensAndWeights.length; i += 2)
        rids.add(database.newDocument(TYPE).set("tokens", tokensAndWeights[i]).set("weights", tokensAndWeights[i + 1]).save()
            .getIdentity());
    });
    flushEveryBucketIndex();
    final int bucketId = rids.getFirst().getBucketId();
    for (final IndexInternal bucketIndex : ((TypeIndex) database.getSchema().getIndexByName(INDEX)).getIndexesOnBuckets())
      if (bucketIndex.getAssociatedBucketId() == bucketId)
        return (LSMSparseVectorIndex) bucketIndex;
    throw new IllegalStateException("no index on the bucket of the record");
  }

  private RID onlyRecord() {
    return rids.getFirst();
  }

  private static void assertContentOfRebuild(final PaginatedSparseVectorEngine engine) throws Exception {
    // dim d holds the records i of the rebuild with i % 3 == d, at weight 2; nothing of the previous content
    for (int dim = 0; dim < 3; dim++) {
      final List<RidScore> hits = engine.topK(new int[] { dim }, new float[] { 1f }, 1000);
      int expected = 0;
      for (int i = 0; i < 100; i++)
        if (i % 3 == dim)
          ++expected;
      assertThat(hits).as("dim %d", dim).hasSize(expected);
      for (final RidScore hit : hits) {
        assertThat(hit.score()).isEqualTo(2f);
        assertThat(hit.rid().getPosition() % 3).isEqualTo(dim);
        assertThat(hit.rid().getPosition()).isLessThan(100L);
      }
    }
  }

  private static List<RID> topKRids(final PaginatedSparseVectorEngine engine, final int dim) throws Exception {
    final List<RID> out = new ArrayList<>();
    for (final RidScore hit : engine.topK(new int[] { dim }, new float[] { 1f }, 1000))
      out.add(hit.rid());
    return out;
  }

  /** The segment files of the engine named {@code name} the file manager holds. */
  private static long componentsOf(final DatabaseInternal db, final String name) {
    return db.getFileManager().getFiles().stream().filter(f -> f != null && f.getComponentName().startsWith(name + "_seg")).count();
  }

  // ---------------------------------------------------------------------------------------------------------------------------------

  private void createSchemaAndData() {
    database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(BUCKETS).create();
    database.command("sql", "CREATE PROPERTY " + TYPE + ".tokens ARRAY_OF_INTEGERS").close();
    database.command("sql", "CREATE PROPERTY " + TYPE + ".weights ARRAY_OF_FLOATS").close();
    database.command("sql",
        "CREATE INDEX ON " + TYPE + " (tokens, weights) LSM_SPARSE_VECTOR METADATA {dimensions: " + DIMS + ", weightQuantization: 'FP32'}")
        .close();

    final RID[] rids = new RID[RECORDS];
    for (int batch = 0; batch < 4; batch++) {
      final int from = batch * RECORDS / 4;
      database.transaction(() -> {
        for (int i = from; i < from + RECORDS / 4; i++)
          rids[i] = database.newDocument(TYPE).set("tokens", tokensOf(i)).set("weights", weightsOf(i)).save().getIdentity();
      });
      // segments of their own: some of the postings are in a segment, the others in the memtable
      if (batch < 3)
        flushEveryBucketIndex();
    }
    // deleted, rewritten and emptied records, whose old postings are masked by tombstones in newer segments
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++) {
        if (i % 13 == 0)
          database.lookupByRID(rids[i], true).asDocument().delete();
        else if (i % 17 == 0)
          database.lookupByRID(rids[i], true).asDocument().modify().set("tokens", new int[] { 33, 34 })
              .set("weights", new float[] { 3f, 0.25f }).save();
        else if (i % 19 == 0)
          database.lookupByRID(rids[i], true).asDocument().modify().set("tokens", new int[0]).set("weights", new float[0]).save();
      }
    });
    flushEveryBucketIndex();
    database.transaction(() -> database.newDocument(TYPE).set("tokens", new int[] { 0, 5 }).set("weights", new float[] { 1f, 1f }).save());
  }

  private void flushEveryBucketIndex() {
    final TypeIndex typeIndex = (TypeIndex) database.getSchema().getIndexByName(INDEX);
    for (final IndexInternal bucketIndex : typeIndex.getIndexesOnBuckets())
      ((LSMSparseVectorIndex) bucketIndex).getEngine().flush();
  }

  private static int[] tokensOf(final int i) {
    return new int[] { i % 8, 8 + i % 5, 20 + i % 11 };
  }

  private static float[] weightsOf(final int i) {
    return new float[] { 1f + (i % 7) / 4f, 0.5f + (i % 3) / 2f, 2f };
  }

  private Map<Integer, Map<RID, Float>> recordsHoldingEachDim() {
    return recordsHoldingEachDim(database);
  }

  /** For each dimension, the weight each record holds under it. */
  private static Map<Integer, Map<RID, Float>> recordsHoldingEachDim(final Database db) {
    final Map<Integer, Map<RID, Float>> held = new HashMap<>();
    final Iterator<Record> it = db.iterateType(TYPE, false);
    while (it.hasNext()) {
      final Document record = (Document) it.next();
      final int[] tokens = (int[]) record.get("tokens");
      final float[] weights = (float[]) record.get("weights");
      if (tokens == null)
        continue;
      for (int i = 0; i < tokens.length; i++)
        held.computeIfAbsent(tokens[i], d -> new HashMap<>()).put(record.getIdentity(), weights[i]);
    }
    return held;
  }

  private Map<RID, Float> searchDim(final int dim) {
    return searchDim(database, dim);
  }

  /** The score of every record the index answers for the dimension, at query weight 1: the weight it holds under it. */
  private static Map<RID, Float> searchDim(final Database db, final int dim) {
    final Map<RID, Float> answer = new HashMap<>();
    try (final ResultSet rs = db.query("sql",
        "SELECT expand(`vector.sparseNeighbors`('" + INDEX + "', [" + dim + "], [1.0], 100000))")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        answer.put(row.getIdentity().get(), row.<Number>getProperty("score").floatValue());
      }
    }
    return answer;
  }

  private void assertIndexHoldsExactlyWhatTheRecordsHold() {
    assertIndexHoldsExactlyWhatTheRecordsHold(database);
  }

  private static void assertIndexHoldsExactlyWhatTheRecordsHold(final Database db) {
    final Map<Integer, Map<RID, Float>> held = recordsHoldingEachDim(db);
    for (int dim = 0; dim < DIMS; dim++)
      assertThat(searchDim(db, dim)).as("dimension %d", dim).isEqualTo(held.getOrDefault(dim, Map.of()));
  }
}
