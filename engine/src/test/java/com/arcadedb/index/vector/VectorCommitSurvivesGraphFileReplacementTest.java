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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.TypeLSMVectorIndexBuilder;
import com.arcadedb.utility.LockManager;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A commit on a type with an LSM_VECTOR index locks every file of the index, the companion graph file included
 * ({@code LSMVectorIndex.getFileIds()}). A compaction replaces both the data file and the graph file, and a commit that
 * resolved the old ids before the swap and took its locks after it has to find the new ones
 * ({@code TransactionContext.lockFilesInOrder}). The data file always had its swap registered for that; the graph file was
 * dropped with nothing saying what replaced it, so the commit of a single writer failed with
 * {@code ConcurrentModificationException: File with id 'N' has been removed} (issue #14474).
 * <p>
 * The race is made certain instead of probabilistic: the data file's lock is held by the test, so the commit parks on it
 * after it resolved its files, and the compaction (which the test runs on the thread holding that lock, the way a caller
 * that holds it for the whole build does) swaps both files while the commit waits.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
@Tag("vector")
class VectorCommitSurvivesGraphFileReplacementTest extends TestHelper {

  private static final int DIMENSIONS = 32;
  private static final int VERTICES   = 300;

  @Test
  void aCommitThatResolvedTheGraphFileBeforeACompactionReplacedItIsRetriedOnTheNewOne() throws Exception {
    final LSMVectorIndex index = createIndexWithPersistedGraph();

    final List<Integer> filesBefore = index.getFileIds();
    assertThat(filesBefore).as("the index must have a companion graph file, or this test proves nothing").hasSize(2);
    final int dataFileBefore = filesBefore.get(0);
    final int graphFileBefore = filesBefore.get(1);

    // The test waits for the compaction on purpose, and the commit waits for the data file the whole time: the default 5 s
    // budget would turn a slow machine into a lock timeout instead of the outcome under test
    database.getConfiguration().setValue(GlobalConfiguration.COMMIT_LOCK_TIMEOUT, 120_000L);

    final DatabaseInternal db = (DatabaseInternal) database;
    // The data file is the lowest id of the commit's lock set: the commit resolves [data, graph], takes nothing, and parks
    assertThat(db.getTransactionManager().tryLockFile(dataFileBefore, 0, Thread.currentThread()))
        .isEqualTo(LockManager.LOCK_STATUS.YES);

    final AtomicReference<Throwable> commitFailure = new AtomicReference<>();
    final Thread writer = new Thread(() -> {
      try {
        // One attempt, no retry: a refused commit is what is being looked for
        database.begin();
        database.newVertex("Doc").set("id", "late").set("embedding", vector(new Random(7))).save();
        database.commit();
      } catch (final Throwable e) {
        commitFailure.set(e);
      }
    }, "vector-commit-writer");
    writer.start();
    try {
      awaitQueuedOn(db, writer, dataFileBefore);

      // The compaction swaps the data file and the graph file while the commit waits for the first of them
      assertThat(index.scheduleCompaction()).isTrue();
      assertThat(index.compact()).as("the compaction must have swapped the data file").isTrue();
      assertThat(index.getFileId()).isNotEqualTo(dataFileBefore);
      assertThat(index.getFileIds().get(1)).as("and replaced the graph file").isNotEqualTo(graphFileBefore);
      assertThat(db.getFileManager().existsFile(graphFileBefore)).as("the old graph file is gone").isFalse();
    } finally {
      db.getTransactionManager().unlockFile(dataFileBefore, Thread.currentThread());
    }

    writer.join(TimeUnit.SECONDS.toMillis(60));
    assertThat(writer.isAlive()).as("the commit must finish once the data file is free").isFalse();
    assertThat(commitFailure.get())
        .as("the commit of a single writer must converge on the files the compaction left, not fail")
        .isNull();

    assertThat(database.countType("Doc", true)).isEqualTo(VERTICES + 1);
    assertThat(index.countEntries()).as("the vector of the commit that raced the compaction is indexed").isEqualTo(VERTICES + 1);
  }

  /**
   * The same race the other way round: the replacement graph file is registered while it is persisted, so a commit that resolves
   * the index then names it, and a persist that fails drops it and goes back to the file it was to replace. That commit finds the
   * file it resolved gone, and has to be sent to the one the index went back to.
   */
  @Test
  void aCommitThatResolvedTheReplacementGraphFileOfAFailedPersistIsRetriedOnTheRestoredOne() throws Exception {
    final LSMVectorIndex index = createIndexWithPersistedGraph();

    final int graphFileBefore = index.getFileIds().get(1);
    database.getConfiguration().setValue(GlobalConfiguration.COMMIT_LOCK_TIMEOUT, 120_000L);

    final DatabaseInternal db = (DatabaseInternal) database;
    final AtomicReference<Throwable> commitFailure = new AtomicReference<>();
    final AtomicReference<Thread> writerRef = new AtomicReference<>();
    final AtomicBoolean writerStarted = new AtomicBoolean();
    final AtomicReference<Integer> heldFile = new AtomicReference<>();
    // The build's persist catches every Throwable of the callback (that is how it takes the simulated failure), so an assertion
    // failing in here would be taken for the failure it throws: it is kept and asserted after the build
    final AtomicReference<Throwable> callbackFailure = new AtomicReference<>();

    // The graph pages are written, the data file is already the compacted one and the replacement graph file is the one the index
    // names: a commit resolving the index now takes [compacted data file, replacement graph file], and parks on the first, which
    // the test holds until the persist has failed and dropped the replacement
    final LSMVectorIndex.GraphBuildCallback failAfterTheGraphIsWritten = (phase, processedNodes, totalNodes, vectorAccesses) -> {
      if (!"persisting".equals(phase) || processedNodes <= 0 || processedNodes != totalNodes || !writerStarted.compareAndSet(false, true))
        return;
      try {
        final int compactedDataFile = index.getFileId();
        assertThat(db.getTransactionManager().tryLockFile(compactedDataFile, 0, Thread.currentThread()))
            .isEqualTo(LockManager.LOCK_STATUS.YES);
        heldFile.set(compactedDataFile);
        assertThat(index.getFileIds().get(1)).as("the commit resolves the replacement graph file").isNotEqualTo(graphFileBefore);

        final Thread writer = new Thread(() -> {
          try {
            database.begin();
            database.newVertex("Doc").set("id", "late").set("embedding", vector(new Random(7))).save();
            database.commit();
          } catch (final Throwable e) {
            commitFailure.set(e);
          }
        }, "vector-commit-writer");
        writerRef.set(writer);
        writer.start();
        awaitQueuedOn(db, writer, compactedDataFile);
      } catch (final Throwable e) {
        callbackFailure.set(e);
      }
      throw new RuntimeException("simulated graph persist failure after the graph was written");
    };

    try {
      buildGraphFromScratchWithRetry(index, failAfterTheGraphIsWritten, true);
    } finally {
      final Integer held = heldFile.get();
      if (held != null)
        db.getTransactionManager().unlockFile(held, Thread.currentThread());
    }

    assertThat(callbackFailure.get()).as("the race must have been set up, or this test proves nothing").isNull();
    final Thread writer = writerRef.get();
    assertThat(writer).as("the persist must have been reached, or this test proves nothing").isNotNull();
    assertThat(index.getFileIds().get(1)).as("the persist failed, so the index went back to its graph file").isEqualTo(graphFileBefore);

    writer.join(TimeUnit.SECONDS.toMillis(60));
    assertThat(writer.isAlive()).as("the commit must finish once the data file is free").isFalse();
    assertThat(commitFailure.get())
        .as("the commit of a single writer must converge on the graph file the index went back to, not fail")
        .isNull();

    assertThat(database.countType("Doc", true)).isEqualTo(VERTICES + 1);
    assertThat(index.countEntries()).as("the vector of the commit that raced the failed persist is indexed").isEqualTo(VERTICES + 1);
  }

  // ------------------------------------------------------------------------------------------------- helpers

  private LSMVectorIndex createIndexWithPersistedGraph() {
    final Random random = new Random(11);
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE Doc");
      database.command("sql", "CREATE PROPERTY Doc.id STRING");
      database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
      for (int i = 0; i < VERTICES; i++)
        database.newVertex("Doc").set("id", "doc" + i).set("embedding", vector(random)).save();
    });
    database.transaction(() -> {
      final TypeLSMVectorIndexBuilder builder = (TypeLSMVectorIndexBuilder) database.getSchema()
          .buildTypeIndex("Doc", new String[] { "embedding" }).withLSMVectorType();
      builder.withDimensions(DIMENSIONS).create();
    });

    final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("Doc[embedding]"))
        .getIndexesOnBuckets()[0];
    // A search is what makes the index build and persist its graph
    assertThat(index.findNeighborsFromVector(vector(new Random(3)), 5)).hasSize(5);
    for (int i = 0; i < 600 && (index.getFileIds().size() < 2 || index.getStats().get("graphNodeCount") == 0L); i++)
      sleep(50);
    return index;
  }

  /**
   * Waits until the lock manager lists a requester queued behind the lock of {@code fileId}, which the test holds: the commit has
   * then resolved its files and cannot make progress. A thread state is not evidence of it (the writer could wait on anything
   * else first, and the compaction would then run before it resolved the files, passing without proving a thing).
   */
  private static void awaitQueuedOn(final DatabaseInternal db, final Thread writer, final int fileId) {
    final String resource = String.valueOf(fileId);
    // Bounded, so that a commit that never reaches the lock fails the test instead of hanging it
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (writer.isAlive() && System.nanoTime() < deadline) {
      for (final LockManager.LockStats stats : db.getTransactionManager().getLockStats())
        if (resource.equals(stats.resource()) && stats.waiters() > 0)
          return;
      sleep(10);
    }
    throw new AssertionError(
        (writer.isAlive() ? "no requester queued behind the lock of file " : "the commit ended without queueing behind the lock of file ")
            + fileId + " the test holds");
  }

  /** Invokes the private {@code buildGraphFromScratchWithRetry(GraphBuildCallback, boolean, boolean)}. */
  private static void buildGraphFromScratchWithRetry(final LSMVectorIndex index, final LSMVectorIndex.GraphBuildCallback callback,
      final boolean compactDataFile) throws Exception {
    final Method method = LSMVectorIndex.class.getDeclaredMethod("buildGraphFromScratchWithRetry",
        LSMVectorIndex.GraphBuildCallback.class, boolean.class, boolean.class);
    method.setAccessible(true);
    try {
      method.invoke(index, callback, compactDataFile, false);
    } catch (final InvocationTargetException e) {
      if (e.getCause() instanceof RuntimeException re)
        throw re;
      if (e.getCause() instanceof Error err)
        throw err;
      throw e;
    }
  }

  private static void sleep(final long millis) {
    try {
      Thread.sleep(millis);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static float[] vector(final Random random) {
    final float[] v = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      v[i] = (float) random.nextGaussian();
    return v;
  }
}
