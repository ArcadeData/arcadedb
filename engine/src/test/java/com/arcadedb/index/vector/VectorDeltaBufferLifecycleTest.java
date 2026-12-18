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
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.Pair;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins what the delta buffer of a vector index is: one list changed in place by writes and replaced, not cleared, by a build
 * and by the renumbering of a compaction, with the payloads of the waiting vectors kept across the renumbering, and changed
 * only under the index write lock. Moving the buffer out of {@link LSMVectorIndex} (#15592, step 3) must not change any of it.
 */
class VectorDeltaBufferLifecycleTest extends TestHelper {
  private static final int DIMENSIONS = 16;

  private final Random        random  = new Random(15592);
  private final List<RID>     rids    = new ArrayList<>();
  private final List<float[]> vectors = new ArrayList<>();

  @BeforeEach
  void noBackgroundBuild() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS, 0);
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO, 0f);
  }

  @Test
  void aWriteChangesTheBufferInPlace() throws Exception {
    final LSMVectorIndex index = bufferedIndex(20);
    final List<?> before = deltaList(index);
    assertThat(before).hasSize(20);

    insert(1);

    assertThat(deltaList(index)).as("a write appends to the same list").isSameAs(before).hasSize(21);
  }

  @Test
  void aBuildReplacesTheBufferAndLeavesTheOldOneAlone() throws Exception {
    final LSMVectorIndex index = bufferedIndex(300);
    final List<?> before = deltaList(index);
    assertThat(before).hasSize(300);

    index.buildVectorGraphNow();

    assertThat(deltaList(index)).as("the build publishes a new list").isNotSameAs(before);
    assertThat(before).as("a search still holding the old list sees it unchanged").hasSize(300);
  }

  @Test
  void aRenumberingCompactionKeepsTheBufferedPayloads() {
    final int base = 2_000;
    final int deletes = 200;
    final int recent = 50;
    final LSMVectorIndex index = bufferedIndex(0);
    database.transaction(() -> {
      for (int i = 0; i < base; i++)
        add();
    });
    compact();
    database.transaction(() -> {
      for (int i = 0; i < deletes; i++)
        database.lookupByRID(rids.get(i), true).delete();
    });
    insert(recent);

    final AtomicLong nextIdInHook = new AtomicLong(-1);
    final AtomicLong countInHook = new AtomicLong(-1);
    final AtomicLong residentInHook = new AtomicLong(-1);
    final AtomicLong ledgerInHook = new AtomicLong(-1);
    index.setAfterBuildPoolTakenForTest(() -> {
      if (nextIdInHook.get() >= 0)
        return;
      final Map<String, Long> stats = index.getStats();
      countInHook.set(stats.get("deltaVectorsCount"));
      residentInHook.set(stats.get("deltaResidentVectors"));
      ledgerInHook.set(ledgerBytes());
      nextIdInHook.set(index.residentLocationsForTest().getNextId());
    });
    compact();
    index.setAfterBuildPoolTakenForTest(null);

    final long bytesPerVector = VectorHeapBudget.bytesPerCachedVector(DIMENSIONS);
    assertThat(nextIdInHook.get()).as("precondition: the compaction renumbered the ids").isEqualTo(base - deletes + recent);
    assertThat(countInHook.get()).isEqualTo(recent);
    assertThat(residentInHook.get()).as("the renumbered entries keep their payloads").isEqualTo(recent);
    assertThat(ledgerInHook.get()).isEqualTo(recent * bytesPerVector);
    for (int i = base; i < base + recent; i++) {
      final List<Pair<RID, Float>> hits = index.findNeighborsFromVector(vectors.get(i), 1);
      assertThat(hits).as("record %d is still found", i).isNotEmpty();
      assertThat(hits.get(0).getFirst()).isEqualTo(rids.get(i));
    }
  }

  @Test
  void queuingWithoutTheWriteLockTripsTheAssertion() throws Exception {
    final LSMVectorIndex index = bufferedIndex(1);
    final Method queue = LSMVectorIndex.class.getDeclaredMethod("queueDeltaEntry", LSMVectorIndex.DeltaVectorEntry.class);
    queue.setAccessible(true);

    final Throwable thrown = invokeAndCatch(queue, index, new LSMVectorIndex.DeltaVectorEntry(0, rids.get(0), null));

    assertThat(thrown).isInstanceOf(AssertionError.class).hasMessage("queueDeltaEntry() without the write lock");
  }

  @Test
  void recountingWithoutTheWriteLockTripsTheAssertion() throws Exception {
    final LSMVectorIndex index = bufferedIndex(1);
    final Method recount = LSMVectorIndex.class.getDeclaredMethod("recountDeltaResidentPayloads");
    recount.setAccessible(true);

    final Throwable thrown = invokeAndCatch(recount, index);

    assertThat(thrown).isInstanceOf(AssertionError.class).hasMessage("recountDeltaResidentPayloads() without the write lock");
  }

  private LSMVectorIndex bufferedIndex(final int records) {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE V BUCKETS 1").close();
      database.command("sql", "CREATE PROPERTY V.id LONG").close();
      database.command("sql", "CREATE PROPERTY V.emb ARRAY_OF_FLOATS").close();
      database.command("sql", "CREATE INDEX ON V (emb) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
          + ", \"similarity\": \"COSINE\", \"mutationsBeforeRebuild\": 1000000 }").close();
    });
    insert(records);
    return (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName("V[emb]")).getIndexesOnBuckets()[0];
  }

  private void insert(final int count) {
    for (int i = 0; i < count; i++)
      database.transaction(this::add);
  }

  private void add() {
    final float[] v = new float[DIMENSIONS];
    for (int d = 0; d < DIMENSIONS; d++)
      v[d] = random.nextFloat() * 2 - 1;
    vectors.add(v);
    rids.add(database.newVertex("V").set("id", (long) rids.size()).set("emb", v).save().getIdentity());
  }

  private void compact() {
    try (final ResultSet rs = database.command("sql", "COMPACT INDEX `V[emb]`")) {
      while (rs.hasNext())
        rs.next();
    }
  }

  private long ledgerBytes() {
    return ((LocalDatabase) ((DatabaseInternal) database).getEmbedded()).getVectorDeltaPayloadLedger().bytes();
  }

  private static List<?> deltaList(final LSMVectorIndex index) throws Exception {
    final Field field = LSMVectorIndex.class.getDeclaredField("deltaVectors");
    field.setAccessible(true);
    return (List<?>) field.get(index);
  }

  private static Throwable invokeAndCatch(final Method method, final Object target, final Object... args) throws Exception {
    try {
      method.invoke(target, args);
      return null;
    } catch (final InvocationTargetException e) {
      return e.getCause();
    }
  }
}
