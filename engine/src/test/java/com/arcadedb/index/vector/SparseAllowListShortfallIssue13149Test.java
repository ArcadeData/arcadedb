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
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13149: a RID allow-list over a SPARSE vector property (only some records carry the vector) names records that are not in
 * the index at all. The shortfall budget of the walk was capped by the list's size, which no complete answer can meet, so every
 * search ran the issue #3722 completion scan, found nothing new, and logged "graph may need rebuilding" at WARNING about a healthy
 * graph. The budget is now capped by the members the index can answer, and the controls pin that a member the walk genuinely did
 * not reach still gets the scan.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class SparseAllowListShortfallIssue13149Test extends TestHelper {
  private static final int    DIMENSIONS = 8;
  private static final String WARNING    = "graph may need rebuilding";

  private final AtomicInteger warnings = new AtomicInteger();
  private       Logger        originalLogger;

  @BeforeEach
  void keepTheGraphAsBuiltAndCountTheWarnings() {
    GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD.setValue(1_000_000);
    GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO.setValue(0f);
    GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.setValue(0);
    originalLogger = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new WarningCounter(warnings, originalLogger));
  }

  @AfterEach
  void restore() {
    LogManager.instance().setLogger(originalLogger);
    GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD.reset();
    GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO.reset();
    GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS.reset();
  }

  /** The reported shape: about 10% of the records carry the vector, and a batch of 300 random records is scored with k = 300. */
  @Test
  void aBatchMostlyWithoutTheVectorIsAnsweredWithoutAScanOrAWarning() {
    final Random random = new Random(13149);
    createType("NONE", false);
    final Map<RID, float[]> vectors = new HashMap<>();
    final List<RID> all = insertSparse(random, 2000, 10, vectors);
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    final long scansBefore = bruteForceScans(index);
    for (int probe = 0; probe < 10; probe++) {
      final List<RID> batch = randomBatch(random, all, 300);
      final float[] query = gaussian(random);
      final List<Pair<RID, Float>> answer = index.findNeighborsFromVector(query, batch.size(), new HashSet<>(batch));

      assertThat(ridsOf(answer)).as("every member of the batch that carries the vector, and only those")
          .containsExactlyInAnyOrderElementsOf(membersWithAVector(batch, vectors));
      assertThat(distancesOf(answer)).as("nearest first").isSorted();
    }
    assertThat(bruteForceScans(index) - scansBefore).as("the answers were complete, so nothing was left for a scan to find").isZero();
    assertThat(warnings.get()).as("and no healthy graph is blamed").isZero();
  }

  /** The same through {@code vector.neighbors(..., {filter: rids})}, the function the reporter calls. */
  @Test
  void theSqlFunctionAnswersTheBatchWithoutAScanOrAWarning() {
    final Random random = new Random(7);
    createType("NONE", false);
    final Map<RID, float[]> vectors = new HashMap<>();
    final List<RID> all = insertSparse(random, 2000, 10, vectors);
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    final List<RID> batch = randomBatch(random, all, 500);
    final long scansBefore = bruteForceScans(index);
    final List<RID> answered = new ArrayList<>();
    try (final ResultSet rows = database.query("sql", "SELECT expand(vector.neighbors('Doc[v]', ?, ?, {filter: ?}))", gaussian(random),
        batch.size(), batch)) {
      rows.stream().map(Result::getIdentity).forEach(rid -> answered.add(rid.orElseThrow()));
    }

    assertThat(answered).containsExactlyInAnyOrderElementsOf(membersWithAVector(batch, vectors));
    assertThat(bruteForceScans(index) - scansBefore).isZero();
    assertThat(warnings.get()).isZero();
  }

  /**
   * Inside a transaction that removed members, rewrote others, gave a member without a vector one and inserted new members: the
   * answerable members are the transaction's view of them, so the answer is still complete without a scan.
   */
  @Test
  void aTransactionsOwnWritesToTheBatchAreCountedAsItSeesThem() {
    final Random random = new Random(42);
    createType("NONE", false);
    final Map<RID, float[]> vectors = new HashMap<>();
    final List<RID> all = insertSparse(random, 2000, 10, vectors);
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    final List<RID> batch = randomBatch(random, all, 300);
    final List<RID> withVector = membersWithAVector(batch, vectors);
    final List<RID> withoutVector = new ArrayList<>(batch);
    withoutVector.removeAll(withVector);
    assertThat(withVector).hasSizeGreaterThan(6);

    database.begin();
    try {
      // superseded: two removed, two rewritten
      for (int i = 0; i < 2; i++) {
        database.lookupByRID(withVector.get(i), false).asDocument().delete();
        vectors.remove(withVector.get(i));
      }
      for (int i = 2; i < 4; i++) {
        final float[] rewritten = gaussian(random);
        final MutableDocument doc = database.lookupByRID(withVector.get(i), false).asDocument().modify();
        doc.set("v", rewritten).save();
        vectors.put(withVector.get(i), rewritten);
      }
      // pending: a member that had no vector gets one, and new records join the batch
      final float[] added = gaussian(random);
      database.lookupByRID(withoutVector.getFirst(), false).asDocument().modify().set("v", added).save();
      vectors.put(withoutVector.getFirst(), added);
      for (int i = 0; i < 5; i++) {
        final float[] vector = gaussian(random);
        final RID rid = database.newDocument("Doc").set("v", vector).save().getIdentity();
        vectors.put(rid, vector);
        batch.add(rid);
      }
      batch.removeAll(withVector.subList(0, 2));
      batch.add(withVector.get(0)); // a deleted member stays in the list and must not be answered

      final long scansBefore = bruteForceScans(index);
      final List<Pair<RID, Float>> answer = index.findNeighborsFromVector(gaussian(random), batch.size(), new HashSet<>(batch));

      assertThat(ridsOf(answer)).containsExactlyInAnyOrderElementsOf(membersWithAVector(batch, vectors));
      assertThat(bruteForceScans(index) - scansBefore).isZero();
      assertThat(warnings.get()).isZero();
    } finally {
      database.rollback();
    }
  }

  /**
   * Control: a BINARY index with a hierarchical graph leaves some of its nodes out of every walk (issue #13128). A batch that
   * names every record, half of them without a vector, still has those unreached members to answer, so the scan must run and
   * complete the answer: the cap counts members with a vector, it does not hide them.
   */
  @Test
  void aMemberWithAVectorTheWalkDidNotReachStillGetsTheScan() {
    final Random random = new Random(1);
    createType("BINARY", true);
    final Map<RID, float[]> vectors = new HashMap<>();
    final List<RID> all = insertSparse(random, 2200, 50, vectors);
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    final long scansBefore = bruteForceScans(index);
    final List<Pair<RID, Float>> answer = index.findNeighborsFromVector(gaussian(random), all.size(), 2000, new HashSet<>(all));

    assertThat(ridsOf(answer)).as("every record that carries the vector").containsExactlyInAnyOrderElementsOf(vectors.keySet());
    assertThat(bruteForceScans(index) - scansBefore).as("completed by the scan, the walk alone leaves some out").isPositive();
  }

  /** The same control inside a transaction whose pending rows are in the batch: they must not hide the unreached members either. */
  @Test
  void pendingRowsOfTheBatchDoNotHideAMemberTheWalkDidNotReach() {
    final Random random = new Random(2);
    createType("BINARY", true);
    final Map<RID, float[]> vectors = new HashMap<>();
    final List<RID> all = insertSparse(random, 2200, 50, vectors);
    final LSMVectorIndex index = vectorIndex();
    index.buildVectorGraphNow();

    database.begin();
    try {
      for (int i = 0; i < 20; i++) {
        final float[] vector = gaussian(random);
        final RID rid = database.newDocument("Doc").set("v", vector).save().getIdentity();
        vectors.put(rid, vector);
        all.add(rid);
      }
      final List<Pair<RID, Float>> answer = index.findNeighborsFromVector(gaussian(random), all.size(), 2000, new HashSet<>(all));
      assertThat(ridsOf(answer)).containsExactlyInAnyOrderElementsOf(vectors.keySet());
    } finally {
      database.rollback();
    }
  }

  private void createType(final String quantization, final boolean hierarchy) {
    database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(1).create().createProperty("v", Type.ARRAY_OF_FLOATS);
    database.command("sql",
        "CREATE INDEX ON Doc (v) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS + ", similarity: 'COSINE', quantization: '"
            + quantization + "', addHierarchy: " + hierarchy
            + ", maxConnections: 16, beamWidth: 100, inactivityRebuildTimeoutMs: 3600000}").close();
  }

  /** {@code n} records, {@code percentWithVector}% of which carry the vector: the sparse property of the report. */
  private List<RID> insertSparse(final Random random, final int n, final int percentWithVector, final Map<RID, float[]> vectors) {
    final List<RID> rids = new ArrayList<>(n);
    database.transaction(() -> {
      for (int i = 0; i < n; i++) {
        final MutableDocument doc = database.newDocument("Doc");
        float[] vector = null;
        if (random.nextInt(100) < percentWithVector) {
          vector = gaussian(random);
          doc.set("v", vector);
        }
        final RID rid = doc.save().getIdentity();
        rids.add(rid);
        if (vector != null)
          vectors.put(rid, vector);
      }
    });
    return rids;
  }

  private static List<RID> randomBatch(final Random random, final List<RID> all, final int size) {
    final List<RID> shuffled = new ArrayList<>(all);
    Collections.shuffle(shuffled, random);
    return new ArrayList<>(shuffled.subList(0, size));
  }

  private static List<RID> membersWithAVector(final List<RID> batch, final Map<RID, float[]> vectors) {
    final Set<RID> distinct = new HashSet<>();
    for (final RID rid : batch)
      if (vectors.containsKey(rid))
        distinct.add(rid);
    return new ArrayList<>(distinct);
  }

  private static List<RID> ridsOf(final List<Pair<RID, Float>> answer) {
    final List<RID> rids = new ArrayList<>(answer.size());
    for (final Pair<RID, Float> row : answer)
      rids.add(row.getFirst().getIdentity());
    return rids;
  }

  private static List<Float> distancesOf(final List<Pair<RID, Float>> answer) {
    final List<Float> distances = new ArrayList<>(answer.size());
    for (final Pair<RID, Float> row : answer)
      distances.add(row.getSecond());
    return distances;
  }

  private LSMVectorIndex vectorIndex() {
    return (LSMVectorIndex) ((TypeIndex) database.getSchema().getType("Doc").getPolymorphicIndexByProperties("v")).getIndexesOnBuckets()[0];
  }

  private static float[] gaussian(final Random random) {
    final float[] vector = new float[DIMENSIONS];
    for (int j = 0; j < DIMENSIONS; j++)
      vector[j] = (float) random.nextGaussian();
    return vector;
  }

  private static long bruteForceScans(final LSMVectorIndex index) {
    return index.getStats().get("bruteForceScans");
  }

  /** Counts the shortfall WARNING, and passes every message on. */
  private static final class WarningCounter implements Logger {
    private final AtomicInteger count;
    private final Logger        delegate;

    WarningCounter(final AtomicInteger count, final Logger delegate) {
      this.count = count;
      this.delegate = delegate;
    }

    private void count(final Level level, final String message) {
      if (message != null && level.intValue() >= Level.WARNING.intValue() && message.contains(WARNING))
        count.incrementAndGet();
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6, final Object arg7,
        final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12, final Object arg13,
        final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      count(level, message);
      delegate.log(requester, level, message, exception, context, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11,
          arg12, arg13, arg14, arg15, arg16, arg17);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object... args) {
      count(level, message);
      delegate.log(requester, level, message, exception, context, args);
    }

    @Override
    public boolean isLoggable(final Object requester, final Level level) {
      return true;
    }

    @Override
    public void flush() {
      delegate.flush();
    }
  }
}
