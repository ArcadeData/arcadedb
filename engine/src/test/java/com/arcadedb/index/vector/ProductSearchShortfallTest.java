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

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.Pair;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A search that asks for at least as many rows as the index holds must answer every one of them (issue #14506). The graph walk can
 * leave nodes out; the exact search notices that it found fewer rows than the index holds and completes the answer with a
 * brute-force scan (issue #3722). The PQ search of a PRODUCT index had no such step and answered the rows its walk found, with no
 * error.
 * <p>
 * Every shape is searched three times: the first search after the index is built runs before the PQ codes exist and takes the
 * exact search, so only the later ones reach the PQ walk.
 */
class ProductSearchShortfallTest extends TestHelper {
  private static final int DIMENSIONS = 16;
  private static final int VECTORS    = 1500;

  /**
   * DOT_PRODUCT over vectors that are not unit length: about 40% of the scores against the query are below the zero JVector's walk
   * used as its score floor, and the walk returned none of those.
   */
  @Test
  void anExhaustiveSearchOfAProductIndexAnswersEveryRecord() {
    createIndexAndPopulate();
    for (int search = 0; search < 3; search++)
      assertThat(searchIds("{efSearch: " + 3 * VECTORS + "}")).as("the PQ search with the default re-rank").hasSize(VECTORS);
  }

  @Test
  void anExhaustiveSearchWithoutAReRankAnswersEveryRecord() {
    createIndexAndPopulate();
    for (int search = 0; search < 3; search++)
      assertThat(searchIds("{efSearch: " + 3 * VECTORS + ", rerank: 0}")).as("the PQ search on the PQ scores").hasSize(VECTORS);
  }

  /**
   * The walk itself returns the vectors whose DOT_PRODUCT score is below zero: with no score floor a beam as wide as the graph needs
   * no completion scan, on the PQ walk and on the exact one. A graph this small is connected whatever the build, so it is the score
   * floor alone that decides whether the walk returns every node.
   */
  @ParameterizedTest
  @ValueSource(strings = { "PRODUCT", "NONE" })
  void aDotProductWalkReturnsTheVectorsScoredBelowZero(final String quantization) {
    final int vectors = 200;
    database.command("sql", "create document type Vec buckets 1");
    database.command("sql", "create property Vec.v ARRAY_OF_FLOATS");
    final Random random = new Random(11);
    database.transaction(() -> {
      for (int i = 0; i < vectors; i++)
        database.newDocument("Vec").set("v", gaussian(random)).save();
    });
    database.command("sql", "create index on Vec (v) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS
        + ", similarity: 'DOT_PRODUCT', quantization: '" + quantization + "'}");
    final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getType("Vec").getPolymorphicIndexByProperties("v"))
        .getIndexesOnBuckets()[0];
    final float[] query = gaussian(new Random(99));
    // Builds the graph and, for PRODUCT, the codes the later searches walk
    index.findNeighbors(query, vectors + 10, 3 * vectors, 0, null, WorkGuard.forCommandDeadline(null));

    final long scansBefore = index.getStats().get("bruteForceScans");
    assertThat(index.findNeighbors(query, vectors + 10, 3 * vectors, 0, null, WorkGuard.forCommandDeadline(null))).hasSize(vectors);
    assertThat(index.getStats().get("bruteForceScans") - scansBefore).as("the walk answered every vector on its own").isZero();
  }

  /**
   * Many exact copies of a few vectors at default settings: the graph has nodes a beam as wide as the graph does not return, an
   * exact copy of the query among them.
   */
  @ParameterizedTest
  @ValueSource(ints = { 0, 10 })
  void aSearchOverManyIdenticalVectorsAnswersEveryRecord(final int rerank) {
    database.command("sql", "create document type Dup buckets 1");
    database.command("sql", "create property Dup.id INTEGER");
    database.command("sql", "create property Dup.v ARRAY_OF_FLOATS");
    final Random random = new Random(3);
    final float[][] distinct = { gaussian(random), gaussian(random), gaussian(random) };
    database.transaction(() -> {
      for (int i = 0; i < 600; i++)
        database.newDocument("Dup").set("id", i).set("v", distinct[i % 3]).save();
    });
    database.command("sql", "create index on Dup (v) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS + ", quantization: 'PRODUCT'}");

    for (int search = 0; search < 3; search++)
      assertThat(searchIds("Dup[v]", distinct[0], 1000, "{rerank: " + rerank + "}")).as("search %d", search).hasSize(600);
  }

  /**
   * A codebook of two clusters per subspace gives most vectors the same codes. Whether a walk misses a node depends on the graph the
   * multi-threaded build produces, which leaves one short about half the time, so several indexes are searched.
   */
  @ParameterizedTest
  @ValueSource(ints = { 0, 10 })
  void aSearchWithASmallCodebookAnswersEveryRecord(final int rerank) {
    for (int seed = 1; seed <= 8; seed++) {
      final String type = "Small" + seed;
      database.command("sql", "create document type " + type + " buckets 1");
      database.command("sql", "create property " + type + ".id INTEGER");
      database.command("sql", "create property " + type + ".v ARRAY_OF_FLOATS");
      final Random random = new Random(seed);
      database.transaction(() -> {
        for (int i = 0; i < 300; i++)
          database.newDocument(type).set("id", i).set("v", gaussian(random)).save();
      });
      database.command("sql", "create index on " + type + " (v) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS
          + ", quantization: 'PRODUCT', pqClusters: 2}");

      final float[] query = gaussian(random);
      for (int search = 0; search < 3; search++)
        assertThat(searchIds(type + "[v]", query, 1000, "{rerank: " + rerank + "}")).as("index %d, search %d", seed, search)
            .hasSize(300);
    }
  }

  /**
   * An allow-list too wide for the pre-filter plan sends the search down the filtered walk, and the answer a short walk is completed
   * to is every member of the list.
   */
  @Test
  void aShortSearchWithAnAllowListAnswersEveryMember() {
    database.command("sql", "create document type Dup buckets 1");
    database.command("sql", "create property Dup.v ARRAY_OF_FLOATS");
    final Random random = new Random(3);
    final float[][] distinct = { gaussian(random), gaussian(random), gaussian(random) };
    final Set<RID> allowed = new HashSet<>();
    database.transaction(() -> {
      for (int i = 0; i < 600; i++) {
        final RID rid = database.newDocument("Dup").set("v", distinct[i % 3]).save().getIdentity();
        if (i % 2 == 0)
          allowed.add(rid);
      }
    });
    database.command("sql", "create index on Dup (v) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS + ", quantization: 'PRODUCT'}");
    final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getType("Dup").getPolymorphicIndexByProperties("v"))
        .getIndexesOnBuckets()[0];

    for (int search = 0; search < 3; search++) {
      final List<Pair<RID, Float>> answer = index.findNeighbors(distinct[0], 1000, -1, 0, allowed, WorkGuard.forCommandDeadline(null));
      final Set<RID> rids = new HashSet<>();
      for (final Pair<RID, Float> row : answer)
        rids.add(row.getFirst());
      assertThat(rids).as("search %d", search).isEqualTo(allowed);
    }
  }

  /** The rows the calling transaction wrote and has not committed are counted in the answer a short walk is completed to. */
  @Test
  void aShortSearchInsideATransactionAnswersTheRowsItWrote() {
    database.command("sql", "create document type Dup buckets 1");
    database.command("sql", "create property Dup.id INTEGER");
    database.command("sql", "create property Dup.v ARRAY_OF_FLOATS");
    final Random random = new Random(3);
    final float[][] distinct = { gaussian(random), gaussian(random), gaussian(random) };
    database.transaction(() -> {
      for (int i = 0; i < 600; i++)
        database.newDocument("Dup").set("id", i).set("v", distinct[i % 3]).save();
    });
    database.command("sql", "create index on Dup (v) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS + ", quantization: 'PRODUCT'}");
    // The codes the PQ walk needs
    searchIds("Dup[v]", distinct[0], 1000, "{rerank: 0}");

    database.transaction(() -> {
      for (int i = 600; i < 610; i++)
        database.newDocument("Dup").set("id", i).set("v", gaussian(random)).save();
      assertThat(searchIds("Dup[v]", distinct[0], 1000, "{rerank: 0}")).as("the committed rows and the 10 pending ones").hasSize(610);
    });
  }

  private Set<Integer> searchIds(final String options) {
    return searchIds("Doc[embedding]", query(), VECTORS + 10, options);
  }

  private Set<Integer> searchIds(final String indexName, final float[] query, final int k, final String options) {
    final Set<Integer> ids = new HashSet<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT id FROM (SELECT expand(vector.neighbors('" + indexName + "', :query, " + k + ", " + options + ")))",
        Map.of("query", query))) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }

  private static float[] query() {
    return gaussian(new Random(99));
  }

  private static float[] gaussian(final Random random) {
    final float[] vector = new float[DIMENSIONS];
    for (int d = 0; d < DIMENSIONS; d++)
      vector[d] = (float) random.nextGaussian();
    return vector;
  }

  private void createIndexAndPopulate() {
    database.command("sql", "create vertex type Doc buckets 3");
    database.command("sql", "create property Doc.id INTEGER");
    database.command("sql", "create property Doc.embedding ARRAY_OF_FLOATS");
    final Random random = new Random(11);
    database.transaction(() -> {
      for (int i = 0; i < VECTORS; i++)
        database.newVertex("Doc").set("id", i).set("embedding", gaussian(random)).save();
    });
    database.command("sql", "create index on Doc (embedding) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS
        + ", similarity: 'DOT_PRODUCT', quantization: 'PRODUCT'}");
  }
}
