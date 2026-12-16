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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.Pair;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * On a small index the graph walk can leave exact copies of the query (distance 0) out of a full answer while farther vectors
 * take the rows. The plain search completes a full answer with an exact scan on such an index (issue #14272); the PQ search of a
 * PRODUCT index and the grouped search did not (issue #15423).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ExactCopiesOfTheQueryOnEveryPathTest extends TestHelper {
  private static final int DIMENSIONS = 32;
  private static final int VECTORS    = 2000;
  private static final int COPIES     = 80;

  private float[]      query;
  private Set<Integer> copies;

  /**
   * The PQ search, on the PQ scores alone and re-ranked on the stored vectors. The first search after the build runs before the PQ
   * codes exist and takes the exact search, so the later ones are the ones that reach the PQ walk.
   */
  @ParameterizedTest
  @ValueSource(ints = { 0, 10 })
  void theProductSearchReturnsEveryExactCopy(final int rerank) {
    for (final String similarity : new String[] { "EUCLIDEAN", "COSINE", "DOT_PRODUCT" }) {
      final String type = populate(similarity, "PRODUCT", similarity.hashCode());
      for (int search = 0; search < 3; search++)
        for (final int k : new int[] { COPIES, COPIES + 5, 100 }) {
          final Set<Integer> got = new HashSet<>();
          for (final Result row : neighbors(type, k, "{rerank: " + rerank + "}"))
            got.add(row.<Number>getProperty("k").intValue());
          final Set<Integer> missing = new HashSet<>(copies);
          missing.removeAll(got);
          assertThat(missing).as("%s rerank=%d k=%d search %d: exact copies missing", similarity, rerank, k, search).isEmpty();
          assertThat(got).hasSize(k);
        }
    }
  }

  /**
   * The PQ scan of a small graph with an allow-list too wide for the pre-filter plan: the answer is the allowed copies, then the
   * nearest other allowed rows, and no row outside the list.
   */
  @ParameterizedTest
  @ValueSource(ints = { 0, 10 })
  void theProductScanKeepsToTheAllowList(final int rerank) {
    final String type = populate("EUCLIDEAN", "PRODUCT", 21);
    final LSMVectorIndex index = indexOf(type);
    final Set<RID> allowed = new HashSet<>();
    final Set<Integer> allowedCopies = new HashSet<>();
    try (final ResultSet rs = database.query("sql", "select @rid as rid, k from " + type + " where g = 0")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        allowed.add(row.getProperty("rid"));
        if (copies.contains(row.<Number>getProperty("k").intValue()))
          allowedCopies.add(row.<Number>getProperty("k").intValue());
      }
    }
    assertThat(allowedCopies).hasSize(COPIES / 2);

    for (int search = 0; search < 3; search++) {
      final List<Pair<RID, Float>> answer = index.findNeighbors(query, COPIES, -1, rerank, allowed, WorkGuard.forCommandDeadline(null));
      assertThat(answer).hasSize(COPIES);
      final Set<Integer> got = new HashSet<>();
      for (final Pair<RID, Float> row : answer) {
        assertThat(allowed).as("search %d: a row outside the allow-list", search).contains(row.getFirst());
        got.add(row.getFirst().asDocument().getInteger("k"));
      }
      assertThat(got).as("search %d: allowed copies", search).containsAll(allowedCopies);
    }
  }

  /** The PQ scan of a small graph inside a transaction leaves out the copies the transaction deleted and keeps the others. */
  @ParameterizedTest
  @ValueSource(ints = { 0, 10 })
  void theProductScanLeavesOutTheRowsTheTransactionDeleted(final int rerank) {
    final String type = populate("EUCLIDEAN", "PRODUCT", 22);
    // The codes the PQ path needs
    neighbors(type, COPIES, "{rerank: " + rerank + "}");

    final List<Integer> deleted = new ArrayList<>(copies).subList(0, 10);
    database.begin();
    try {
      for (final int k : deleted)
        database.command("sql", "delete from " + type + " where k = ?", k);
      final Set<Integer> got = new HashSet<>();
      for (final Result row : neighbors(type, COPIES - deleted.size(), "{rerank: " + rerank + "}"))
        got.add(row.<Number>getProperty("k").intValue());
      final Set<Integer> expected = new HashSet<>(copies);
      deleted.forEach(expected::remove);
      assertThat(got).isEqualTo(expected);
    } finally {
      database.rollback();
    }
  }

  /**
   * The grouped search: two groups, each holding half the copies, each capped at the copies it holds. Every row of the answer is
   * an exact copy of the query.
   */
  @ParameterizedTest
  @ValueSource(strings = { "NONE", "PRODUCT" })
  void theGroupedSearchReturnsEveryExactCopy(final String quantization) {
    for (final String similarity : new String[] { "EUCLIDEAN", "COSINE", "DOT_PRODUCT" }) {
      final String type = populate(similarity, quantization, similarity.hashCode() + 7);
      for (int search = 0; search < 3; search++) {
        final Set<Integer> got = new HashSet<>();
        final Map<Integer, Integer> perGroup = new HashMap<>();
        for (final Result row : neighbors(type, 2, "{groupBy: 'g', groupSize: " + COPIES / 2 + "}")) {
          got.add(row.<Number>getProperty("k").intValue());
          perGroup.merge(row.<Number>getProperty("g").intValue(), 1, Integer::sum);
        }
        final Set<Integer> missing = new HashSet<>(copies);
        missing.removeAll(got);
        assertThat(missing).as("%s %s search %d: exact copies missing", similarity, quantization, search).isEmpty();
        assertThat(got).hasSize(COPIES);
        assertThat(perGroup).containsOnlyKeys(0, 1).containsValues(COPIES / 2);
      }
    }
  }

  /**
   * {@link #VECTORS} random vectors, {@link #COPIES} of them replaced by one vector, the query; half the copies have an even
   * {@code k} and half an odd one, so each of the groups {@code g = k % 2} holds {@code COPIES / 2} of them.
   */
  private String populate(final String similarity, final String quantization, final long seed) {
    final String type = "D" + quantization + similarity;
    database.command("sql", "create document type " + type + " buckets 1");
    database.command("sql", "create property " + type + ".v ARRAY_OF_FLOATS");
    database.command("sql", "create property " + type + ".k INTEGER");
    database.command("sql", "create property " + type + ".g INTEGER");
    database.command("sql", "create index on " + type + " (v) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS + ", similarity: '"
        + similarity + "', quantization: '" + quantization + "'}");

    final Random random = new Random(seed);
    query = new float[DIMENSIONS];
    for (int j = 0; j < DIMENSIONS; j++)
      query[j] = (float) random.nextGaussian();
    final List<Integer> even = new ArrayList<>();
    final List<Integer> odd = new ArrayList<>();
    for (int i = 0; i < VECTORS; i++)
      (i % 2 == 0 ? even : odd).add(i);
    Collections.shuffle(even, random);
    Collections.shuffle(odd, random);
    copies = new HashSet<>(even.subList(0, COPIES / 2));
    copies.addAll(odd.subList(0, COPIES / 2));

    database.transaction(() -> {
      for (int i = 0; i < VECTORS; i++) {
        final float[] v = new float[DIMENSIONS];
        if (copies.contains(i))
          System.arraycopy(query, 0, v, 0, DIMENSIONS);
        else
          for (int j = 0; j < DIMENSIONS; j++)
            v[j] = (float) random.nextGaussian();
        database.newDocument(type).set("k", i).set("g", i % 2).set("v", v).save();
      }
    });
    return type;
  }

  private LSMVectorIndex indexOf(final String type) {
    return (LSMVectorIndex) ((TypeIndex) database.getSchema().getType(type).getPolymorphicIndexByProperties("v")).getIndexesOnBuckets()[0];
  }

  private List<Result> neighbors(final String type, final int k, final String options) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "select k, g from (select expand(vector.neighbors('" + type + "[v]', :q, " + k + ", " + options + ")))", Map.of("q", query))) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }
}
