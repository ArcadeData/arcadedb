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
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A search that asks for at least as many rows as the index holds must answer every one of them. The graph walk can leave nodes
 * out; the exact search notices that it found fewer rows than the index holds and completes the answer with a brute-force scan
 * (issue #3722). The PQ search of a PRODUCT index had no such step and answered the rows its walk found, with no error.
 * <p>
 * The vectors are not unit length under DOT_PRODUCT, so the scores of about 40% of them are below the zero JVector's search
 * accepts, and the walk returns none of those: a miss that does not depend on the graph the multi-threaded build happens to
 * produce.
 */
class ProductSearchShortfallTest extends TestHelper {
  private static final int DIMENSIONS = 16;
  private static final int VECTORS    = 1500;

  @Test
  void anExhaustiveSearchOfAProductIndexAnswersEveryRecord() {
    createIndexAndPopulate();
    assertThat(searchIds("{efSearch: " + 3 * VECTORS + "}")).as("the PQ search with the default re-rank").hasSize(VECTORS);
  }

  @Test
  void anExhaustiveSearchWithoutAReRankAnswersEveryRecord() {
    createIndexAndPopulate();
    assertThat(searchIds("{efSearch: " + 3 * VECTORS + ", rerank: 0}")).as("the PQ search on the PQ scores").hasSize(VECTORS);
  }

  private Set<Integer> searchIds(final String options) {
    final Set<Integer> ids = new HashSet<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT id FROM (SELECT expand(vector.neighbors('Doc[embedding]', :query, " + (VECTORS + 10) + ", " + options + ")))",
        Map.of("query", query()))) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }

  private static float[] query() {
    final Random random = new Random(99);
    final float[] query = new float[DIMENSIONS];
    for (int d = 0; d < DIMENSIONS; d++)
      query[d] = (float) random.nextGaussian();
    return query;
  }

  private static float[] vector(final Random random) {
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
        database.newVertex("Doc").set("id", i).set("embedding", vector(random)).save();
    });
    database.command("sql", "create index on Doc (embedding) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS
        + ", similarity: 'DOT_PRODUCT', quantization: 'PRODUCT'}");
  }
}
