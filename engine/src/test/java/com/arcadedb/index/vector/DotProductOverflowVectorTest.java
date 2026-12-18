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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A DOT_PRODUCT index accepted a vector whose squared norm overflows a float, and scored it -Infinity (or NaN against another such
 * vector) against every query, so it ranked among the nearest whatever the query: the same state COSINE already refuses (issue
 * #11635). Such a vector is unscorable, as the all-zero one is, and a query of that size is refused (issue #15131).
 */
class DotProductOverflowVectorTest extends TestHelper {
  private static final int DIMENSIONS = 8;
  private static final int UNIT_VECTORS = 200;
  private static final int HUGE_ID = 1000;

  @ParameterizedTest
  @ValueSource(strings = { "NONE", "INT8", "BINARY", "PRODUCT" })
  void aVectorBeyondTheFloatRangeIsLeftOutOfTheAnswers(final String quantization) {
    for (final boolean indexFirst : new boolean[] { true, false }) {
      final String type = "Doc" + quantization + (indexFirst ? "IndexFirst" : "DataFirst");
      createType(type);
      if (indexFirst)
        createIndex(type, quantization);
      final Random random = new Random(3);
      database.transaction(() -> {
        for (int i = 0; i < UNIT_VECTORS; i++)
          database.newVertex(type).set("id", i).set("embedding", unit(random)).save();
        database.newVertex(type).set("id", HUGE_ID).set("embedding", huge()).save();
      });
      if (!indexFirst)
        createIndex(type, quantization);

      final List<Integer> ids = neighbors(type, unit(new Random(8)), UNIT_VECTORS + 50);
      assertThat(ids).as(quantization + " " + type + ": the unit vectors answer, the vector beyond the float range does not")
          .hasSize(UNIT_VECTORS).doesNotContain(HUGE_ID);

      assertThatThrownBy(() -> database.query("sql", "SELECT expand(vector.neighbors('" + type + "[embedding]', :query, 5))",
          Map.of("query", huge())).close()).as(quantization + " " + type).hasMessageContaining("DOT_PRODUCT");
    }
  }

  /** The issue's own scenario: every indexed vector is beyond the float range, so no distance is finite and none is answered. */
  @ParameterizedTest
  @ValueSource(strings = { "NONE", "BINARY" })
  void anIndexOfOnlyHugeVectorsAnswersNothingNonFinite(final String quantization) {
    final String type = "Huge" + quantization;
    createType(type);
    createIndex(type, quantization);
    final Random random = new Random(3);
    database.transaction(() -> {
      for (int i = 0; i < 30; i++)
        database.newVertex(type).set("id", i).set("embedding", scaled(random, 1e30f)).save();
    });

    assertThat(neighbors(type, unit(new Random(8)), 50)).as(quantization).isEmpty();
    assertThatThrownBy(() -> database.query("sql", "SELECT expand(vector.neighbors('" + type + "[embedding]', :query, 50))",
        Map.of("query", scaled(new Random(3), 1e30f))).close()).as(quantization).hasMessageContaining("DOT_PRODUCT");
  }

  private void createType(final String type) {
    database.command("sql", "create vertex type " + type);
    database.command("sql", "create property " + type + ".id INTEGER");
    database.command("sql", "create property " + type + ".embedding ARRAY_OF_FLOATS");
  }

  private void createIndex(final String type, final String quantization) {
    database.command("sql", "create index on " + type + " (embedding) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS
        + ", similarity: 'DOT_PRODUCT', quantization: '" + quantization + "'}");
  }

  private List<Integer> neighbors(final String type, final float[] query, final int k) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT id, distance FROM (SELECT expand(vector.neighbors('" + type + "[embedding]', :query, " + k + ")))",
        Map.of("query", query))) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        assertThat(row.<Number>getProperty("distance").doubleValue()).as(type).isFinite();
        ids.add(row.<Number>getProperty("id").intValue());
      }
    }
    return ids;
  }

  private static float[] huge() {
    final float[] vector = new float[DIMENSIONS];
    Arrays.fill(vector, 1e30f);
    return vector;
  }

  private static float[] scaled(final Random random, final float scale) {
    final float[] vector = new float[DIMENSIONS];
    for (int d = 0; d < DIMENSIONS; d++)
      vector[d] = (float) random.nextGaussian() * scale;
    return vector;
  }

  private static float[] unit(final Random random) {
    final float[] vector = new float[DIMENSIONS];
    double norm = 0;
    for (int d = 0; d < DIMENSIONS; d++) {
      vector[d] = (float) random.nextGaussian();
      norm += vector[d] * vector[d];
    }
    for (int d = 0; d < DIMENSIONS; d++)
      vector[d] /= (float) Math.sqrt(norm);
    return vector;
  }
}
