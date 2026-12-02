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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A DOT_PRODUCT index accepted a vector whose squared norm overflows a float, and scored it -Infinity (or NaN against another such
 * vector) against every query, so it ranked among the nearest whatever the query: the same state COSINE already refuses (issue
 * #11635). Such a vector is unscorable, as the all-zero one is, and a query of that size is refused.
 */
class DotProductOverflowVectorTest extends TestHelper {
  private static final int DIMENSIONS = 8;

  @Test
  void aVectorBeyondTheFloatRangeIsLeftOutOfTheAnswers() {
    for (final String quantization : new String[] { "NONE", "INT8", "BINARY" }) {
      final String type = "Doc" + quantization;
      database.command("sql", "create vertex type " + type);
      database.command("sql", "create property " + type + ".id INTEGER");
      database.command("sql", "create property " + type + ".embedding ARRAY_OF_FLOATS");
      database.command("sql", "create index on " + type + " (embedding) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS
          + ", similarity: 'DOT_PRODUCT', quantization: '" + quantization + "'}");
      final Random random = new Random(3);
      database.transaction(() -> {
        for (int i = 0; i < 30; i++)
          database.newVertex(type).set("id", i).set("embedding", unit(random)).save();
        final float[] huge = new float[DIMENSIONS];
        java.util.Arrays.fill(huge, 1e30f);
        database.newVertex(type).set("id", 1000).set("embedding", huge).save();
      });

      final List<Integer> ids = new ArrayList<>();
      try (final ResultSet rs = database.query("sql",
          "SELECT id, distance FROM (SELECT expand(vector.neighbors('" + type + "[embedding]', :query, 50)))",
          Map.of("query", unit(new Random(8))))) {
        while (rs.hasNext()) {
          final var row = rs.next();
          assertThat(row.<Number>getProperty("distance").doubleValue()).as(quantization).isFinite();
          ids.add(row.<Number>getProperty("id").intValue());
        }
      }
      assertThat(ids).as(quantization + ": the unit vectors answer, the vector beyond the float range does not").hasSize(30)
          .doesNotContain(1000);

      final float[] hugeQuery = new float[DIMENSIONS];
      java.util.Arrays.fill(hugeQuery, 1e30f);
      assertThatThrownBy(() -> database.query("sql", "SELECT expand(vector.neighbors('" + type + "[embedding]', :query, 5))",
          Map.of("query", hugeQuery)).close()).hasMessageContaining("DOT_PRODUCT");
    }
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
