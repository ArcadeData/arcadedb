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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14791: {@code vector_distance(a, b, DOT)} answered the dot product {@code a . b}, so {@code ORDER BY} the distance
 * ranked the least similar vector first. Like the other metrics it is a distance, the negated dot product
 * {@code -(a . b)}: the smaller, the more similar.
 */
class Issue14791VectorDistanceDotTest extends TestHelper {

  @Test
  void dotIsTheNegatedDotProduct() {
    final Result row = database.query("opencypher",
        "RETURN vector_distance([1, 0], [1, 0], DOT) AS same, vector_distance([1, 0], [-1, 0], DOT) AS opposite, "
            + "vector_distance([1, 0], [0, 1], DOT) AS orthogonal, "
            + "vector_distance(vector([1, 2, 3], 3, INTEGER8), vector([1, 2, 4], 3, INTEGER8), DOT) AS int8").next();
    assertThat(row.<Number>getProperty("same").doubleValue()).isEqualTo(-1.0);
    assertThat(row.<Number>getProperty("opposite").doubleValue()).isEqualTo(1.0);
    assertThat(row.<Number>getProperty("orthogonal").doubleValue()).isEqualTo(0.0);
    assertThat(row.<Number>getProperty("int8").doubleValue()).isEqualTo(-17.0);
  }

  @Test
  void orderByDotDistanceRanksTheMostSimilarFirst() {
    try (final ResultSet rs = database.query("opencypher",
        "UNWIND [[1, 0], [-1, 0], [0, 1]] AS v RETURN v, vector_distance([1, 0], v, DOT) AS d ORDER BY d")) {
      final List<Object> order = rs.stream().map(r -> r.getProperty("v")).toList();
      assertThat(order).containsExactly(List.of(1L, 0L), List.of(0L, 1L), List.of(-1L, 0L));
    }
  }

  @Test
  void aNullVectorStillAnswersNull() {
    final Result row = database.query("opencypher", "RETURN vector_distance(null, [1, 0], DOT) AS d").next();
    assertThat(row.<Object>getProperty("d")).isNull();
  }
}
