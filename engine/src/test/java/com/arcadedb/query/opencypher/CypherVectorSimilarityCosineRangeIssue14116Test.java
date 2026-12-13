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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Issue #14116: {@code vector.similarity.cosine(a, b)} answers {@code (1 + cos) / 2}, in [0, 1], as Neo4j does and as the score of a
 * COSINE vector index already is, so a threshold or a ranking ported from Neo4j selects the same rows. It used to answer the raw
 * cosine, in [-1, 1].
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherVectorSimilarityCosineRangeIssue14116Test extends TestHelper {
  @Test
  void theSimilarityIsTheCosineMappedOntoZeroToOne() {
    assertThat(similarity("RETURN vector.similarity.cosine([1.0, 0.0], [1.0, 0.0]) AS x")).isCloseTo(1.0, within(1e-6));
    assertThat(similarity("RETURN vector.similarity.cosine([0.0, 1.0], [1.0, 0.0]) AS x")).isCloseTo(0.5, within(1e-6));
    assertThat(similarity("RETURN vector.similarity.cosine([1.0, 1.0], [1.0, 0.0]) AS x")).isCloseTo(0.8535534, within(1e-6));
    assertThat(similarity("RETURN vector.similarity.cosine([-1.0, 0.0], [1.0, 0.0]) AS x")).isCloseTo(0.0, within(1e-6));
    assertThat(similarity("RETURN vector.similarity.cosine([1, 2], [3, 4]) AS x")).isCloseTo(0.99193, within(1e-5));
    assertThat(similarity("RETURN vector.similarity.cosine([1.0, 2.0, 3.0], [1.0, 1.0, 1.0]) AS x")).isCloseTo(0.96291, within(1e-5));
  }

  @Test
  void aThresholdSelectsWhatNeo4jSelects() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:Doc {id: 1, embedding: [1.0, 0.0]}), (:Doc {id: 2, embedding: [0.0, 1.0]}), (:Doc {id: 3, embedding: [1.0, 1.0]}), "
            + "(:Doc {id: 4, embedding: [-1.0, 0.0]})"));
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (d:Doc) WHERE vector.similarity.cosine(d.embedding, [1.0, 0.0]) >= 0.5 RETURN d.id AS id ORDER BY id")) {
      assertThat(rs.stream().map(r -> ((Number) r.getProperty("id")).intValue()).toList()).containsExactly(1, 2, 3);
    }
  }

  @Test
  void nullStillAnswersNull() {
    try (final ResultSet rs = database.query("opencypher", "RETURN vector.similarity.cosine(null, [1.0, 0.0]) AS x", Map.of())) {
      assertThat(rs.next().<Object>getProperty("x")).isNull();
    }
  }

  private double similarity(final String query) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
      assertThat(rs.hasNext()).isTrue();
      final double value = ((Number) rs.next().getProperty("x")).doubleValue();
      assertThat(rs.hasNext()).isFalse();
      return value;
    }
  }
}
