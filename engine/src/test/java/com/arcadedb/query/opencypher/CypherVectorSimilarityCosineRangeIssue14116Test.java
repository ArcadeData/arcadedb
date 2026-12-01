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

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Issue #14116: {@code vector.similarity.cosine} answered the raw cosine, in [-1, 1], where Neo4j answers {@code (1 + cos) / 2}, in
 * [0, 1], which is also the score ArcadeDB's own COSINE vector index gives the same pair. Every expected value is what Neo4j 5.26 returns.
 */
class CypherVectorSimilarityCosineRangeIssue14116Test extends TestHelper {
  @Test
  void theSimilarityIsTheCosineMappedToZeroOne() {
    assertThat(cosine("[1.0, 0.0]", "[1.0, 0.0]")).isCloseTo(1.0, within(1e-6));
    assertThat(cosine("[1.0, 0.0]", "[2.0, 0.0]")).isCloseTo(1.0, within(1e-6));
    assertThat(cosine("[1.0, 0.0]", "[0.0, 1.0]")).isCloseTo(0.5, within(1e-6));
    assertThat(cosine("[1.0, 0.0]", "[1.0, 1.0]")).isCloseTo(0.8535534143447876, within(1e-6));
    assertThat(cosine("[1.0, 0.0]", "[-1.0, 0.0]")).isCloseTo(0.0, within(1e-6));
    assertThat(cosine("[1, 2]", "[3, 4]")).isCloseTo(0.9919349551200867, within(1e-6));
    assertThat(cosine("[1.0, 2.0, 3.0]", "[1.0, 1.0, 1.0]")).isCloseTo(0.9629100561141968, within(1e-6));
    assertThat(cosine("toFloatList([1, 2])", "[1.0, 0.0]")).isCloseTo(0.7236068248748779, within(1e-6));
  }

  @Test
  void aStoredVectorScoresTheSameWay() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:Doc {id: 1, embedding: [1.0, 0.0]}), (:Doc {id: 2, embedding: [0.0, 1.0]}), (:Doc {id: 3, embedding: [1.0, 1.0]}), (:Doc {id: 4, embedding: [-1.0, 0.0]})"));
    final List<Double> scores = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (d:Doc) RETURN vector.similarity.cosine(d.embedding, [1.0, 0.0]) AS s ORDER BY d.id")) {
      while (rs.hasNext())
        scores.add(rs.next().<Number>getProperty("s").doubleValue());
    }
    assertThat(scores).hasSize(4);
    assertThat(scores.get(0)).isCloseTo(1.0, within(1e-6));
    assertThat(scores.get(1)).isCloseTo(0.5, within(1e-6));
    assertThat(scores.get(2)).isCloseTo(0.8535534143447876, within(1e-6));
    assertThat(scores.get(3)).isCloseTo(0.0, within(1e-6));
  }

  @Test
  void aNullVectorGivesNull() {
    try (final ResultSet rs = database.query("opencypher", "RETURN vector.similarity.cosine(null, [1.0, 0.0]) AS s")) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("s")).isNull();
    }
  }

  private double cosine(final String a, final String b) {
    try (final ResultSet rs = database.query("opencypher", "RETURN vector.similarity.cosine(" + a + ", " + b + ") AS s")) {
      return rs.next().<Number>getProperty("s").doubleValue();
    }
  }
}
