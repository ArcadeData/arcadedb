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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14508
 * <p>
 * A write inside {@code CALL { }} is seen by the RETURN of every row that binds the written node, as a plain SET is and as
 * Neo4j does: on two nodes that each set the other, both rows return 9. The first row returned 0: it was handed out before
 * the body of the second row wrote its node.
 */
class Issue14508CallWriteVisibleToOtherRowsTest extends TestHelper {
  private static final String PAIRS = "MATCH (x:A), (y:A) WHERE x <> y WITH x, y ORDER BY x.k ";

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {k: 1, v: 0}), (:A {k: 2, v: 0})").close());
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "CALL (y) { SET y.v = 9 }",
      "CALL (y) { SET y.v = 9 RETURN 1 AS one }",
      "CALL (y) { MERGE (z:A {k: y.k}) ON MATCH SET z.v = 9 }",
      "SET y.v = 9" })
  void everyRowReturnsTheWriteOfTheOtherRow(final String write) {
    assertThat(returned(PAIRS + write + " RETURN x.v AS v")).containsExactly(9L, 9L);
  }

  @Test
  void aRemoveInsideCallIsSeenByEveryRow() {
    assertThat(returned(PAIRS + "CALL (y) { REMOVE y.v } RETURN x.v AS v")).containsExactly(null, null);
  }

  /** More rows than one pull batch: the first rows handed out still read the writes of the last ones. */
  @Test
  void aWriteIsSeenAcrossPullBatches() {
    database.transaction(() -> database.command("opencypher", "UNWIND range(1, 300) AS i CREATE (:C {k: i, v: 0})").close());
    final List<Object> values = returned(
        "MATCH (c:C) WITH c ORDER BY c.k MATCH (d:C {k: CASE c.k WHEN 300 THEN 1 ELSE c.k + 1 END}) "
            + "CALL (d) { SET d.v = 1 } RETURN c.v AS v");
    assertThat(values).hasSize(300).containsOnly(1L);
  }

  @Test
  void aReadOnlyBodyKeepsStreaming() {
    assertThat(returned(PAIRS + "CALL (y) { RETURN y.v AS yv } RETURN x.v AS v")).containsExactly(0L, 0L);
  }

  private List<Object> returned(final String cypher) {
    final List<Object> values = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext()) {
          final Number v = rs.next().getProperty("v");
          values.add(v == null ? null : v.longValue());
        }
      }
    });
    return values;
  }
}
