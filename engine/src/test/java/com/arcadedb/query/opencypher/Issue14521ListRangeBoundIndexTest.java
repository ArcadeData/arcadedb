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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14521
 * <p>
 * A LIST parameter as a range bound is not pushed into the index of an undeclared property, which holds a list as its text:
 * {@code n.p > $v} with {@code $v = []} answered no row where the label scan answers {@code [1]} and {@code [1, 2]}.
 */
class Issue14521ListRangeBoundIndexTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:L {id: 1, p: [1]}), (:L {id: 2, p: [1, 2]}), (:L {id: 3, p: []})").close();
      database.command("opencypher", "CREATE (:K {id: 1, p: [1], q: 1}), (:K {id: 2, p: [1, 2], q: 1}), (:K {id: 3, p: [], q: 1})")
          .close();
    });
    database.command("opencypher", "CREATE INDEX FOR (n:L) ON (n.p)").close();
    database.command("opencypher", "CREATE INDEX FOR (n:K) ON (n.p, n.q)").close();
  }

  @Test
  void aListParameterBoundAnswersTheRowsOfTheScan() {
    assertThat(ids("MATCH (n:L) WHERE n.p > $v RETURN n.id AS id ORDER BY id", Map.of("v", List.of()))).containsExactly(1, 2);
    assertThat(ids("MATCH (n:L) WHERE n.p < $v RETURN n.id AS id ORDER BY id", Map.of("v", List.of(2)))).containsExactly(1, 2, 3);
    assertThat(ids("MATCH (n:L) WHERE n.p >= $v RETURN n.id AS id ORDER BY id", Map.of("v", List.of(1)))).containsExactly(1, 2);
    assertThat(ids("MATCH (n:L) WHERE $lo < n.p <= $hi RETURN n.id AS id ORDER BY id",
        Map.of("lo", List.of(), "hi", List.of(1, 2)))).containsExactly(1, 2);
  }

  @Test
  void aListParameterBoundOnTheLeadingColumnOfACompositeIndex() {
    assertThat(ids("MATCH (n:K) WHERE n.p > $v RETURN n.id AS id ORDER BY id", Map.of("v", List.of()))).containsExactly(1, 2);
  }

  @Test
  void theCountAgreesWithTheRows() {
    assertThat(ids("MATCH (n:L) WHERE n.p > $v RETURN count(*) AS id", Map.of("v", List.of()))).containsExactly(2);
  }

  @Test
  void aLiteralListBoundIsUnchanged() {
    assertThat(ids("MATCH (n:L) WHERE n.p > [] RETURN n.id AS id ORDER BY id", Map.of())).containsExactly(1, 2);
  }

  private List<Integer> ids(final String cypher, final Map<String, Object> params) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", cypher, params)) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }
}
