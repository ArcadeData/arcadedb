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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14991: in a {@code CALL { ... UNION ... }} with implicit scope each branch imports outer variables through its own
 * importing {@code WITH}. The imports of all the branches were merged and every branch was seeded with them, so a branch
 * without an importing {@code WITH} still had the outer {@code n} bound and its {@code MATCH (n:U)} matched only that node.
 * Expected values are what Neo4j 5.26 answers.
 */
class CypherCallUnionBranchImportIssue14991Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:U {id: 1}), (:U {id: 2}), (:U {id: 3})").close());
  }

  @Test
  void branchWithoutImportingWithSeesAFreshVariable() {
    final Map<Long, List<Long>> rows = collectPerRow(
        "MATCH (n:U) CALL { WITH n RETURN 0 AS o UNION ALL MATCH (n:U) RETURN n.id AS o } RETURN n.id AS id, collect(o) AS os");
    assertThat(rows).hasSize(3);
    for (final List<Long> os : rows.values())
      assertThat(os).containsExactlyInAnyOrder(0L, 1L, 2L, 3L);
  }

  @Test
  void importingBranchSecond() {
    final Map<Long, List<Long>> rows = collectPerRow(
        "MATCH (n:U) CALL { MATCH (n:U) RETURN n.id AS o UNION ALL WITH n RETURN 0 AS o } RETURN n.id AS id, collect(o) AS os");
    assertThat(rows).hasSize(3);
    for (final List<Long> os : rows.values())
      assertThat(os).containsExactlyInAnyOrder(1L, 2L, 3L, 0L);
  }

  @Test
  void importingWithStarInOneBranchOnly() {
    final Map<Long, List<Long>> rows = collectPerRow(
        "MATCH (n:U) CALL { WITH * RETURN 0 AS o UNION ALL MATCH (n:U) RETURN n.id AS o } RETURN n.id AS id, collect(o) AS os");
    assertThat(rows).hasSize(3);
    for (final List<Long> os : rows.values())
      assertThat(os).containsExactlyInAnyOrder(0L, 1L, 2L, 3L);
  }

  @Test
  void distinctUnion() {
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (n:U) CALL { WITH n RETURN 0 AS o UNION MATCH (n:U) RETURN n.id AS o } RETURN count(*) AS c")) {
      assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(12L);
    }
  }

  @Test
  void eachOfThreeBranchesSeesItsOwnImports() {
    final Map<Long, List<Long>> rows = collectPerRow("MATCH (n:U) CALL { WITH n RETURN n.id AS o "
        + "UNION ALL MATCH (n:U) RETURN n.id * 10 AS o UNION ALL WITH * RETURN n.id * 100 AS o } RETURN n.id AS id, collect(o) AS os");
    assertThat(rows.get(1L)).containsExactlyInAnyOrder(1L, 10L, 20L, 30L, 100L);
    assertThat(rows.get(2L)).containsExactlyInAnyOrder(2L, 10L, 20L, 30L, 200L);
    assertThat(rows.get(3L)).containsExactlyInAnyOrder(3L, 10L, 20L, 30L, 300L);
  }

  @Test
  void importedBranchStillCorrelated() {
    final Map<Long, List<Long>> rows = collectPerRow("MATCH (n:U) CALL { WITH n MATCH (m:U) WHERE m.id > n.id RETURN m.id AS o "
        + "UNION ALL MATCH (n:U) WHERE n.id < 3 RETURN n.id AS o } RETURN n.id AS id, collect(o) AS os");
    assertThat(rows.get(1L)).containsExactlyInAnyOrder(2L, 3L, 1L, 2L);
    assertThat(rows.get(2L)).containsExactlyInAnyOrder(3L, 1L, 2L);
    assertThat(rows.get(3L)).containsExactlyInAnyOrder(1L, 2L);
  }

  @Test
  void nestedCallUnionInsideABranch() {
    final Map<Long, List<Long>> rows = collectPerRow("MATCH (n:U) CALL { WITH n RETURN 0 AS o UNION ALL MATCH (n:U) "
        + "CALL { WITH n RETURN n.id * 10 AS p UNION ALL MATCH (n:U) WHERE n.id = 1 RETURN -1 AS p } RETURN p AS o } "
        + "RETURN n.id AS id, collect(o) AS os");
    assertThat(rows).hasSize(3);
    for (final List<Long> os : rows.values())
      assertThat(os).containsExactlyInAnyOrder(0L, 10L, 20L, 30L, -1L, -1L, -1L);
  }

  @Test
  void twoCallUnionsInARow() {
    final Map<Long, List<Long>> rows = collectPerRow("MATCH (n:U) CALL { WITH n RETURN n.id AS o UNION ALL MATCH (n:U) RETURN 0 AS o } "
        + "CALL { MATCH (n:U) WHERE n.id = 3 RETURN 100 AS q UNION ALL WITH n, o RETURN n.id * 10 + o AS q } "
        + "RETURN n.id AS id, collect(q) AS os");
    // per outer n the first CALL answers n.id and three 0s; for each of those rows the second answers 100 and n.id * 10 + o
    assertThat(rows.get(1L)).containsExactlyInAnyOrder(100L, 11L, 100L, 10L, 100L, 10L, 100L, 10L);
    assertThat(rows.get(2L)).containsExactlyInAnyOrder(100L, 22L, 100L, 20L, 100L, 20L, 100L, 20L);
    assertThat(rows.get(3L)).containsExactlyInAnyOrder(100L, 33L, 100L, 30L, 100L, 30L, 100L, 30L);
  }

  @Test
  void explicitScopeImportsIntoEveryBranch() {
    for (final String scope : new String[] { "(n)", "(*)" }) {
      final Map<Long, List<Long>> rows = collectPerRow("MATCH (n:U) CALL " + scope + " { RETURN n.id AS o "
          + "UNION ALL MATCH (m:U) WHERE m.id > n.id RETURN m.id AS o } RETURN n.id AS id, collect(o) AS os");
      assertThat(rows.get(1L)).as(scope).containsExactlyInAnyOrder(1L, 2L, 3L);
      assertThat(rows.get(2L)).as(scope).containsExactlyInAnyOrder(2L, 3L);
      assertThat(rows.get(3L)).as(scope).containsExactlyInAnyOrder(3L);
    }
  }

  @Test
  void countSubqueryUnionSeesOuterVariableInEveryBranch() {
    final Map<Long, Long> counts = new HashMap<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:U) RETURN n.id AS id, "
        + "COUNT { MATCH (m:U) WHERE m.id = n.id RETURN m UNION MATCH (m:U) WHERE m.id > n.id RETURN m } AS c")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        counts.put(((Number) row.getProperty("id")).longValue(), ((Number) row.getProperty("c")).longValue());
      }
    }
    assertThat(counts).containsEntry(1L, 3L).containsEntry(2L, 2L).containsEntry(3L, 1L);
  }

  @Test
  void writingBody() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "MATCH (n:U) CALL { WITH n CREATE (:W {id: n.id}) RETURN 0 AS o "
          + "UNION ALL MATCH (n:U) RETURN n.id AS o } RETURN count(*) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(12L);
      }
    });
    try (final ResultSet rs = database.query("opencypher", "MATCH (w:W) RETURN count(w) AS c")) {
      assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(3L);
    }
  }

  private Map<Long, List<Long>> collectPerRow(final String cypher) {
    final Map<Long, List<Long>> rows = new HashMap<>();
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final List<Long> os = new ArrayList<>();
        for (final Object o : row.<List<?>>getProperty("os"))
          os.add(((Number) o).longValue());
        rows.put(((Number) row.getProperty("id")).longValue(), os);
      }
    }
    return rows;
  }
}
