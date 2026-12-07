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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13944: the variable of a variable-length relationship pattern in {@code shortestPath()} / {@code allShortestPaths()}
 * is the list of the relationships of the path found, in path order. It was left unbound (null). The expected answers were read
 * from a live Neo4j 5.26.33.
 */
class CypherShortestPathRelationshipVariableIssue13944Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", """
        CREATE (a:SPR {n: 'A'})-[:R {w: 1}]->(m:SPR {n: 'M'})-[:R {w: 2}]->(b:SPR {n: 'B'}),
               (a)-[:R {w: 9}]->(x:SPR {n: 'X'})-[:R {w: 8}]->(b)"""));
  }

  @Test
  void theVariableIsTheListOfTheRelationshipsOfTheShortestPath() {
    assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) RETURN size(r) AS v")).isEqualTo(2L);
    assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r*..5]->(b:SPR {n: 'B'})) RETURN size(r) AS v")).isEqualTo(2L);
    assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]-(b:SPR {n: 'B'})) RETURN size(r) AS v")).isEqualTo(2L);
  }

  @Test
  void theListIsInPathOrderAndHoldsTheRelationshipsOfThePath() {
    final Object weights = value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) RETURN [x IN r | toInteger(x.w)] AS v");
    assertThat(weights).isIn(List.of(1L, 2L), List.of(9L, 8L));
    assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) RETURN [x IN r | type(x)] AS v"))
        .isEqualTo(List.of("R", "R"));
    // the relationships of the list are those of the path
    assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) RETURN r = relationships(p) AS v"))
        .isEqualTo(true);
  }

  @Test
  void aLaterClauseAndAFilterSeeTheVariable() {
    assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) WHERE size(r) = 2 RETURN count(*) AS v"))
        .isEqualTo(1L);
    assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) WITH r WHERE size(r) = 3 RETURN count(*) AS v"))
        .isEqualTo(0L);
    // the WITH carries the list: a size that matches keeps the row, so the 0 above is not the answer of a lost variable
    assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) WITH r WHERE size(r) = 2 RETURN size(r) AS v"))
        .isEqualTo(2L);
  }

  @Test
  void everyPathOfAllShortestPathsBindsItsOwnList() {
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (a:SPR {n: 'A'}), (b:SPR {n: 'B'}) MATCH p = allShortestPaths((a)-[r:R*]->(b)) RETURN [x IN r | toInteger(x.w)] AS w ORDER BY w[0]")) {
      assertThat(rs.stream().map(row -> row.<List<Object>>getProperty("w")).toList())
          .containsExactly(List.of(1L, 2L), List.of(9L, 8L));
    }
  }

  /**
   * A WHERE conjunct that reads the relationship variable limits the search, as one on the path variable does (#13574): the shortest path
   * whose relationships pass, not the first shortest path tested afterwards.
   */
  @Test
  void aPredicateOnTheRelationshipVariableRestrictsTheSearch() {
    database.transaction(() -> database.command("opencypher", """
        MATCH (a:SPR {n: 'A'}), (b:SPR {n: 'B'}) CREATE (a)-[:R {w: 1}]->(:SPR {n: 'D1'})-[:R {w: 1}]->(:SPR {n: 'D2'})-[:R {w: 1}]->(b)"""));
    // the 2-hop paths through M and X carry w = 1/2 and 9/8, the new 3-hop path through D1 and D2 carries w = 1/1/1: all relationships
    // at w = 1 is only the 3-hop path, all of them below 5 is the 2-hop path through M
    assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) WHERE all(x IN r WHERE toInteger(x.w) = 1) "
        + "RETURN size(r) AS v")).isEqualTo(3L);
    assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) WHERE all(x IN r WHERE toInteger(x.w) < 5) "
        + "RETURN size(r) AS v")).isEqualTo(2L);
    // without a path variable
    assertThat(value("MATCH (a:SPR {n: 'A'}), (b:SPR {n: 'B'}) MATCH shortestPath((a)-[r:R*]->(b)) WHERE all(x IN r WHERE toInteger(x.w) = 1) "
        + "RETURN size(r) AS v")).isEqualTo(3L);
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (a:SPR {n: 'A'}), (b:SPR {n: 'B'}) MATCH p = allShortestPaths((a)-[r:R*]->(b)) WHERE all(x IN r WHERE toInteger(x.w) = 1) RETURN size(r) AS n")) {
      assertThat(rs.stream().map(row -> row.<Number>getProperty("n").longValue()).toList()).containsExactly(3L);
    }
  }

  /**
   * A relationship variable bound before cannot be declared again by shortestPath(): the step would replace the bound list with the
   * relationships of the path it found instead of being constrained by it. Neo4j refuses it with "Variable `r` already declared".
   */
  @Test
  void aRelationshipVariableBoundBeforeIsRefused() {
    assertThatThrownBy(() -> value("MATCH (a:SPR {n: 'A'})-[r:R*2]->(b:SPR {n: 'B'}) WITH a, b, r "
        + "MATCH p = shortestPath((a)-[r:R*]->(b)) RETURN size(r) AS v")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("VariableAlreadyBound").hasMessageContaining("'r'");
    assertThatThrownBy(() -> value("MATCH (a:SPR {n: 'A'})-[r:R*2]->(b:SPR {n: 'B'}) "
        + "MATCH p = allShortestPaths((a)-[r:R*]->(b)) RETURN size(r) AS v")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("VariableAlreadyBound");
    assertThatThrownBy(() -> value("MATCH (a:SPR {n: 'A'})-[r:R*2]->(b:SPR {n: 'B'}), "
        + "p = shortestPath((a)-[r:R*]->(b)) RETURN size(r) AS v")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("VariableAlreadyBound");
    // an OPTIONAL MATCH is refused too, not answered with a row of nulls for a clause that cannot match (issue #13867)
    assertThatThrownBy(() -> value("OPTIONAL MATCH (a:SPR {n: 'A'})-[r:R*2]->(b:SPR {n: 'B'}), "
        + "p = allShortestPaths((a)-[r:R*]->(b)) RETURN size(r) AS v")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("VariableAlreadyBound");
    // a name the WITH dropped is free again
    assertThat(value("MATCH (a:SPR {n: 'A'})-[r:R*2]->(b:SPR {n: 'B'}) WITH DISTINCT a, b "
        + "MATCH p = shortestPath((a)-[r:R*]->(b)) RETURN size(r) AS v")).isEqualTo(2L);
  }

  private Object value(final String query) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
      return rs.next().getProperty("v");
    }
  }
}
