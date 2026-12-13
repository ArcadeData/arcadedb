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

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14827: a {@code WHERE} conjunct on a {@code shortestPath()} /
 * {@code allShortestPaths()} path that reads the graph (an {@code EXISTS} or {@code COUNT} subquery, a pattern predicate, a pattern
 * comprehension) restricts the search in a read-only statement, as a graph-independent one does since #13574, instead of filtering
 * the one path the search found.
 * <p>
 * Graph: 0-A->1-A->2-A->3, 0-B->2, 1-B->0. The unconstrained shortest path from 0 to 3 is [0,2,3]; the shortest ones through
 * node 1 have length 3. Expected values are Neo4j 5.26's.
 */
class Issue14827ShortestPathGraphReadingPredicateTest extends TestHelper {
  private static final String SHORTEST = "MATCH (a:SpN {id:0}), (b:SpN {id:3}) MATCH p = shortestPath((a)-[*]-(b)) ";
  private static final String ALL      = "MATCH (a:SpN {id:0}), (b:SpN {id:3}) MATCH p = allShortestPaths((a)-[*]-(b)) ";
  private static final String RETURN   = " RETURN [x IN nodes(p) | x.id] AS ids";

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:SpN {id:0}), (:SpN {id:1}), (:SpN {id:2}), (:SpN {id:3})");
      database.command("opencypher", "MATCH (a:SpN {id:0}), (b:SpN {id:1}) CREATE (a)-[:A]->(b)");
      database.command("opencypher", "MATCH (a:SpN {id:1}), (b:SpN {id:2}) CREATE (a)-[:A]->(b)");
      database.command("opencypher", "MATCH (a:SpN {id:0}), (b:SpN {id:2}) CREATE (a)-[:B]->(b)");
      database.command("opencypher", "MATCH (a:SpN {id:2}), (b:SpN {id:3}) CREATE (a)-[:A]->(b)");
      database.command("opencypher", "MATCH (a:SpN {id:1}), (b:SpN {id:0}) CREATE (a)-[:B]->(b)");
    });
  }

  @Test
  void graphIndependentControl() {
    assertThat(idsOf(SHORTEST + "WHERE [x IN nodes(p) WHERE x.id = 1] <> []" + RETURN)).containsExactly(List.of(0, 1, 2, 3));
  }

  @Test
  void existsSubqueryRestrictsTheSearch() {
    assertThat(idsOf(SHORTEST + "WHERE EXISTS { MATCH (q:SpN {id:1}) WHERE q IN nodes(p) }" + RETURN))
        .containsExactly(List.of(0, 1, 2, 3));
  }

  @Test
  void countSubqueryReadingAnEndpointRestrictsTheSearch() {
    assertThat(idsOf(SHORTEST + "WHERE COUNT { MATCH (q)-[:B]->(a) WHERE q IN nodes(p) } > 0" + RETURN))
        .containsExactly(List.of(0, 1, 2, 3));
  }

  @Test
  void patternPredicateInsideAQuantifierRestrictsTheSearch() {
    assertThat(idsOf(SHORTEST + "WHERE any(q IN nodes(p) WHERE (q)-[:B]->(a))" + RETURN)).containsExactly(List.of(0, 1, 2, 3));
  }

  @Test
  void patternComprehensionRestrictsTheSearch() {
    assertThat(idsOf(SHORTEST + "WHERE size([(q)-[:B]->(a) WHERE q IN nodes(p) | q]) > 0" + RETURN))
        .containsExactly(List.of(0, 1, 2, 3));
  }

  @Test
  void allShortestPathsWithExistsAnswersEveryPassingPathOfTheFirstLength() {
    // Length 3 through node 1: 0-1-2-3 over the A edge, and 0-1-2-3 again where 0-1 is walked over the B edge 1->0
    final List<List<Integer>> rows = idsOf(ALL + "WHERE EXISTS { MATCH (q:SpN {id:1}) WHERE q IN nodes(p) }" + RETURN);
    assertThat(rows).hasSize(2);
    assertThat(rows).allMatch(ids -> ids.equals(List.of(0, 1, 2, 3)));
  }

  @Test
  void subqueryThatHoldsOnTheShortestPathKeepsIt() {
    assertThat(idsOf(SHORTEST + "WHERE EXISTS { MATCH (q:SpN {id:2}) WHERE q IN nodes(p) }" + RETURN))
        .containsExactly(List.of(0, 2, 3));
  }

  @Test
  void subqueryThatRejectsEveryPathAnswersNoRow() {
    assertThat(idsOf(SHORTEST + "WHERE EXISTS { MATCH (q:SpN {id:99}) WHERE q IN nodes(p) }" + RETURN)).isEmpty();
  }

  @Test
  void subqueryReadingAVariableTheClauseBindsAfterTheSearchStillWorks() {
    // c is bound by the pattern after the shortestPath() one, so the conjunct is decided after the search, on the shortest path
    final String query = """
        MATCH (a:SpN {id:0}), (b:SpN {id:3})
        MATCH p = shortestPath((a)-[*]-(b)), (c:SpN {id:2})
        WHERE EXISTS { MATCH (c) WHERE c IN nodes(p) }
        RETURN [x IN nodes(p) | x.id] AS ids""";
    assertThat(idsOf(query)).containsExactly(List.of(0, 2, 3));
  }

  @Test
  void subqueryLocalNameThatALaterClauseAlsoBindsStillRestrictsTheSearch() {
    // x is local to the EXISTS body: the x the MATCH after the WITH binds is not in scope of this WHERE
    final String query = """
        MATCH (a:SpN {id:0}), (b:SpN {id:3})
        MATCH p = shortestPath((a)-[*]-(b))
        WHERE EXISTS { MATCH (x:SpN {id:1}) WHERE x IN nodes(p) }
        WITH p
        MATCH (x:SpN {id:0})
        RETURN [n IN nodes(p) | n.id] AS ids""";
    assertThat(idsOf(query)).containsExactly(List.of(0, 1, 2, 3));
  }

  private List<List<Integer>> idsOf(final String query) {
    final List<List<Integer>> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final List<Integer> ids = new ArrayList<>();
        for (final Object id : row.<List<?>>getProperty("ids"))
          ids.add(((Number) id).intValue());
        rows.add(ids);
      }
    }
    return rows;
  }
}
