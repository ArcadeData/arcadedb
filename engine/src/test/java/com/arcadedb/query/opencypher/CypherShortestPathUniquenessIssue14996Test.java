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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14996: a named shortestPath() / allShortestPaths() path took part in relationship uniqueness against the hops
 * written after it in the same MATCH, so {@code MATCH p=shortestPath((x)-[*]->(y)), (x)-[r]->(y)} answered no row, while the
 * same clause with the path unnamed or written second answered one. A shortest path takes part in no relationship uniqueness
 * with the other patterns of its clause. Expected values are Neo4j 5.26's answers.
 */
class CypherShortestPathUniquenessIssue14996Test extends TestHelper {

  private static final String ENDS = "MATCH (x:N {id: 0}), (y:N {id: 1}) ";

  @Test
  void aHopAfterANamedShortestPathCanBindAnEdgeOfThePath() {
    oneEdge();
    assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l"))
        .containsExactly("1/1");
    assertThat(rows(ENDS + "MATCH p = allShortestPaths((x)-[*]->(y)), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l"))
        .containsExactly("1/1");
    assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y) WHERE length(p) = 1 "
        + "RETURN r.k AS k, length(p) AS l")).containsExactly("1/1");
    // A relationship variable written inside the shortest path does not bring its edges into the scope either
    assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[rs*]->(y)), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l"))
        .containsExactly("1/1");
    // Unchanged forms: the path unnamed, and the order swapped
    assertThat(rows(ENDS + "MATCH shortestPath((x)-[*]->(y)), (x)-[r]->(y) RETURN r.k AS k, 1 AS l")).containsExactly("1/1");
    assertThat(rows(ENDS + "MATCH (x)-[r]->(y), p = shortestPath((x)-[*]->(y)) RETURN r.k AS k, length(p) AS l"))
        .containsExactly("1/1");
  }

  @Test
  void optionalMatchKeepsTheRowAndStillNullsThePathWhenNothingMatches() {
    oneEdge();
    assertThat(rows(ENDS + "OPTIONAL MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l"))
        .containsExactly("1/1");
    assertThat(rows(ENDS + "OPTIONAL MATCH p = shortestPath((y)-[*]->(x)), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l"))
        .containsExactly("null/null");
  }

  @Test
  void thePathVariableStaysBoundForLaterClauses() {
    oneEdge();
    assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y) WITH p, r "
        + "MATCH ()-[s]->() WHERE s IN relationships(p) RETURN r.k AS k, s.k AS l")).containsExactly("1/1");
  }

  @Test
  void aMultiHopPatternAfterTheShortestPathCanWalkItsEdges() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:N {id: 0})-[:R {k: 1}]->(b:N {id: 1}), (b)-[:R {k: 2}]->(:N {id: 2})"));
    assertThat(rows("MATCH (x:N {id: 0}), (z:N {id: 2}) MATCH p = shortestPath((x)-[*]->(z)), (x)-[r]->(m)-[s]->(z) "
        + "RETURN r.k * 10 + s.k AS k, length(p) AS l")).containsExactly("12/2");
  }

  @Test
  void allShortestPathsOverParallelEdgesCombinesWithEveryEdge() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:N {id: 0})-[:R {k: 1}]->(b:N {id: 1}), (a)-[:R {k: 2}]->(b)"));
    assertThat(rows(ENDS + "MATCH p = allShortestPaths((x)-[*]->(y)), (x)-[r]->(y) "
        + "RETURN r.k AS k, relationships(p)[0].k AS l ORDER BY k, l")).containsExactly("1/1", "1/2", "2/1", "2/2");
  }

  /** The relationship list of an UNNAMED shortest path is kept out of the scope too: only the path variable used to be. */
  @Test
  void aHopAfterAnUnnamedShortestPathWithARelationshipVariableCanBindAnEdgeOfThePath() {
    oneEdge();
    assertThat(rows(ENDS + "MATCH shortestPath((x)-[rs*]->(y)), (x)-[r]->(y) RETURN r.k AS k, size(rs) AS l"))
        .containsExactly("1/1");
    assertThat(rows(ENDS + "MATCH p = allShortestPaths((x)-[rs*]->(y)), (x)-[r]->(y) RETURN r.k AS k, size(rs) AS l"))
        .containsExactly("1/1");
  }

  /** A later pattern's WHERE and inline map that read the path or its relationship list still see them bound. */
  @Test
  void aPredicateOfALaterPatternReadsTheShortestPath() {
    oneEdge();
    assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y) WHERE r.k = length(p) "
        + "RETURN r.k AS k, length(p) AS l")).containsExactly("1/1");
    assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[rs*]->(y)), (x)-[r {k: size(rs)}]->(y) "
        + "RETURN r.k AS k, length(p) AS l")).containsExactly("1/1");
    assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[rs*]->(y)), (x)-[r]->(y) WHERE r IN rs "
        + "RETURN r.k AS k, length(p) AS l")).containsExactly("1/1");
  }

  /** The relationship variable of a shortest path stays bound in its clause: a second shortest path cannot name it again. */
  @Test
  void aRelationshipVariableOfAShortestPathIsStillBoundInItsClause() {
    oneEdge();
    assertThatThrownBy(() -> rows(ENDS + "MATCH p = shortestPath((x)-[rs*]->(y)), q = shortestPath((x)-[rs*]->(y)) "
        + "RETURN 1 AS k, 1 AS l")).hasMessageContaining("VariableAlreadyBound");
  }

  /** The hops of the other patterns keep relationship uniqueness among themselves when the clause has a shortest path. */
  @Test
  void theOtherPatternsKeepRelationshipUniquenessAmongThemselves() {
    oneEdge();
    assertThat(rows(ENDS + "MATCH p = shortestPath((x)-[*]->(y)), (x)-[r]->(y), (x)-[s]->(y) RETURN r.k AS k, s.k AS l"))
        .isEmpty();
    assertThat(rows(ENDS + "MATCH (x)-[r]->(y), p = shortestPath((x)-[*]->(y)), (x)-[s]->(y) RETURN r.k AS k, s.k AS l"))
        .isEmpty();
  }

  /** An ordinary named path keeps relationship uniqueness with the other patterns of its clause, as on Neo4j. */
  @Test
  void anOrdinaryNamedPathKeepsRelationshipUniqueness() {
    oneEdge();
    assertThat(rows(ENDS + "MATCH p = (x)-[*]->(y), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l")).isEmpty();
    assertThat(rows(ENDS + "MATCH p = (x)-[:R]->(y), (x)-[r]->(y) RETURN r.k AS k, length(p) AS l")).isEmpty();
  }

  private void oneEdge() {
    database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 0})-[:R {k: 1}]->(:N {id: 1})"));
  }

  private List<String> rows(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getProperty("k") + "/" + row.getProperty("l"));
      }
    }
    return rows;
  }
}
