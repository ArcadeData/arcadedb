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

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14169: a pattern predicate that names a bound relationship variable and is not answered by the one-hop edge walk (it has
 * more than one hop, or does not start at a bound node) failed with VariableTypeConflict when it was evaluated: it was run as a
 * text query that pins every outer variable with a node pattern. It now runs from the pattern itself, with the row as a seed, as
 * the EXISTS { } it stands for does. Expected answers are Neo4j 5.26's.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherPatternPredicateBoundRelationshipIssue14169Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:P {id: 1})-[:R {w: 1}]->(:P {id: 2})-[:R {w: 2}]->(:P {id: 3}), (:P {id: 4})"));
  }

  @Test
  void aPredicateStartingAtAnAnonymousNodeMatchesTheBoundRelationship() {
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r]->() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE NOT ()-[r]->() RETURN a.id AS v ORDER BY v")).isEmpty();
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()<-[r]-() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r]-() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r:R]->() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r:R {w: 1}]->() RETURN a.id AS v ORDER BY v")).containsExactly(1L);
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE (:P)-[r]->() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r]->(b) RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r]->() AND a.id = 1 RETURN a.id AS v ORDER BY v")).containsExactly(1L);
    // the relationship is the bound one: its other endpoint is not just any node
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE ()-[r]->(a) RETURN a.id AS v ORDER BY v")).isEmpty();
  }

  @Test
  void aMultiHopPredicateMatchesTheBoundRelationship() {
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE (a)-[r]->(b)-[]->(:P) RETURN a.id AS v ORDER BY v")).containsExactly(1L);
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WHERE NOT (a)-[r]->(b)-->() RETURN a.id AS v ORDER BY v")).containsExactly(2L);
  }

  @Test
  void theOtherPositionsOfAPatternPredicateMatchTheBoundRelationship() {
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (a:P)-[r:R]->(b:P) RETURN a.id AS id, CASE WHEN ()-[r]->() THEN 1 ELSE 0 END AS f ORDER BY id")) {
      assertThat(rs.stream().map(row -> List.of(row.<Number>getProperty("id").longValue(), row.<Number>getProperty("f").longValue())).toList())
          .containsExactly(List.of(1L, 1L), List.of(2L, 1L));
    }
    assertThat(ids("MATCH (a:P)-[r:R]->(b:P) WITH r, a WHERE ()-[r]->() RETURN a.id AS v ORDER BY v")).containsExactly(1L, 2L);
  }

  @Test
  void aPredicateOverNodesOnlyStillAnswersAsBefore() {
    assertThat(ids("MATCH (n:P) WHERE ()-[:R]->(n) RETURN n.id AS v ORDER BY v")).containsExactly(2L, 3L);
    assertThat(ids("MATCH (n:P) WHERE (n)-[:R]->()-[:R]->() RETURN n.id AS v ORDER BY v")).containsExactly(1L);
    assertThat(ids("MATCH (n:P) WHERE NOT ()-[:R]->(n) RETURN n.id AS v ORDER BY v")).containsExactly(1L, 4L);
    assertThat(ids("MATCH (n:P) WHERE ()-[:R {w: 2}]->(n) RETURN n.id AS v ORDER BY v")).containsExactly(3L);
  }

  private List<Long> ids(final String query) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
      return rs.stream().map(row -> row.<Number>getProperty("v").longValue()).toList();
    }
  }
}
