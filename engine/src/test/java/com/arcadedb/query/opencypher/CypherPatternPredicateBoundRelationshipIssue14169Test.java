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
 * Issue #14169: a pattern predicate that reuses a bound relationship variable and is multi-hop, or starts at an anonymous node, was
 * answered through a rewritten copy of its text that pins every outer variable with a node pattern, so it failed with
 * {@code VariableTypeConflict} (the relationship {@code r} "already defined as NODE"). Every expected answer is what Neo4j 5.26 returns.
 */
class CypherPatternPredicateBoundRelationshipIssue14169Test extends TestHelper {
  private static final String MATCH = "MATCH (a:P)-[r:R]->(b:P) ";

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:P {id: 1})-[:R {w: 1}]->(:P {id: 2})-[:R {w: 2}]->(:P {id: 3}), (:P {id: 4})"));
  }

  @Test
  void anAnonymousStartOverTheBoundRelationship() {
    assertThat(ids(MATCH + "WHERE ()-[r]->() RETURN a.id AS a ORDER BY a")).containsExactly("1", "2");
    assertThat(ids(MATCH + "WHERE ()-[r:R]->() RETURN a.id AS a ORDER BY a")).containsExactly("1", "2");
    assertThat(ids(MATCH + "WHERE ()-[r]-() RETURN a.id AS a ORDER BY a")).containsExactly("1", "2");
    assertThat(ids(MATCH + "WHERE ()<-[r]-() RETURN a.id AS a ORDER BY a")).containsExactly("1", "2");
    assertThat(ids(MATCH + "WHERE (:P)-[r]->() RETURN a.id AS a ORDER BY a")).containsExactly("1", "2");
    assertThat(ids(MATCH + "WHERE ()-[r]->(b) RETURN a.id AS a ORDER BY a")).containsExactly("1", "2");
    assertThat(ids(MATCH + "WHERE ()-[r:R {w: 1}]->() RETURN a.id AS a ORDER BY a")).containsExactly("1");
  }

  @Test
  void aNegatedPredicateAndOtherPositions() {
    assertThat(ids(MATCH + "WHERE NOT ()-[r]->() RETURN a.id AS a ORDER BY a")).isEmpty();
    assertThat(ids(MATCH + "WHERE ()-[r]->() AND a.id = 1 RETURN a.id AS a ORDER BY a")).containsExactly("1");
    assertThat(ids(MATCH + "WITH r, a WHERE ()-[r]->() RETURN a.id AS a ORDER BY a")).containsExactly("1", "2");
    assertThat(ids(MATCH + "RETURN a.id AS a, CASE WHEN ()-[r]->() THEN 1 ELSE 0 END AS f ORDER BY a")).containsExactly("1,1", "2,1");
  }

  @Test
  void aMultiHopPredicateThroughTheBoundRelationship() {
    assertThat(ids(MATCH + "WHERE (a)-[r]->(b)-[]->(:P) RETURN a.id AS a ORDER BY a")).containsExactly("1");
    assertThat(ids(MATCH + "WHERE ()-[r]->(b)-->() RETURN a.id AS a ORDER BY a")).containsExactly("1");
    assertThat(ids(MATCH + "WHERE NOT (a)-[r]->(b)-->() RETURN a.id AS a ORDER BY a")).containsExactly("2");
    assertThat(ids(MATCH + "WHERE (a)-[r]->(b)-->() RETURN count(*) AS c")).containsExactly("1");
  }

  @Test
  void theSpellingsThatAlreadyAnswered() {
    assertThat(ids(MATCH + "WHERE (a)-[r]->(b) RETURN a.id AS a ORDER BY a")).containsExactly("1", "2");
    assertThat(ids(MATCH + "WHERE (a)-[r]->() RETURN a.id AS a ORDER BY a")).containsExactly("1", "2");
    assertThat(ids(MATCH + "WHERE EXISTS { ()-[r]->() } RETURN a.id AS a ORDER BY a")).containsExactly("1", "2");
    assertThat(ids("MATCH (n:P) WHERE ()-[:R]->(n) RETURN n.id AS a ORDER BY a")).containsExactly("2", "3");
    assertThat(ids("MATCH (n:P) WHERE NOT ()-[:R]->(n) RETURN n.id AS a ORDER BY a")).containsExactly("1", "4");
  }

  private List<String> ids(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder sb = new StringBuilder();
        for (final String name : row.getPropertyNames()) {
          if (sb.length() > 0)
            sb.append(',');
          sb.append(String.valueOf((Object) row.getProperty(name)));
        }
        rows.add(sb.toString());
      }
    }
    return rows;
  }
}
