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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13982: {@code CREATE} and {@code MERGE} of a relationship with a dynamic type, {@code (a)-[r:$($t)]->(b)}, create it with the
 * type the expression gives for the row. They were refused as a relationship without a type. The expected answers were read from a live
 * Neo4j 5.26.33.
 */
class CypherDynamicRelationshipTypeWriteIssue13982Test extends TestHelper {
  @Test
  void createUsesTheTypeOfTheParameter() {
    assertThat(column("CREATE (a:DRT {n: 1})-[r:$($t)]->(b:DRT {n: 2}) RETURN type(r) AS v", Map.of("t", "DYNT"))).containsExactly("DYNT");
    assertThat(column("MATCH (:DRT)-[r:DYNT]->(:DRT) RETURN type(r) AS v", Map.of())).containsExactly("DYNT");
    assertThat(column("MATCH (:DRT)-[r:$($t)]->(:DRT) RETURN type(r) AS v", Map.of("t", "DYNT"))).containsExactly("DYNT");
  }

  @Test
  void createDecidesTheTypePerRow() {
    database.command("opencypher", "CREATE (:DRT {n: 1}), (:DRT {n: 2})").close();
    assertThat(column("UNWIND ['DYNV', 'DYNW'] AS t MATCH (a:DRT {n: 1}), (b:DRT {n: 2}) CREATE (a)-[r:$(t)]->(b) RETURN type(r) AS v ORDER BY v", Map.of()))
        .containsExactly("DYNV", "DYNW");
    assertThat(column("MATCH (:DRT)-[r]->(:DRT) RETURN type(r) AS v ORDER BY v", Map.of())).containsExactly("DYNV", "DYNW");
  }

  @Test
  void createTakesAnExpressionAndKeepsTheOtherPartsOfThePattern() {
    database.command("opencypher", "CREATE (:DRT {n: 1}), (:DRT {n: 2})").close();
    assertThat(column("MATCH (a:DRT {n: 1}), (b:DRT {n: 2}) CREATE (a)<-[r:$('DYN' + 'X') {w: 7}]-(b) RETURN type(r) + ':' + toString(r.w) + ':' + toString(startNode(r).n) AS v", Map.of()))
        .containsExactly("DYNX:7:2");
  }

  @Test
  void mergeFindsOrCreatesTheRelationshipOfTheDynamicType() {
    database.command("opencypher", "CREATE (:DRT {n: 1}), (:DRT {n: 2})").close();
    final String merge = "MATCH (a:DRT {n: 1}), (b:DRT {n: 2}) MERGE (a)-[r:$($t)]->(b) RETURN type(r) AS v";
    assertThat(column(merge, Map.of("t", "DYNT"))).containsExactly("DYNT");
    assertThat(column(merge, Map.of("t", "DYNT"))).containsExactly("DYNT");
    assertThat(column(merge, Map.of("t", "DYNU"))).containsExactly("DYNU");
    assertThat(column("MATCH (:DRT)-[r]->(:DRT) RETURN count(r) AS v", Map.of())).containsExactly(2L);
  }

  @Test
  void aValueThatIsNotOneStringFailsTheStatement() {
    database.command("opencypher", "CREATE (:DRT {n: 1}), (:DRT {n: 2})").close();
    final String create = "MATCH (a:DRT {n: 1}), (b:DRT {n: 2}) CREATE (a)-[r:$($t)]->(b) RETURN type(r) AS v";
    for (final Object bad : new Object[] { 5, List.of("A", "B"), List.of(), "" })
      assertThatThrownBy(() -> column(create, Map.of("t", bad))).as(String.valueOf(bad)).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> column(create, java.util.Collections.singletonMap("t", null))).isInstanceOf(RuntimeException.class);
    assertThat(column("MATCH (:DRT)-[r]->(:DRT) RETURN count(r) AS v", Map.of())).containsExactly(0L);
  }

  @Test
  void anEdgeTypeThatAlreadyExistsKeepsWorkingWhateverItsName() {
    database.getSchema().createEdgeType("DR~T");
    database.command("opencypher", "CREATE (:DRT {n: 1}), (:DRT {n: 2})").close();
    assertThat(column("MATCH (a:DRT {n: 1}), (b:DRT {n: 2}) CREATE (a)-[r:$($t)]->(b) RETURN type(r) AS v", Map.of("t", "DR~T"))).containsExactly("DR~T");
    // a name that would create a new type with the separator is still refused
    assertThatThrownBy(() -> column("MATCH (a:DRT {n: 1}), (b:DRT {n: 2}) CREATE (a)-[r:$($t)]->(b) RETURN type(r) AS v", Map.of("t", "NEW~T"))).hasMessageContaining("cannot contain");
  }

  @Test
  void anUndefinedVariableOrUnknownFunctionInAWriteClauseIsRefusedBeforeItRuns() {
    for (final String query : new String[] { "CREATE ()-[:$(coalesce('DR1', missing))]->()", "MERGE (a:DRT)-[:$(coalesce('DR1', missing))]->(b:DRT)",
        "CREATE ()-[:$(nofunction('DR1'))]->()", "MERGE (n:DRT {p: coalesce(1, missing)})", "MERGE (a:DRT)-[:DRR {w: coalesce(1, missing)}]->(b:DRT)",
        "CREATE (n:$(coalesce('DRT', missing)))", "MERGE (n:$(coalesce('DRT', missing)))", "CREATE (n) SET n:$(coalesce('DRT', missing))" })
      assertThatThrownBy(() -> column(query, Map.of())).as(query).isInstanceOf(RuntimeException.class);
    assertThat(column("MATCH (n) RETURN count(n) AS v", Map.of())).containsExactly(0L);
    // a MERGE property may read a variable of the same pattern, which Neo4j accepts (deprecated)
    assertThat(column("MERGE (a:DRT {x: 1})-[:DRR]->(b:DRT {y: a.x}) RETURN b.y AS v", Map.of()).getFirst()).hasToString("1");
  }

  private List<Object> column(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.command("opencypher", query, params)) {
      return rs.stream().map(row -> row.<Object>getProperty("v")).toList();
    }
  }
}
