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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for issue #14161: a {@code CREATE} or {@code MERGE} pattern that declares again a variable which is already
 * bound was accepted, and wrote a new node, relationship or path under the old name, when the variable came from {@code WITH *},
 * from a relationship or a path variable, from the {@code RETURN} of a {@code CALL { }} subquery, from a procedure
 * {@code YIELD}, or from the import list of a {@code CALL (x) { }} subquery. Neo4j refuses all of them
 * ({@code Variable ... already declared}). A bound node that is only the endpoint of a relationship stays valid.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherCreateMergeBoundVariableIssue14161Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})-[:K]->(:P {id: 2})").close());
  }

  // Regression: #14161
  @Test
  void aNodeCarriedByWithStarCannotBeDeclaredAgain() {
    assertRefused("MATCH (a:P {id: 1}) WITH * CREATE (a:Q) RETURN count(*) AS c");
    assertRefused("MATCH (a:P {id: 1}) WITH * MERGE (a:Q) RETURN count(*) AS c");
    assertRefused("MATCH (a:P {id: 1}) WITH * MERGE (a) RETURN count(*) AS c");
    assertRefused("MATCH (a:P {id: 1}) WITH * WHERE a.id = 1 CREATE (a:Q) RETURN count(*) AS c");
    assertRefused("MATCH (a:P {id: 1}) WITH * ORDER BY a.id CREATE (a:Q) RETURN count(*) AS c");
    assertRefused("MATCH (a:P {id: 1}) WITH * LIMIT 1 CREATE (a:Q) RETURN count(*) AS c");
    // the variable of an UNWIND over literals is a value that is no graph element (#14193): refused as that kind conflict
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "UNWIND [1] AS x WITH * CREATE (x:Q) RETURN count(*) AS c").close()))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("VariableTypeConflict");
    assertRefused("UNWIND $list AS x WITH * CREATE (x:Q) RETURN count(*) AS c");
  }

  // Regression: #14161
  @Test
  void aBoundRelationshipVariableCannotBeDeclaredAgain() {
    assertRefused("MATCH (a)-[r:K]->(b) CREATE (x)-[r:S]->(y) RETURN count(*) AS c");
    assertRefused("MATCH (a)-[r:K]->(b) MERGE (a)-[r:K]->(b) RETURN count(*) AS c");
    assertRefused("MATCH (a)-[r:K]->(b) WITH * MERGE (a)-[r:K]->(b) RETURN count(*) AS c");
    assertRefused("CREATE (a)-[r:Z]->(b) CREATE (c)-[r:Z]->(d) RETURN count(*) AS c");
    assertRefused("CREATE (a)-[r:Z]->(b) MERGE (c)-[r:Z]->(d) RETURN count(*) AS c");
    assertRefused("MATCH (a:P {id: 1}) MERGE (a)-[r:Z]->(b:Q) MERGE (c:P {id: 2})-[r:Z]->(d:Q) RETURN count(*) AS c");
  }

  // Regression: #14161
  @Test
  void aBoundPathVariableCannotBeDeclaredAgain() {
    assertRefused("MATCH p = (a)-->(b) CREATE p = (c)-[:Z]->(d) RETURN count(*) AS c");
    assertRefused("MATCH p = (a)-->(b) MERGE p = (a)-[:K]->(b) RETURN count(*) AS c");
    assertRefused("CREATE p = (a)-[:Z]->(b) CREATE p = (c)-[:Z]->(d) RETURN count(*) AS c");
  }

  // Regression: #14161
  @Test
  void aNameExportedByACallSubqueryCannotBeDeclaredAgain() {
    assertRefused("MATCH (a:P {id: 1}) CALL { MATCH (b:P {id: 2}) RETURN b } CREATE (b:Q) RETURN count(*) AS c");
    assertRefused("MATCH (a:P {id: 1}) CALL (a) { RETURN 1 AS c } CREATE (c:Q) RETURN count(*) AS n");
    assertRefused("MATCH (a:P {id: 1}) CALL { WITH a MATCH (a)-->(b) RETURN b } MERGE (b:Q) RETURN count(*) AS c");
  }

  // Regression: #14161
  @Test
  void aNameYieldedByAProcedureCannotBeDeclaredAgain() {
    assertRefused("CALL db.labels() YIELD label CREATE (label:Q) RETURN count(*) AS c");
    assertRefused("CALL db.labels() YIELD label AS l CREATE (l:Q) RETURN count(*) AS c");
    assertRefused("CALL db.labels() YIELD label MERGE (label:Q) RETURN count(*) AS c");
  }

  // Regression: #14161
  @Test
  void aNameImportedByTheScopeClauseOfACallSubqueryCannotBeDeclaredAgainInItsBody() {
    assertRefused("MATCH (x:P) CALL (x) { CREATE (x:Q {v: 7}) } RETURN count(*) AS c");
    assertRefused("MATCH (x:P) CALL (x) { MERGE (x:Q {v: 7}) } RETURN count(*) AS c");
    assertRefused("MATCH (x:P) WITH x CALL (*) { MERGE (x {v: 7}) } RETURN count(*) AS c");
    assertRefused("MATCH (x:P) CALL (x) { MERGE (x:Q {v: 7})-[:R]->(y:Q {v: 8}) RETURN y } RETURN count(*) AS c");
  }

  // Regression: #14161
  @Test
  void aRefusedStatementWritesNothing() {
    final long nodes = count("MATCH (n) RETURN count(n) AS c");
    final long relationships = count("MATCH ()-[r]->() RETURN count(r) AS c");
    assertThat(nodes).isEqualTo(2);
    assertThat(relationships).isEqualTo(1);

    assertRefused("MATCH (a:P {id: 1}) WITH * CREATE (a:Q) RETURN count(*) AS c");
    assertRefused("MATCH (a)-[r:K]->(b) CREATE (x)-[r:S]->(y) RETURN count(*) AS c");
    assertRefused("MATCH p = (a)-->(b) CREATE p = (c)-[:Z]->(d) RETURN count(*) AS c");

    assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(nodes);
    assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(relationships);
  }

  // Regression: #14161
  @Test
  void aBoundNodeThatIsOnlyAnEndpointStaysValid() {
    assertThat(run("MATCH (a:P {id: 1}) WITH * MATCH (a)-->(b) CREATE (b)-[:X]->(c) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(run("MATCH (a:P {id: 1}) WITH * CREATE (a)-[:Z]->(:Q) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(run("MATCH (a:P {id: 1}) CREATE (a)-[:Z2]->(:Q) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(run("MATCH (a:P {id: 1}) MERGE (a)-[:Z3]->(:Q) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(run("MATCH (x:P {id: 1}) CALL (x) { MERGE (x)-[:R]->(:C) } RETURN count(*) AS c")).isEqualTo(1);
    assertThat(run("MATCH (x:P {id: 1}) CALL (x) { CREATE (x)-[:R]->(:C) } RETURN count(*) AS c")).isEqualTo(1);
    assertThat(run("MATCH (x:P {id: 1}) CALL (*) { MERGE (x)-[:R2]->(:C) } RETURN count(*) AS c")).isEqualTo(1);
  }

  // Regression: #14161
  @Test
  void aFreshNameStaysValid() {
    assertThat(run("UNWIND [1] AS x WITH * CREATE (y:Q) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(run("MATCH (a:P {id: 1}) WITH * CREATE (b:Q)-[r:Z]->(c:Q) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(run("CREATE (a)-[r:Z]->(b) CREATE (c)-[s:Z]->(d) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(run("MATCH (x:P {id: 1}) CALL (x) { MERGE (y:C {v: 9}) RETURN y } RETURN count(*) AS c")).isEqualTo(1);
    // a name a WITH dropped is free again
    assertThat(run("MATCH (a)-[r:K]->(b) WITH a, b CREATE (x)-[r:S]->(y) RETURN count(*) AS c")).isEqualTo(1);
    // the same name in two FOREACH bodies is two loops
    assertThat(run("MATCH (a:P {id: 1}) FOREACH (i IN [1] | CREATE (n:F {v: i})) FOREACH (i IN [2] | CREATE (n:F {v: i})) "
        + "RETURN count(*) AS c")).isEqualTo(1);
  }

  private void assertRefused(final String query) {
    assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", query).close()))
        .as(query)
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("VariableAlreadyBound");
  }

  private long run(final String query) {
    final long[] count = new long[1];
    database.transaction(() -> {
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        count[0] = ((Number) resultSet.next().getProperty("c")).longValue();
      }
    });
    return count[0];
  }

  private long count(final String query) {
    try (final ResultSet resultSet = database.query("opencypher", query)) {
      return ((Number) resultSet.next().getProperty("c")).longValue();
    }
  }
}
