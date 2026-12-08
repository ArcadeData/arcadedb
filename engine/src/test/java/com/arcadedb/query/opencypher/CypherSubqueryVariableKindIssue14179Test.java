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

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14179: a variable the enclosing query binds as a node, a relationship, a variable-length relationship or a path, and that an
 * EXISTS / COUNT / COLLECT body, a pattern predicate or a pattern comprehension then writes as another kind, was accepted and answered
 * as if it were a fresh variable (0, false, no row). Such a body sees the outer row, so the name is the outer variable there and
 * Neo4j refuses the statement with a type mismatch.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherSubqueryVariableKindIssue14179Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})-[:R {w: 1}]->(:P {id: 2}), (:P {id: 3})"));
  }

  @Test
  void aNodeUsedAsARelationshipInsideABodyIsRefused() {
    refused("MATCH (n:P) WHERE EXISTS { MATCH ()-[n]->() } RETURN count(*) AS c");
    refused("MATCH (n:P) RETURN COUNT { MATCH ()-[n]->() } AS c");
    refused("MATCH (n:P) RETURN COLLECT { MATCH ()-[n]->() RETURN 1 } AS c");
  }

  @Test
  void aRelationshipUsedAsANodeInsideABodyIsRefused() {
    refused("MATCH (a:P)-[r:R]->(b:P) WHERE EXISTS { MATCH (r)-[:R]->() } RETURN count(*) AS c");
    refused("MATCH (a:P)-[r:R]->(b:P) RETURN COUNT { MATCH (r)-->() } AS c");
  }

  @Test
  void aPathUsedAsANodeOrARelationshipIsRefused() {
    refused("MATCH x = (a:P)-[:R]->(b:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c");
    refused("MATCH x = (a:P)-[:R]->(b:P) WHERE EXISTS { MATCH ()-[x]->() } RETURN count(*) AS c");
    refused("MATCH x = (a:P)-[:R]->(b:P) RETURN COUNT { MATCH (x)-->() } AS c");
    refused("MATCH x = (a:P)-[:R]->(b:P) WHERE ()-[x:R]->() RETURN count(*) AS c");
    refused("MATCH x = (a:P)-[:R]->(b:P) WHERE (x)-[:R]->() RETURN count(*) AS c");
    refused("MATCH x = (a:P)-[:R]->(b:P) RETURN [()-[x:R]->() | 1] AS c");
    refused("MATCH x = (a:P)-[:R]->(b:P) RETURN [(x)-[:R]->() | 1] AS c");
  }

  @Test
  void aVariableLengthRelationshipUsedAsANodeInsideABodyIsRefused() {
    refused("MATCH (a:P)-[x:R*1..2]->(b:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c");
    refused("MATCH (a:P)-[x:R*1..2]->(b:P) RETURN COUNT { MATCH (x)-->() } AS c");
  }

  @Test
  void theSameKindStillCorrelates() {
    assertThat(count("MATCH (n:P) WHERE EXISTS { MATCH (n)-[:R]->() } RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(count("MATCH (a:P)-[r:R]->(b:P) WHERE EXISTS { MATCH ()-[r]->() } RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(count("MATCH (a:P)-[r:R]->(b:P) RETURN COUNT { MATCH ()-[r]->() } AS c")).isEqualTo(1L);
    // a name the body declares and the outer query does not bind is the body's own
    assertThat(count("MATCH (n:P) WHERE EXISTS { MATCH ()-[m]->() } RETURN count(*) AS c")).isEqualTo(3L);
    // a CALL { } body imports nothing it does not name: reusing an outer name there declares a new variable
    assertThat(count("MATCH (n:P) CALL { MATCH ()-[n]->() RETURN count(*) AS k } RETURN sum(k) AS c")).isEqualTo(3L);
  }

  @Test
  void aBodyInsideALocalBindingSeesTheKindOfThatBinding() {
    // the iterator shadows the outer value of the same name
    assertThat(count("MATCH (n:P) WITH n, 1 AS x WITH [x IN [n] | EXISTS { WITH x MATCH (x)-[:R]->() RETURN 1 AS one }] AS flags "
        + "UNWIND flags AS f WITH f WHERE f RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(count("WITH 1 AS x MATCH (n:P) WHERE any(x IN [n] WHERE EXISTS { WITH x MATCH (x)-[:R]->() RETURN 1 AS one }) "
        + "RETURN count(*) AS c")).isEqualTo(1L);
    // inside its own inline predicate a variable-length relationship is one relationship
    assertThat(count("MATCH ()-[r:R* WHERE EXISTS { WITH r MATCH ()-[r]->() RETURN 1 AS one }]->() WITH 1 AS k RETURN count(*) AS c"))
        .isEqualTo(1L);
  }

  private void refused(final String query) {
    assertThatThrownBy(() -> count(query)).isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableTypeConflict");
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
      final Object value = rs.next().getProperty("c");
      return value instanceof Number number ? number.longValue() : -1L;
    }
  }
}
