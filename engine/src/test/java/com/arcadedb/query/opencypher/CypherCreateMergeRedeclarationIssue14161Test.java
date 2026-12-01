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
 * Issue #14161: a {@code CREATE} or {@code MERGE} pattern that reused a variable bound by {@code WITH *}, a relationship or path variable,
 * the RETURN of a {@code CALL { }} subquery or a procedure {@code YIELD} ran and wrote a new node, relationship or path under the old name.
 * Neo4j 5.26 refuses every one of them ({@code Variable `x` already declared}); so does this, before anything is written.
 */
class CypherCreateMergeRedeclarationIssue14161Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})-[:R]->(:A {id: 2})"));
  }

  @Test
  void aNodeVariableCarriedByWithStarIsRefused() {
    assertRedeclared("MATCH (a:A {id: 1}) WITH * CREATE (a:Q) RETURN count(*) AS c", "a");
    assertRedeclared("MATCH (a:A {id: 1}) WITH * MERGE (a:Q) RETURN count(*) AS c", "a");
    assertRedeclared("MATCH (a:A {id: 1}) WITH * MERGE (a) RETURN count(*) AS c", "a");
    assertRedeclared("MATCH (a:A {id: 1}) WITH * WHERE a.id = 1 CREATE (a:Q) RETURN count(*) AS c", "a");
    assertRedeclared("MATCH (a:A {id: 1}) WITH * ORDER BY a.id CREATE (a:Q {z: 1}) RETURN count(*) AS c", "a");
    assertRedeclared("MATCH (a:A {id: 1}) WITH * LIMIT 1 CREATE (a {z: 1}) RETURN count(*) AS c", "a");
    assertRedeclared("UNWIND [1] AS x WITH * CREATE (x:Q) RETURN count(*) AS c", "x");
  }

  @Test
  void aRelationshipVariableIsRefused() {
    assertRedeclared("MATCH (a:A)-[r:R]->(b:A) CREATE (x)-[r:S]->(y) RETURN count(*) AS c", "r");
    assertRedeclared("MATCH (a:A)-[r:R]->(b:A) MERGE (a)-[r:R]->(b) RETURN count(*) AS c", "r");
    assertRedeclared("MATCH (a:A)-[r:R]->(b:A) WITH * CREATE (x)-[r:S]->(y) RETURN count(*) AS c", "r");
    assertRedeclared("CREATE (a)-[r:Z]->(b) CREATE (c)-[r:Z]->(d) RETURN count(*) AS c", "r");
    assertRedeclared("CREATE (a)-[r:Z]->(b), (c)-[r:Z]->(d) RETURN count(*) AS c", "r");
    assertRedeclared("CREATE (a)-[r:Z]->(b) MERGE (c)-[r:Z]->(d) RETURN count(*) AS c", "r");
    assertRedeclared("MATCH (a:A {id: 1}) MERGE (a)-[r:Z]->(b:Q) MERGE (c:A {id: 2})-[r:Z]->(d:Q) RETURN count(*) AS c", "r");
  }

  @Test
  void aPathVariableIsRefused() {
    assertRedeclared("MATCH p = (a:A)-->(b) CREATE p = (c)-[:Z]->(d) RETURN count(*) AS c", "p");
    assertRedeclared("MATCH p = (a:A)-->(b) MERGE p = (a)-[:R]->(b) RETURN count(*) AS c", "p");
    assertRedeclared("CREATE p = (a)-[:Z]->(b) CREATE p = (c)-[:Z]->(d) RETURN count(*) AS c", "p");
  }

  @Test
  void aVariableACallSubqueryExportsOrAProcedureYieldsIsRefused() {
    assertRedeclared("MATCH (a:A {id: 1}) CALL { MATCH (b:A {id: 2}) RETURN b } CREATE (b:Q) RETURN count(*) AS c", "b");
    assertRedeclared("MATCH (a:A {id: 1}) CALL (a) { RETURN 1 AS c } CREATE (c:Q) RETURN count(*) AS n", "c");
    assertRedeclared("MATCH (a:A {id: 1}) CALL { WITH a MATCH (a)-->(b) RETURN b } MERGE (b:Q) RETURN count(*) AS c", "b");
    assertRedeclared("CALL db.labels() YIELD label CREATE (label:Q) RETURN count(*) AS c", "label");
    assertRedeclared("CALL db.labels() YIELD label AS l CREATE (l:Q) RETURN count(*) AS c", "l");
    assertRedeclared("CALL db.labels() YIELD label MERGE (label:Q) RETURN count(*) AS c", "label");
  }

  @Test
  void aRefusedStatementWritesNothing() {
    assertRedeclared("MATCH (a:A)-[r:R]->(b:A) CREATE (x:Q)-[r:S]->(y:Q) RETURN count(*) AS c", "r");
    assertRedeclared("MATCH (a:A {id: 1}) WITH * CREATE (a:Q) RETURN count(*) AS c", "a");
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(2L);
    assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(1L);
  }

  @Test
  void aBoundNodeThatIsOnlyAnEndpointStillWorks() {
    assertThat(write("MATCH (a:A {id: 1}) WITH * MATCH (a)-->(b) CREATE (b)-[:X]->(c) RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(write("MATCH (a:A {id: 1}) WITH * CREATE (a)-[:Z]->(:Q) RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(write("MATCH (a:A {id: 1}) CALL { MATCH (b:A {id: 2}) RETURN b } CREATE (b)-[:X]->(:Q) RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(write("MATCH (a:A)-[r:R]->(b:A) CREATE (a)-[:S]->(b) RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(write("MATCH (a:A {id: 1}) MERGE (a)-[:K]->(b:Q) MERGE (b)-[:K]->(c:Q) MERGE (a)-[:L]->(c) RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(write("CREATE (a:Q), (a)-[:R]->(b:Q) RETURN count(*) AS c")).isEqualTo(1L);
  }

  @Test
  void aNewNameIsDeclaredOncePerClause() {
    assertThat(write("UNWIND [1] AS x WITH * CREATE (y:Q) RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(write("UNWIND [1, 2] AS i CREATE (a:Q {i: i}) CREATE (b:Q {i: i}) CREATE (a)-[:S]->(b) RETURN count(*) AS c")).isEqualTo(2L);
    assertThat(write("FOREACH (i IN [1, 2] | CREATE (x:Q {i: i})) FOREACH (i IN [1] | CREATE (x:Q {i: i})) RETURN 1 AS c")).isEqualTo(1L);
  }

  private void assertRedeclared(final String query, final String variable) {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }).isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableAlreadyBound").hasMessageContaining("'" + variable + "'");
  }

  private long write(final String query) {
    final long[] value = new long[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        value[0] = rs.next().<Number>getProperty("c").longValue();
      }
    });
    return value[0];
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
