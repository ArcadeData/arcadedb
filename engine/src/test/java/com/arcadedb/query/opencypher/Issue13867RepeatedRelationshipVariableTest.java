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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression for issue #13867: a MATCH clause that named the same relationship variable in two of its patterns
 * answered one row per edge, with the same edge bound to the variable in both patterns. Cypher's relationship
 * uniqueness says that a relationship must not occur more than once in a result, so the clause cannot match, and
 * Neo4j 5.26 answers it with no rows at all (with the RepeatedRelationshipReference notification).
 * <p>
 * The controls are the two spellings that are not a contradiction: the same variable in two MATCH clauses, and
 * two variables compared with a WHERE.
 *
 * @author shaunpatterson
 */
class Issue13867RepeatedRelationshipVariableTest extends TestHelper {
  @BeforeEach
  void createIssueGraph() {
    database.transaction(() -> database.command("opencypher", """
        CREATE (a:RepeatedRel {nid: 0}), (b:RepeatedRel {nid: 1}), (c:RepeatedRel {nid: 2}),
               (a)-[:RR {rid: 0}]->(b), (b)-[:RR {rid: 1}]->(c), (c)-[:RR {rid: 2}]->(a)"""));
  }

  /**
   * The failure the issue is about: the clause cannot match, so it answers no rows.
   */
  @Test
  void aRelationshipVariableRepeatedInOneClauseAnswersNoRows() {
    assertThat(count("MATCH (a)-[r]->(b), (c)-[r]->(d) RETURN count(*) AS c")).isZero();
  }

  /**
   * The same clause, with the rows it must not answer: no row carries an edge twice.
   */
  @Test
  void noRowCarriesTheSameEdgeTwice() {
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (a)-[r]->(b), (c)-[r]->(d) RETURN a.nid AS id, b.nid AS b, c.nid AS c, d.nid AS d, r.rid AS rid")) {
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /**
   * The control: the same variable in two MATCH clauses is two clauses, and both bind the edge once.
   */
  @Test
  void theVariableInTwoClausesAnswersItsRows() {
    assertThat(count("MATCH (a)-[r]->(b) MATCH (c)-[r]->(d) RETURN count(*) AS c")).isEqualTo(3);
  }

  /**
   * The control: two variables compared with a WHERE cannot be the same edge in one clause, and answer no rows.
   */
  @Test
  void twoVariablesComparedAnswerNoRows() {
    assertThat(count("MATCH (a)-[r]->(b), (c)-[r2]->(d) WHERE r = r2 RETURN count(*) AS c")).isZero();
  }

  private long count(final String cypher) {
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      final Result row = rs.next();
      return ((Number) row.getProperty("c")).longValue();
    }
  }
}
