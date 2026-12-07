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

import java.util.ArrayList;
import java.util.List;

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
   * The labelled spelling, which the optimizer would otherwise be allowed to plan.
   */
  @Test
  void aLabelledRepeatedVariableAnswersNoRows() {
    assertThat(count("MATCH (a:RepeatedRel)-[r:RR]->(b:RepeatedRel), (c:RepeatedRel)-[r:RR]->(d:RepeatedRel) RETURN count(*) AS c"))
        .isZero();
  }

  /**
   * The variable-length spelling: the second [r*1..2] was not checked against the list the first one bound, and the
   * clause answered the whole cross product of the two patterns.
   */
  @Test
  void aVariableLengthVariableRepeatedInOneClauseAnswersNoRows() {
    assertThat(count("MATCH (a)-[r*1..2]->(b), (c)-[r*1..2]->(d) RETURN count(*) AS c")).isZero();
  }

  /**
   * The variable-length spelling with every node labelled, which the planner's optimizer gate let through to the
   * optimizer, so a check on the step path alone missed it.
   */
  @Test
  void aLabelledVariableLengthVariableRepeatedInOneClauseAnswersNoRows() {
    assertThat(count("""
        MATCH (a:RepeatedRel)-[r:RR*1..2]->(b:RepeatedRel), (c:RepeatedRel)-[r:RR*1..2]->(d:RepeatedRel)
        RETURN count(*) AS c""")).isZero();
  }

  /**
   * A variable-length repetition where only one occurrence allows zero hops: the other needs a relationship, so the
   * list cannot be empty, and a non-empty list cannot be in the row twice.
   */
  @Test
  void aVariableLengthRepetitionWithOneNonEmptyOccurrenceAnswersNoRows() {
    assertThat(count("MATCH (a)-[r*0..2]->(b), (c)-[r*1..2]->(d) RETURN count(*) AS c")).isZero();
  }

  /**
   * Under OPTIONAL MATCH the clause matches nothing, so each input row comes out once with the clause's variables null.
   */
  @Test
  void anOptionalMatchAnswersOneNullRowPerInputRow() {
    final List<Object[]> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", """
        MATCH (n:RepeatedRel)
        OPTIONAL MATCH (n)-[r]->(b), (c)-[r]->(d)
        RETURN n.nid AS nid, r AS r, b AS b, c AS c, d AS d ORDER BY nid""")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(new Object[] { row.getProperty("nid"), row.getProperty("r"), row.getProperty("b"), row.getProperty("c"),
            row.getProperty("d") });
      }
    }
    assertThat(rows).hasSize(3);
    for (int i = 0; i < rows.size(); i++) {
      assertThat(((Number) rows.get(i)[0]).intValue()).isEqualTo(i);
      assertThat(rows.get(i)[1]).isNull();
      assertThat(rows.get(i)[2]).isNull();
      assertThat(rows.get(i)[3]).isNull();
      assertThat(rows.get(i)[4]).isNull();
    }
  }

  /**
   * A leading OPTIONAL MATCH that cannot match answers one row of nulls.
   */
  @Test
  void aLeadingOptionalMatchAnswersOneRowOfNulls() {
    try (final ResultSet rs = database.query("opencypher", "OPTIONAL MATCH (a)-[r]->(b), (c)-[r]->(d) RETURN a AS a, r AS r")) {
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat((Object) row.getProperty("a")).isNull();
      assertThat((Object) row.getProperty("r")).isNull();
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /**
   * The clause answers no row, but a write before it still runs for every row it was handed.
   */
  @Test
  void aWriteBeforeTheClauseStillRunsForEveryRow() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", """
          UNWIND range(1, 3) AS i
          CREATE (m:RepeatedRelMarker {i: i})
          WITH m
          MATCH (a)-[r]->(b), (c)-[r]->(d)
          RETURN count(*) AS c""")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isZero();
      }
    });
    assertThat(count("MATCH (m:RepeatedRelMarker) RETURN count(m) AS c")).isEqualTo(3);
  }

  /**
   * The clause is planned to no row without building the scans of its patterns.
   */
  @Test
  void theClauseBuildsNoScan() {
    try (final ResultSet rs = database.query("opencypher",
        "PROFILE MATCH (a:RepeatedRel)-[r:RR]->(b:RepeatedRel), (c:RepeatedRel)-[r:RR]->(d:RepeatedRel) RETURN a")) {
      assertThat(rs.hasNext()).isFalse();
      final String plan = rs.getExecutionPlan().get().prettyPrint(0, 2);
      assertThat(plan).contains("NO MATCH");
      assertThat(plan).doesNotContain("MATCH NODE").doesNotContain("MATCH RELATIONSHIP");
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
