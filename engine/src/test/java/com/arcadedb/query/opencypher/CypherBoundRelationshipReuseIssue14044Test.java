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

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14044: a relationship variable a MATCH binds and a later MATCH names again denotes the same relationship, so the second
 * pattern keeps only the rows whose relationship is the bound one, in the direction and with the endpoint labels it declares. The
 * cost-based optimizer planned the two MATCH clauses as two independent hops and the {@code ExpandInto} of the second one set the variable
 * again: rows came out twice and an edge in the wrong direction replaced the bound one. Every expectation is what Neo4j 5.26 answers.
 */
class CypherBoundRelationshipReuseIssue14044Test extends TestHelper {
  private static final String COST_BASED = "Using Cost-Based Query Optimizer";

  @Override
  protected void beginTest() {
    // two relationships between the same two nodes, one each way
    database.transaction(() -> database.command("opencypher", "CREATE (x:B {id: 1})-[:S {w: 1}]->(y:A {id: 2}), (y)-[:S {w: 2}]->(x)"));
  }

  @Test
  void aLabelOnTheBoundFarNodeDoesNotDuplicateTheRow() {
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r]->(y:A) RETURN r.w AS w")).containsExactly(1L);
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y) WHERE y:A RETURN r.w AS w")).containsExactly(1L);
    assertThat(weights("MATCH (x:B)-[r:S]-(y:A) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
    assertThat(weights("MATCH (y)-[r:S]-(x:B) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
  }

  @Test
  void theDirectionOfTheSecondPatternIsChecked() {
    assertThat(weights("MATCH (x:B)-[r]-(y) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)<-[r:S]-(y:A) RETURN r.w AS w")).containsExactly(2L);
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (y:A)<-[r:S]-(x) RETURN r.w AS w")).containsExactly(1L);
  }

  @Test
  void anUndirectedSecondPatternKeepsEachBoundRelationshipOnce() {
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]-(y:A) RETURN r.w AS w ORDER BY w")).containsExactly(1L, 2L);
  }

  @Test
  void anAggregateOverTheReusedRelationshipCountsEachMatchOnce() {
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) RETURN count(*) AS w")).containsExactly(1L);
  }

  @Test
  void aWriteAfterTheReusedRelationshipTouchesTheSelectedRelationshipOnce() {
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) SET r.seen = true RETURN count(*) AS w")).containsExactly(1L);
    assertThat(weights("MATCH ()-[r:S]->() WHERE r.seen = true RETURN r.w AS w")).containsExactly(1L);
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) DELETE r RETURN count(*) AS w")).containsExactly(1L);
    assertThat(weights("MATCH ()-[r:S]->() RETURN r.w AS w")).containsExactly(2L);
  }

  @Test
  void whereTheOptimizerDeclinedTheAnswerIsTheSame() {
    assertThat(weights("MATCH (x)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y) RETURN r.w AS w")).containsExactly(1L);
    assertThat(weights("MATCH (x:B)-[r:S]-(y) WITH x, r, y MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y {id: 2}) RETURN r.w AS w")).containsExactly(1L);
  }

  @Test
  void relationshipsThatAreNotReusedStayOnTheOptimizedPlanWithTheirAnswers() {
    // two different relationship variables: the second hop is a new relationship, not the bound one
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[q:S]->(y:A) RETURN r.w AS w ORDER BY w")).containsExactly(1L, 2L);
    assertThat(weights("MATCH (x:B)-[r:S]->(y:A) MATCH (y)-[q:S]->(x) RETURN q.w AS w")).containsExactly(2L);
    assertThat(weights("MATCH (x:B)-[r:S]->(y:A) MATCH (z:B)-[r2:S]->(w:A) RETURN count(*) AS w")).containsExactly(1L);
  }

  /**
   * The gate is as narrow as the defect: only a fixed-length relationship variable named by two hops leaves the cost-based plan, the
   * same statement with two different variables keeps it.
   */
  @Test
  void onlyTheReusedRelationshipVariableLeavesTheCostBasedPlan() {
    assertThat(planOf("EXPLAIN MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) RETURN r.w AS w")).doesNotContain(COST_BASED);
    assertThat(planOf("EXPLAIN MATCH (x:B)-[r:S]-(y) MATCH (x)-[q:S]->(y:A) RETURN r.w AS w")).contains(COST_BASED);
    assertThat(planOf("EXPLAIN MATCH (x:B)-[r:S]->(y:A) MATCH (y)-[q:S]->(x) RETURN q.w AS w")).contains(COST_BASED);
  }

  /**
   * The gate collects the hops of every pattern of every MATCH, so a variable repeated by the comma-separated patterns of one MATCH,
   * or by a third clause, leaves the cost-based plan too, and each bound relationship is answered once, in the direction asked.
   */
  @Test
  void aRepeatBetweenThePatternsOfOneMatchOrAcrossThreeClausesIsAnsweredOnce() {
    assertThat(weights("MATCH (x:B)-[r:S]-(y), (x)-[r:S]->(y:A) RETURN r.w AS w")).containsExactly(1L);
    assertThat(weights("MATCH (x:B)-[r:S]-(y), (x)<-[r:S]-(y:A) RETURN r.w AS w")).containsExactly(2L);
    assertThat(weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) MATCH (y)<-[r:S]-(x:B) RETURN r.w AS w")).containsExactly(1L);
    assertThat(planOf("EXPLAIN MATCH (x:B)-[r:S]-(y), (x)-[r:S]->(y:A) RETURN r.w AS w")).doesNotContain(COST_BASED);
    assertThat(planOf("EXPLAIN MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S]->(y:A) MATCH (y)<-[r:S]-(x:B) RETURN r.w AS w")).doesNotContain(COST_BASED);
  }

  /**
   * The planner gate counts only fixed-length hops. The shapes it does not count never reach a plan: like Neo4j, the semantic
   * validation refuses a variable that is a single relationship in one hop and a list in another, and a variable repeated inside one
   * pattern.
   */
  @Test
  void theShapesTheGateDoesNotCountAreRefusedBeforePlanning() {
    assertThatThrownBy(() -> weights("MATCH (x:B)-[r:S*1..1]->(y) MATCH (x)-[r:S]->(y:A) RETURN r AS w"))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableTypeConflict");
    assertThatThrownBy(() -> weights("MATCH (x:B)-[r:S]-(y) MATCH (x)-[r:S*1..1]->(y:A) RETURN r AS w"))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableTypeConflict");
    assertThatThrownBy(() -> weights("MATCH (x:B)-[r:S]->(y)-[r:S]->(z) RETURN r AS w"))
        .isInstanceOf(CommandParsingException.class).hasMessageContaining("RelationshipUniquenessViolation");
  }

  private String planOf(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private List<Object> weights(final String query) {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        final Object value = rs.next().getProperty("w");
        out.add(value instanceof Number number && !(value instanceof Double) && !(value instanceof Float) ? (Object) number.longValue() : value);
      }
    }
    return out;
  }
}
