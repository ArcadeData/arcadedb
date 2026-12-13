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
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15432: a conjunct of the WHERE that is never true - the literal {@code false}, a {@code null}, a comparison of
 * literals that fails - was kept as a filter above the whole join of two independent MATCH clauses, and the filter pulled
 * the Cartesian product to its end before it could answer the empty result: every row of every scan was read, and the
 * subquery expressions of the other MATCH were evaluated once per candidate row.
 * <p>
 * The work is asserted, not only the empty answer: {@code readRecord} of the database statistics counts the records the
 * query read, and a statement that cannot match must read none. The statements that look like it but can match are
 * checked to still answer their rows.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherConstantFalsePredicateIssue15432Test extends TestHelper {
  private static final int SESSIONS  = 120;
  private static final int RESOURCES = 40;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      final VertexType session = database.getSchema().createVertexType("Session");
      session.createProperty("state", Type.INTEGER);
      session.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "state");
      database.getSchema().createVertexType("Resource");
      database.getSchema().createEdgeType("CONNECTS");
      database.getSchema().createEdgeType("BELONGS");

      final List<MutableVertex> resources = new ArrayList<>();
      for (int i = 0; i < RESOURCES; i++)
        resources.add(database.newVertex("Resource").set("id", i).save());

      for (int i = 0; i < SESSIONS; i++) {
        final MutableVertex s = database.newVertex("Session").set("id", i).set("state", i % 10).save();
        s.newEdge("CONNECTS", resources.get(i % RESOURCES)).save();
        resources.get(i % RESOURCES).newEdge("BELONGS", s).save();
      }
    });
  }

  /** The two independent MATCH clauses of the report, the second one carrying nested EXISTS and COUNT subqueries. */
  private static final String EXPENSIVE_SECOND_MATCH = """
      MATCH (w:Session)
      WHERE EXISTS {
        MATCH (w:Session)-[:CONNECTS]->(e1:Resource)
        WHERE EXISTS {
          MATCH (w:Session)-[:CONNECTS]->(e2:Resource)-[:BELONGS]->(e3:Session)
          WHERE (COUNT { MATCH (e3:Session) WHERE (e3.id = -1) } = 0)
        }
      }
      RETURN 0 AS c""";

  @Test
  void twoMatchesWithFalseReadNothing() {
    assertReadsNothing("MATCH (a:Session) WHERE false MATCH (w:Session) WHERE (w.state < 5) RETURN 0 AS c");
  }

  @Test
  void twoMatchesWithFalseDoNotEvaluateTheSubqueriesOfTheOtherMatch() {
    assertReadsNothing("MATCH (a:Session) WHERE false\n" + EXPENSIVE_SECOND_MATCH);
  }

  @Test
  void falseWrittenInTheSecondMatchReadsNothing() {
    assertReadsNothing("MATCH (a:Session) MATCH (w:Session) WHERE false RETURN 0 AS c");
  }

  @Test
  void singleMatchWithFalseReadsNothing() {
    assertReadsNothing("MATCH (a:Session) WHERE false RETURN a");
  }

  @Test
  void falseAmongOtherConjunctsReadsNothing() {
    assertReadsNothing("MATCH (a:Session) WHERE a.state > 1 AND false MATCH (w:Session) RETURN 0 AS c");
    assertReadsNothing("MATCH (a:Session) WHERE false AND a.state > 1 MATCH (w:Session) RETURN 0 AS c");
  }

  @Test
  void relationshipPatternWithFalseReadsNothing() {
    assertReadsNothing("MATCH (a:Session)-[:CONNECTS]->(r:Resource) WHERE false RETURN a");
    assertReadsNothing("MATCH (a:Session)-[:CONNECTS]->(r:Resource) MATCH (w:Session) WHERE false RETURN 0 AS c");
  }

  @Test
  void literalsThatAreNeverTrueReadNothing() {
    assertReadsNothing("MATCH (a:Session) WHERE null MATCH (w:Session) RETURN 0 AS c");
    assertReadsNothing("MATCH (a:Session) WHERE 1 = 2 MATCH (w:Session) RETURN 0 AS c");
    assertReadsNothing("MATCH (a:Session) WHERE NOT true MATCH (w:Session) RETURN 0 AS c");
    assertReadsNothing("MATCH (a:Session) WHERE 1 < 0 OR 2 < 1 MATCH (w:Session) RETURN 0 AS c");
    assertReadsNothing("MATCH (a:Session) WHERE toLower('A') = 'b' MATCH (w:Session) RETURN 0 AS c");
  }

  @Test
  void parameterThatIsFalseReadsNothingAndTheSamePlanAnswersTheTrueOne() {
    final String query = "MATCH (a:Session) WHERE $on MATCH (w:Session) WHERE w.id < 3 RETURN count(*) AS c";

    final long before = readRecords();
    assertThat(count(query, Map.of("on", false))).isZero();
    assertThat(readRecords() - before).as("records read for a parameter that is false").isZero();

    // The plan is cached by the text of the statement: the next value of the parameter must be answered on its own
    assertThat(count(query, Map.of("on", true))).isEqualTo((long) SESSIONS * 3);
    assertThat(count(query, Map.of("on", false))).isZero();
    assertThat(count(query, Map.of("on", true))).isEqualTo((long) SESSIONS * 3);
  }

  @Test
  void aParameterThatIsNotABooleanIsDecidedAsItIsForEveryRow() {
    // The predicate that reads no row takes the truth rule of the one that does: a text or a number is a type error, a list is true
    // when it holds an item, so deciding it once changes neither the error nor the answer
    for (final Object value : new Object[] { "a", 1 }) {
      assertThatThrownBy(() -> count("MATCH (a:Session) WHERE $p MATCH (w:Session) RETURN count(*) AS c", Map.of("p", value)))
          .as("row independent, " + value).isInstanceOf(TypeMismatchException.class).hasMessageContaining("expected Boolean");
      assertThatThrownBy(() -> count("MATCH (a:Session) WHERE $p AND a.id >= 0 MATCH (w:Session) RETURN count(*) AS c", Map.of("p", value)))
          .as("row dependent, " + value).isInstanceOf(TypeMismatchException.class).hasMessageContaining("expected Boolean");
    }
    assertThat(count("MATCH (a:Session) WHERE $p MATCH (w:Session) RETURN count(*) AS c", Map.of("p", List.of(1))))
        .isEqualTo((long) SESSIONS * SESSIONS);
    assertThat(count("MATCH (a:Session) WHERE $p MATCH (w:Session) RETURN count(*) AS c", Map.of("p", List.of()))).isZero();

    // An input with no row never evaluates it, so it does not raise
    database.getSchema().createVertexType("Nobody");
    assertThat(count("MATCH (a:Nobody) WHERE $p MATCH (w:Session) RETURN count(*) AS c", Map.of("p", "a"))).isZero();
  }

  @Test
  void aggregationOverAnEmptyMatchStillAnswersItsRow() {
    final String query = "MATCH (a:Session) WHERE false MATCH (w:Session) RETURN count(*) AS c, collect(w.id) AS ids";
    final long before = readRecords();
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("c")).longValue()).isZero();
      assertThat((List<?>) row.getProperty("ids")).isEmpty();
      assertThat(rs.hasNext()).isFalse();
    }
    assertThat(readRecords() - before).isZero();
  }

  @Test
  void countOverASingleEmptyMatchAnswersZero() {
    final long before = readRecords();
    assertThat(count("MATCH (a:Session) WHERE false RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (a:Session) WHERE false RETURN count(a) AS c")).isZero();
    assertThat(count("MATCH (a:Session)-[:CONNECTS]->(r:Resource) WHERE false RETURN count(*) AS c")).isZero();
    assertThat(readRecords() - before).isZero();
  }

  @Test
  void writeAfterAnEmptyMatchWritesNothing() {
    final long vertices = count("MATCH (n) RETURN count(n) AS c");
    database.command("opencypher", "MATCH (a:Session) WHERE false MATCH (w:Session) CREATE (:Marker {id: w.id})");
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(vertices);
  }

  @Test
  void optionalMatchWithFalseStillAnswersOneRowOfNulls() {
    final long before = readRecords();
    try (final ResultSet rs = database.query("opencypher", "OPTIONAL MATCH (a:Session) WHERE false RETURN a")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat((Object) rs.next().getProperty("a")).isNull();
      assertThat(rs.hasNext()).isFalse();
    }
    assertThat(readRecords() - before).isZero();

    try (final ResultSet rs = database.query("opencypher", "UNWIND [1, 2] AS i OPTIONAL MATCH (a:Session) WHERE 1 = 2 RETURN i, a")) {
      for (int i = 1; i <= 2; i++) {
        final Result row = rs.next();
        assertThat(row.<Number>getProperty("i").intValue()).isEqualTo(i);
        assertThat((Object) row.getProperty("a")).isNull();
      }
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** The statements the cost-based planner declines are planned by the steps of the ordinary pipeline, which read nothing either. */
  @Test
  void statementsOfTheOrdinaryPipelineReadNothing() {
    // an unlabelled node is scanned across every vertex type
    assertReadsNothing("MATCH (a) WHERE false RETURN a");
    assertReadsNothing("MATCH (a) WHERE a.id = 1 AND false RETURN a");
    // a clause after another one that is not a MATCH
    assertReadsNothing("UNWIND range(1, 50) AS i MATCH (a:Session) WHERE false RETURN i");
    assertReadsNothing("WITH 1 AS one MATCH (a:Session)-[:CONNECTS]->(r:Resource) WHERE 1 > 2 RETURN one");
  }

  @Test
  void aClauseBeforeTheEmptyMatchStillRunsOnEveryRow() {
    // The CREATE runs once per row it hands on, whether or not the MATCH after it answers: the input is read to its end
    database.command("opencypher", "UNWIND [1, 2, 3] AS i CREATE (:Marker {i: i}) WITH i MATCH (a:Session) WHERE false RETURN a");
    assertThat(count("MATCH (m:Marker) RETURN count(m) AS c")).isEqualTo(3);
  }

  @Test
  void aFalseWhereOfALaterClauseDoesNotHideTheRowsOfTheEarlierOnes() {
    // The WHERE of a WITH belongs to the WITH: the MATCH before it still matches, and its rows are filtered there
    assertThat(count("MATCH (a:Session) WITH a WHERE false RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (a:Session) WITH a WHERE a.id < 4 RETURN count(*) AS c")).isEqualTo(4);
  }

  @Test
  void predicatesThatCanHoldStillAnswerTheirRows() {
    assertThat(count("MATCH (a:Session) WHERE true RETURN count(*) AS c")).isEqualTo(SESSIONS);
    assertThat(count("MATCH (a:Session) WHERE true MATCH (w:Session) WHERE w.id < 2 RETURN count(*) AS c"))
        .isEqualTo((long) SESSIONS * 2);
    assertThat(count("MATCH (a:Session) WHERE false OR a.state = 3 RETURN count(*) AS c")).isEqualTo(SESSIONS / 10);
    assertThat(count("MATCH (a:Session) WHERE a.state < 5 AND true MATCH (w:Session) WHERE w.id < 2 RETURN count(*) AS c"))
        .isEqualTo((long) SESSIONS / 2 * 2);
    // Not constant: evaluated for every row, and true for all of them
    assertThat(count("MATCH (a:Session) WHERE rand() < 2 RETURN count(*) AS c")).isEqualTo(SESSIONS);
    assertThat(count("MATCH (a:Session) WHERE a.id = 5 AND 1 = 1 RETURN count(*) AS c")).isEqualTo(1);
  }

  @Test
  void anExpressionThatRaisesIsNotFoldedAway() {
    // 1 / 0 raises when it is evaluated: a type with no row never evaluates it, so the statement must keep answering
    database.getSchema().createVertexType("Nobody");
    assertThat(count("MATCH (a:Nobody) WHERE 1 / 0 = 1 RETURN count(*) AS c")).isZero();
  }

  @Test
  void anUnknownLabelWithFalseAnswersEmptyAsItDoesWithoutTheConstant() {
    // A label the schema does not have matches nothing, with or without the constant: the plan neither raises nor invents a type
    assertThat(count("MATCH (a:NoSuchLabel) RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (a:NoSuchLabel) WHERE false RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (a:NoSuchLabel) WHERE false MATCH (w:Session) RETURN count(*) AS c")).isZero();
    assertThat(count("UNWIND [1, 2] AS i MATCH (a:NoSuchLabel) WHERE 1 = 2 RETURN count(*) AS c")).isZero();
  }

  @Test
  void explainShowsThatNothingIsScanned() {
    try (final ResultSet rs = database.query("opencypher",
        "EXPLAIN MATCH (a:Session) WHERE false MATCH (w:Session) WHERE (w.state < 5) RETURN 0 AS c")) {
      final String plan = rs.getExecutionPlan().map(p -> p.prettyPrint(0, 2)).orElse("");
      assertThat(plan).contains("NoRows");
      assertThat(plan).doesNotContain("CartesianProduct").doesNotContain("NodeByLabelScan");
    }
  }

  private void assertReadsNothing(final String query) {
    final long before = readRecords();
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.hasNext()).as(query).isFalse();
    }
    assertThat(readRecords() - before).as("records read by: " + query).isZero();
  }

  private long count(final String query) {
    return count(query, Map.of());
  }

  private long count(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private long readRecords() {
    return ((Number) database.getStats().get("readRecord")).longValue();
  }
}
