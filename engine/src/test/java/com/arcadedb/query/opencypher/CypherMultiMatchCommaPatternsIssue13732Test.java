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
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13732: a statement with several MATCH clauses was handed to the written-order (traditional) evaluator as soon as one of its
 * MATCH clauses wrote several comma-separated patterns, though the same patterns in one clause, or in several clauses of one pattern
 * each, are planned by the cost-based optimizer (LDBC SNB BI 17: the first MATCH has five patterns and three MATCH clauses follow, 30-50 s
 * against 14 ms on Neo4j). Every statement here is checked three ways: the plan is the optimizer's, the rows are those of the same
 * statement run by the traditional evaluator (wrapped in {@code CALL { }}), and the rows are the ones worked out by hand, which pin
 * Cypher's relationship uniqueness: it holds inside one MATCH clause and stops at the clause boundary.
 * <p>
 * Fixture: four persons, two forums (F1: p1 p2 p3, F2: p3 p4), two tags, six messages (m1 p1 t0, m2 p1 t1, m3 p2 t0, m4 p3 t0, m5 p3 t0 t1,
 * m6 p4 t1) and the reply chain m3 -> m2 -> m1, m5 -> m4.
 */
class CypherMultiMatchCommaPatternsIssue13732Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE Person");
    database.command("sql", "CREATE VERTEX TYPE Message");
    database.command("sql", "CREATE VERTEX TYPE Tag");
    database.command("sql", "CREATE VERTEX TYPE Forum");
    database.command("sql", "CREATE EDGE TYPE HAS_CREATOR");
    database.command("sql", "CREATE EDGE TYPE HAS_TAG");
    database.command("sql", "CREATE EDGE TYPE HAS_MEMBER");
    database.command("sql", "CREATE EDGE TYPE REPLY_OF");
    database.command("opencypher", "CREATE INDEX FOR (n:Tag) ON (n.name)");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:Tag {name: 't0'}), (:Tag {name: 't1'})");
      database.command("opencypher", "UNWIND range(1, 4) AS i CREATE (:Person {id: i})");
      database.command("opencypher", "UNWIND [1, 2] AS i CREATE (:Forum {id: i})");
      database.command("opencypher", "UNWIND [[1, 1], [1, 2], [1, 3], [2, 3], [2, 4]] AS fp "
          + "MATCH (f:Forum {id: fp[0]}), (p:Person {id: fp[1]}) CREATE (f)<-[:HAS_MEMBER]-(p)");
      database.command("opencypher", "UNWIND [[1, 1, ['t0']], [2, 1, ['t1']], [3, 2, ['t0']], [4, 3, ['t0']], [5, 3, ['t0', 't1']], "
          + "[6, 4, ['t1']]] AS m MATCH (p:Person {id: m[1]}) CREATE (p)<-[:HAS_CREATOR]-(:Message {id: m[0]})");
      database.command("opencypher", "UNWIND [[1, 't0'], [2, 't1'], [3, 't0'], [4, 't0'], [5, 't0'], [5, 't1'], [6, 't1']] AS mt "
          + "MATCH (m:Message {id: mt[0]}), (t:Tag {name: mt[1]}) CREATE (m)-[:HAS_TAG]->(t)");
      database.command("opencypher", "UNWIND [[2, 1], [3, 2], [5, 4]] AS r "
          + "MATCH (a:Message {id: r[0]}), (b:Message {id: r[1]}) CREATE (a)-[:REPLY_OF]->(b)");
    });
  }

  /** The reported shape: the tag, then a pattern that does not reach it by itself, then a clause that does. */
  private static final String TAG_THEN_CREATORS = """
      MATCH (t:Tag {name: 't0'}), (p:Person)<-[:HAS_CREATOR]-(m:Message)
      MATCH (m)-[:HAS_TAG]->(t)
      RETURN p.id AS p, m.id AS m""";

  /** Two HAS_MEMBER edges of one clause are two edges: a and b are different members; the next clause is free to reuse them. */
  private static final String TWO_MEMBERS = """
      MATCH (f:Forum)<-[:HAS_MEMBER]-(a:Person), (f)<-[:HAS_MEMBER]-(b:Person)
      MATCH (a)<-[:HAS_CREATOR]-(m:Message)
      RETURN a.id AS a, b.id AS b, m.id AS m""";

  /** A variable-length hop in a clause with a comma, as BI 17 writes REPLY_OF*0.. */
  private static final String REPLY_CHAINS = """
      MATCH (t:Tag {name: 't0'}), (m:Message)-[:REPLY_OF*0..]->(root:Message)
      MATCH (m)-[:HAS_TAG]->(t)
      RETURN m.id AS m, root.id AS root""";

  /** The same edge is matched by both clauses: allowed, uniqueness is per clause. */
  private static final String SAME_EDGE_TWO_CLAUSES = """
      MATCH (a:Person)<-[:HAS_CREATOR]-(m:Message), (m)-[:HAS_TAG]->(t:Tag)
      MATCH (m)-[:HAS_TAG]->(t)
      RETURN count(*) AS c""";

  /** Three clauses, the last two of one pattern each, the first with three patterns (the shape of BI 17's head). */
  private static final String THREE_CLAUSES = """
      MATCH (t:Tag {name: 't0'}), (p:Person)<-[:HAS_CREATOR]-(m:Message), (m)-[:HAS_TAG]->(t)
      MATCH (m)-[:REPLY_OF*0..]->(root:Message)
      MATCH (f:Forum)<-[:HAS_MEMBER]-(p)
      RETURN p.id AS p, m.id AS m, root.id AS root, f.id AS f""";

  @Test
  void aClauseWithCommaPatternsAmongSeveralClausesIsPlannedByTheOptimizer() {
    for (final String query : new String[] { TAG_THEN_CREATORS, TWO_MEMBERS, REPLY_CHAINS, SAME_EDGE_TWO_CLAUSES, THREE_CLAUSES })
      assertThat(explain(query)).as(query).doesNotContain("Traditional Execution").contains("Cost-Based Query Optimizer");
  }

  @Test
  void theWrappedFormIsTheTraditionalPlanThatTheComparisonsBelowRelyOn() {
    assertThat(explain("CALL { " + TAG_THEN_CREATORS + " } RETURN p, m")).contains("Traditional Execution");
  }

  @Test
  void theTagThenCreatorsShapeReadsTheMessagesOfTheTag() {
    assertThat(rows(TAG_THEN_CREATORS, "p", "m")).containsExactlyInAnyOrder("1|1", "2|3", "3|4", "3|5");
    assertThat(rows(TAG_THEN_CREATORS, "p", "m")).isEqualTo(traditional(TAG_THEN_CREATORS, "p", "m"));
  }

  @Test
  void relationshipUniquenessHoldsInsideTheClauseWithTheCommaAndStopsAtItsEnd() {
    // F1: a in p1 p2 p3 with b one of the two others: p1 has 2 messages x 2 b, p2 1 x 2, p3 2 x 2; F2: p3 2 x 1, p4 1 x 1. 13 rows, 21 if a == b were allowed
    assertThat(rows(TWO_MEMBERS, "a", "b", "m")).hasSize(13);
    assertThat(rows(TWO_MEMBERS, "a", "b", "m")).isEqualTo(traditional(TWO_MEMBERS, "a", "b", "m"));
    assertThat(rows(TWO_MEMBERS, "a", "b", "m")).noneMatch(r -> r.split("\\|")[0].equals(r.split("\\|")[1]));
  }

  @Test
  void aVariableLengthHopInTheClauseWithTheComma() {
    // m1 -> {m1}; m3 -> {m3, m2, m1}; m4 -> {m4}; m5 -> {m5, m4}: 7 rows
    assertThat(rows(REPLY_CHAINS, "m", "root")).containsExactlyInAnyOrder("1|1", "3|3", "3|2", "3|1", "4|4", "5|5", "5|4");
    assertThat(rows(REPLY_CHAINS, "m", "root")).isEqualTo(traditional(REPLY_CHAINS, "m", "root"));
  }

  @Test
  void theSameEdgeMayBeMatchedByTwoClauses() {
    // one row per (message, tag) edge: 1 + 1 + 1 + 1 + 2 + 1
    assertThat(rows(SAME_EDGE_TWO_CLAUSES, "c")).containsExactly("7");
    assertThat(rows(SAME_EDGE_TWO_CLAUSES, "c")).isEqualTo(traditional(SAME_EDGE_TWO_CLAUSES, "c"));
  }

  @Test
  void threeClausesGiveTheRowsOfTheTraditionalPlan() {
    final List<String> rows = rows(THREE_CLAUSES, "p", "m", "root", "f");
    assertThat(rows).isNotEmpty();
    assertThat(rows).isEqualTo(traditional(THREE_CLAUSES, "p", "m", "root", "f"));
  }

  /** The first clause is two parts that share nothing; the second clause joins them. */
  @Test
  void patternsThatConnectOnlyThroughALaterClauseArePlannedByTheOptimizer() {
    final String query = """
        MATCH (t:Tag {name: 't0'}), (f:Forum)<-[:HAS_MEMBER]-(a:Person)
        MATCH (a)<-[:HAS_CREATOR]-(m:Message)-[:HAS_TAG]->(t)
        RETURN f.id AS f, a.id AS a, m.id AS m""";
    assertThat(explain(query)).doesNotContain("Traditional Execution");
    assertThat(rows(query, "f", "a", "m")).containsExactlyInAnyOrder("1|1|1", "1|2|3", "1|3|4", "1|3|5", "2|3|4", "2|3|5");
    assertThat(rows(query, "f", "a", "m")).isEqualTo(traditional(query, "f", "a", "m"));
  }

  /**
   * One pattern per clause, the first two sharing nothing and joined only by the third: the gate reads connectivity over all
   * the clauses in any order, not clause after clause as written.
   */
  @Test
  void clausesOfOnePatternThatConnectOnlyThroughALaterClauseArePlannedByTheOptimizer() {
    final String query = """
        MATCH (a:Person)<-[:HAS_CREATOR]-(m:Message)
        MATCH (f:Forum)<-[:HAS_MEMBER]-(b:Person)
        MATCH (a)-[:HAS_MEMBER]->(f)
        RETURN f.id AS f, a.id AS a, b.id AS b, m.id AS m""";
    assertThat(explain(query)).doesNotContain("Traditional Execution").contains("Cost-Based Query Optimizer");
    // F1: a in p1 (2 messages) p2 (1) p3 (2), b any of its 3 members: 15; F2: a in p3 (2) p4 (1), b any of its 2 members: 6
    assertThat(rows(query, "f", "a", "b", "m")).hasSize(21);
    assertThat(rows(query, "f", "a", "b", "m")).isEqualTo(traditional(query, "f", "a", "b", "m"));
  }

  /** Two parts that nothing joins keep their rows: every message with every membership. */
  @Test
  void clausesThatNothingJoinsStillMultiply() {
    final String query = """
        MATCH (a:Person)<-[:HAS_CREATOR]-(m:Message)
        MATCH (f:Forum)<-[:HAS_MEMBER]-(b:Person)
        RETURN count(*) AS c""";
    assertThat(rows(query, "c")).containsExactly("30");
    assertThat(rows(query, "c")).isEqualTo(traditional(query, "c"));
  }

  /** The rows of the statement run by the traditional evaluator: wrapped in a CALL subquery, the one spelling that never reaches the optimizer. */
  private List<String> traditional(final String query, final String... columns) {
    final String wrapped = "CALL { " + query + " } RETURN " + String.join(", ", columns);
    assertThat(explain(wrapped)).as(wrapped).contains("Traditional Execution");
    return rows(wrapped, columns);
  }

  private List<String> rows(final String query, final String... columns) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder value = new StringBuilder();
        for (final String column : columns)
          value.append(value.isEmpty() ? "" : "|").append((Object) row.getProperty(column));
        rows.add(value.toString());
      }
    }
    Collections.sort(rows);
    return rows;
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
