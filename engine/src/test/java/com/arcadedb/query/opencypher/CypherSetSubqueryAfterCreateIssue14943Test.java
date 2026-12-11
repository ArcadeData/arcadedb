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

import java.util.Map;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14943: a SET right after a CREATE or a MERGE whose value reads the graph (a COUNT / COLLECT / EXISTS subquery) sees
 * every node the clause before it wrote, as openCypher runs a clause for all its rows before the next one. Folded into the
 * CREATE or MERGE (#8735) the value saw only the nodes of the earlier rows (0, 1, 2 instead of 3, 3, 3), and the SET streaming
 * behind a MERGE saw only the first pull batches (200..300 instead of 300). A value that does not read the graph is still folded.
 * <p>
 * The UNWIND statements are planned clause by clause, the MATCH-led ones by the optimizer path.
 */
class CypherSetSubqueryAfterCreateIssue14943Test extends TestHelper {
  private static final Pattern SET_STEP = Pattern.compile("(?m)^\\s*\\+ SET\\b");
  private static final int     ROWS     = 300;

  @Test
  void createSetCountSeesEveryCreatedNode() {
    write("UNWIND range(1, $n) AS i CREATE (c:C14943 {i: i}) SET c.b = COUNT { MATCH (x:C14943) }");
    assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
  }

  @Test
  void createSetCollectSeesEveryCreatedNode() {
    write("UNWIND range(1, $n) AS i CREATE (c:C14943 {i: i}) SET c.b = COLLECT { MATCH (x:C14943) RETURN x.i }");
    assertStored("min(size(c.b))", "max(size(c.b))", ROWS, ROWS);
  }

  @Test
  void createSetExistsSeesTheNodeOfTheLastRow() {
    write("UNWIND range(1, $n) AS i CREATE (c:C14943 {i: i}) SET c.b = EXISTS { MATCH (x:C14943 {i: $n}) }");
    try (final ResultSet rs = database.query("opencypher", "MATCH (c:C14943) WHERE c.b = true RETURN count(c) AS n")) {
      assertThat(((Number) rs.next().getProperty("n")).intValue()).isEqualTo(ROWS);
    }
  }

  @Test
  void createSetMergeMapSeesEveryCreatedNode() {
    write("UNWIND range(1, $n) AS i CREATE (c:C14943 {i: i}) SET c += {b: COUNT { MATCH (x:C14943) }}");
    assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
  }

  @Test
  void createSetPatternComprehensionSeesEveryCreatedNode() {
    write("CREATE (:A14943 {i: 0})");
    write("MATCH (a:A14943) UNWIND range(1, $n) AS i CREATE (a)-[:R14943]->(c:C14943 {i: i}) "
        + "SET c.b = size([(a)-[:R14943]->(x) | x.i])");
    assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
  }

  @Test
  void mergeSetCountSeesEveryMergedNode() {
    write("UNWIND range(1, $n) AS i MERGE (c:C14943 {i: i}) SET c.b = COUNT { MATCH (x:C14943) }");
    assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
  }

  @Test
  void mergeWithSetCountSeesEveryMergedNode() {
    write("UNWIND range(1, $n) AS i MERGE (c:C14943 {i: i}) WITH c SET c.b = COUNT { MATCH (x:C14943) }");
    assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
  }

  @Test
  void matchCreateSetCountSeesEveryCreatedNode() {
    write("UNWIND range(1, $n) AS i CREATE (:A14943 {i: i})");
    write("MATCH (a:A14943) CREATE (c:C14943 {i: a.i}) SET c.b = COUNT { MATCH (x:C14943) }");
    assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
  }

  @Test
  void matchMergeSetCountSeesEveryMergedNode() {
    write("UNWIND range(1, $n) AS i CREATE (:A14943 {i: i})");
    write("MATCH (a:A14943) MERGE (c:C14943 {i: a.i}) SET c.b = COUNT { MATCH (x:C14943) }");
    assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
  }

  /**
   * ON CREATE SET belongs to the MERGE of its own row and runs once that row's node exists, so the subquery sees the node of
   * the row and of every row before it (1..n), never only the earlier ones (0..n-1) as when it was folded into the first save.
   */
  @Test
  void mergeOnCreateSetCountSeesTheNodeOfItsOwnRow() {
    write("UNWIND range(1, $n) AS i MERGE (c:C14943 {i: i}) ON CREATE SET c.b = COUNT { MATCH (x:C14943) }");
    assertStored("min(c.b)", "max(c.b)", 1, ROWS);
    try (final ResultSet rs = database.query("opencypher", "MATCH (c:C14943) WHERE c.b <> c.i RETURN count(c) AS n")) {
      assertThat(((Number) rs.next().getProperty("n")).intValue()).isZero();
    }
  }

  @Test
  void mergeOnCreateSetExistsSeesTheNodeOfItsOwnRow() {
    write("UNWIND range(1, $n) AS i MERGE (c:C14943 {i: i}) ON CREATE SET c.b = EXISTS { MATCH (x:C14943 {i: i}) }");
    try (final ResultSet rs = database.query("opencypher", "MATCH (c:C14943) WHERE c.b = true RETURN count(c) AS n")) {
      assertThat(((Number) rs.next().getProperty("n")).intValue()).isEqualTo(ROWS);
    }
  }

  /** The body of a FOREACH runs element by element: the SET of each element sees the node that element created. */
  @Test
  void foreachCreateSetCountSeesTheNodeOfItsOwnElement() {
    write("FOREACH (i IN range(1, $n) | CREATE (c:C14943 {i: i}) SET c.b = COUNT { MATCH (x:C14943) })");
    assertStored("min(c.b)", "max(c.b)", 1, ROWS);
  }

  @Test
  void setThatReadsTheGraphIsNotFoldedAndGetsTheBarrier() {
    for (final String query : new String[] {
        "UNWIND range(1, 3) AS i CREATE (c:C14943 {i: i}) SET c.b = COUNT { MATCH (x:C14943) }",
        "UNWIND range(1, 3) AS i MERGE (c:C14943 {i: i}) SET c.b = EXISTS { MATCH (x:C14943 {i: 3}) }",
        "MATCH (a:A14943) CREATE (c:C14943 {i: a.i}) SET c += {b: COLLECT { MATCH (x:C14943) RETURN x.i }}" }) {
      final String plan = explain(query);
      assertThat(plan).as(plan).contains("EAGER");
      assertThat(SET_STEP.matcher(plan).find()).as(plan).isTrue();
    }
  }

  @Test
  void setThatDoesNotReadTheGraphIsStillFolded() {
    for (final String query : new String[] {
        "UNWIND range(1, 3) AS i CREATE (c:C14943 {i: i}) SET c.b = i * 2",
        "UNWIND range(1, 3) AS i MERGE (c:C14943 {i: i}) SET c += {b: i}" }) {
      final String plan = explain(query);
      assertThat(plan).as(plan).doesNotContain("EAGER");
      assertThat(SET_STEP.matcher(plan).find()).as(plan).isFalse();
    }
  }

  private void write(final String query) {
    database.transaction(() -> database.command("opencypher", query, Map.of("n", ROWS)).close());
  }

  private void assertStored(final String min, final String max, final int expectedMin, final int expectedMax) {
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (c:C14943) RETURN count(c) AS n, " + min + " AS lo, " + max + " AS hi")) {
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("n")).intValue()).isEqualTo(ROWS);
      assertThat(((Number) row.getProperty("lo")).intValue()).isEqualTo(expectedMin);
      assertThat(((Number) row.getProperty("hi")).intValue()).isEqualTo(expectedMax);
    }
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
