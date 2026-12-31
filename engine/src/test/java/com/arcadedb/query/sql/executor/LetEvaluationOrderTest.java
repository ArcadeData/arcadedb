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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * How a SELECT plans and evaluates its per-record LET:
 * <ul>
 *   <li>a MATCH subquery that reads {@code $parent} is correlated per row, not planned "LET (once)"</li>
 *   <li>a LET subquery that reads another per-record LET variable is correlated per row</li>
 *   <li>each per-record LET item is evaluated once per row, in declaration order, so a subquery sees the same value of an earlier
 *   item as the rest of the row</li>
 *   <li>an item that reads a later item reads null, not what the previous row left behind</li>
 * </ul>
 */
class LetEvaluationOrderTest extends TestHelper {

  @BeforeEach
  void setUpData() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.transaction(() -> database.command("sql",
        "INSERT INTO P CONTENT [{\"k\":1,\"v\":10},{\"k\":2,\"v\":20},{\"k\":3,\"v\":30},{\"k\":4,\"v\":5}]"));
  }

  // ISSUE #14721

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void matchSubqueryReadingParentCurrentIsPerRecord() {
    final String query = "SELECT k, $q[0].pk AS pk FROM P "
        + "LET $q = (MATCH {type: P, as: x, where: (k = 1)} RETURN x.k AS xk, $parent.$current.k AS pk) ORDER BY k";

    for (final Result row : rows(query))
      assertThat(row.<Object>getProperty("pk")).isEqualTo(row.getProperty("k"));
    assertThat(explain(query)).doesNotContain("LET (once)");
  }

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void matchSubqueryReadingParentLetIsPerRecord() {
    final String query = "SELECT k, $q[0].xk AS xk FROM P "
        + "LET $a = k, $q = (MATCH {type: P, as: x, where: (k = $parent.$a)} RETURN x.k AS xk) ORDER BY k";

    for (final Result row : rows(query))
      assertThat(row.<Object>getProperty("xk")).isEqualTo(row.getProperty("k"));
  }

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void inlineMatchSubqueryReadingParentIsPerRecord() {
    final String query = "SELECT k, (MATCH {type: P, as: x, where: (k = 1)} RETURN $parent.$current.k AS pk)[0].pk AS pk FROM P ORDER BY k";

    for (final Result row : rows(query))
      assertThat(row.<Object>getProperty("pk")).isEqualTo(row.getProperty("k"));
  }

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void matchSubqueryWithoutParentStaysGlobal() {
    final String query = "SELECT k, $q[0].xk AS xk FROM P LET $q = (MATCH {type: P, as: x, where: (k = 1)} RETURN x.k AS xk) ORDER BY k";

    for (final Result row : rows(query))
      assertThat(row.<Number>getProperty("xk").intValue()).isEqualTo(1);
    assertThat(explain(query)).contains("LET (once)");
  }

  // ISSUE #14722

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void letSubqueryReadingPerRecordLetIsPerRecord() {
    final String query = "SELECT k, $q.size() AS n FROM P LET $a = v, $q = (SELECT k FROM P WHERE v < $a) ORDER BY k";

    assertThat(ints(query, "n")).containsExactly(1, 2, 3, 0);
    assertThat(explain(query)).doesNotContain("LET (once)");
  }

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void letSubqueryReadsTheRowValueOfAnEarlierLet() {
    final String query = "SELECT v, $q[0].x AS x FROM P LET $a = v, $q = (SELECT $a AS x) ORDER BY k";

    for (final Result row : rows(query))
      assertThat(row.<Object>getProperty("x")).isEqualTo(row.getProperty("v"));
  }

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void subqueryInLetExpressionReadingPerRecordLetIsPerRecord() {
    final String query = "SELECT k, $x AS x FROM P LET $a = v, $x = (4 IN (SELECT k FROM P WHERE v < $a)) ORDER BY k";

    assertThat(column(query, "x")).containsExactly(true, true, true, false);
  }

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void uncorrelatedLetSubqueriesStayGlobal() {
    final String query = "SELECT k, $h[0].mm AS mm FROM P LET $g = (SELECT max(v) AS m FROM P), $h = (SELECT $g[0].m AS mm) ORDER BY k";

    final List<Result> rows = rows(query);
    assertThat(rows).hasSize(4);
    for (final Result row : rows)
      assertThat(row.<Number>getProperty("mm").intValue()).isEqualTo(30);
    final String plan = explain(query);
    assertThat(plan.indexOf("LET (once)")).isGreaterThanOrEqualTo(0);
    assertThat(plan.indexOf("LET (once)", plan.indexOf("LET (once)") + 1)).isGreaterThan(0);
    assertThat(plan).doesNotContain("LET (for each record)");
  }

  // ISSUE #14723

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void letExpressionHasOneValuePerRowForALiftedSubquery() {
    // A NON-DETERMINISTIC VALUE: EVALUATED TWICE, THE SUBQUERY AND THE FILTER SEE TWO DIFFERENT NUMBERS
    final String query = "SELECT k FROM P LET $a = randomInt(1000000000) + k * 0 WHERE $a IN (SELECT $a AS x) ORDER BY k";

    assertThat(ints(query, "k")).containsExactly(1, 2, 3, 4);
    assertThat(occurrences(explain(query), "randomInt")).isEqualTo(1);
  }

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void letExpressionHasOneValuePerRowForALetSubquery() {
    final String query = "SELECT k, $a AS a, $q[0].x AS x FROM P LET $a = randomInt(1000000000) + k * 0, $q = (SELECT $parent.$a AS x) ORDER BY k";

    final List<Result> rows = rows(query);
    assertThat(rows).hasSize(4);
    for (final Result row : rows)
      assertThat(row.<Object>getProperty("x")).isEqualTo(row.getProperty("a"));
  }

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void subqueryLiftedOutOfALetExpressionRunsBeforeIt() {
    final String query = "SELECT k, $x AS x FROM P LET $x = (k IN (SELECT $parent.$current.k AS k)) ORDER BY k";
    assertThat(column(query, "x")).containsExactly(true, true, true, true);
    assertThat(occurrences(explain(query), "k IN ")).isEqualTo(1);

    // A GLOBAL LET TAKES THE OTHER BRANCH OF THE PLANNER, WHERE THE PER-RECORD ITEMS ARE CHAINED AFTER IT
    final String withGlobal = "SELECT k, $x AS x FROM P LET $c = 1, $x = (k IN (SELECT $parent.$current.k AS k)) ORDER BY k";
    assertThat(column(withGlobal, "x")).containsExactly(true, true, true, true);
  }

  // ISSUE #14724

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void forwardReferenceReadsNull() {
    assertThat(column("SELECT k, $b AS b FROM P LET $b = $a, $a = k ORDER BY k", "b")).containsExactly(null, null, null, null);
    assertThat(rows("SELECT k FROM P LET $b = $a, $a = k WHERE $b IS NOT NULL")).isEmpty();
    // THE SAME WITH A PER-RECORD SUBQUERY IN THE LET, WHICH USED TO EVALUATE EVERY EXPRESSION A SECOND TIME
    assertThat(column("SELECT k, $b AS b FROM P LET $b = $a, $a = k, $q = (SELECT $parent.$current.k AS m) ORDER BY k", "b"))
        .containsExactly(null, null, null, null);
    // A SUBQUERY READING THE LATER VARIABLE THROUGH $parent, WITH AND WITHOUT ITS SIGIL
    assertThat(column("SELECT k, $q[0].x AS x FROM P LET $q = (SELECT $parent.$a AS x), $a = k ORDER BY k", "x"))
        .containsExactly(null, null, null, null);
    assertThat(column("SELECT k, $q[0].x AS x FROM P LET $q = (SELECT $parent.a AS x), $a = k ORDER BY k", "x"))
        .containsExactly(null, null, null, null);
  }

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void forwardReferenceReadByTwoItemsIsResetOncePerRow() {
    final String query = "SELECT k, $b AS b, $c AS c FROM P LET $b = $a, $c = $a, $a = k, $q = (SELECT $parent.$current.k AS m) ORDER BY k";

    assertThat(column(query, "b")).containsExactly(null, null, null, null);
    assertThat(column(query, "c")).containsExactly(null, null, null, null);
    assertThat(occurrences(explain(query), "$a = (null)")).isEqualTo(1);
  }

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void variableAssignedByAnEarlierItemIsReadWithThisRowsValue() {
    // $b READS THE $a OF THE FIRST ITEM, ALREADY ASSIGNED FOR THIS ROW: NOT A FORWARD REFERENCE, SO NO RESET
    final String query = "SELECT k, $b AS b, $a AS a FROM P LET $a = k, $b = $a, $a = k * 10, $q = (SELECT $parent.$current.k AS m) ORDER BY k";

    assertThat(ints(query, "b")).containsExactly(1, 2, 3, 4);
    assertThat(ints(query, "a")).containsExactly(10, 20, 30, 40);
    assertThat(explain(query)).doesNotContain("= (null)");
  }

  // Regression: #14721, #14722, #14723, #14724
  @Test
  void noForwardReferenceAddsNoStep() {
    final String query = "SELECT k, $b AS b FROM P LET $a = k, $b = $a + 1, $q = (SELECT $parent.$a AS x) ORDER BY k";

    assertThat(ints(query, "b")).containsExactly(2, 3, 4, 5);
    assertThat(explain(query)).doesNotContain("= (null)");
  }

  private List<Result> rows(final String query) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }

  private List<Object> column(final String query, final String property) {
    final List<Object> values = new ArrayList<>();
    for (final Result row : rows(query))
      values.add(row.getProperty(property));
    return values;
  }

  private List<Integer> ints(final String query, final String property) {
    final List<Integer> values = new ArrayList<>();
    for (final Object value : column(query, property))
      values.add(((Number) value).intValue());
    return values;
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + query)) {
      return rs.next().getProperty("executionPlanAsString");
    }
  }

  private static int occurrences(final String text, final String word) {
    int count = 0;
    for (int i = text.indexOf(word); i >= 0; i = text.indexOf(word, i + 1))
      ++count;
    return count;
  }
}
