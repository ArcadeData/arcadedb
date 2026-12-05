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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13841: a {@code UNION} whose branches name the same columns in another order was refused with {@code DifferentColumnsInUnion}.
 * Neo4j matches the branches by column name: the first branch gives the order of the result columns and the rows of the later branches are
 * lined up by name. The names still have to be the same, and {@code UNION} (not {@code UNION ALL}) still removes the duplicates, whichever
 * order a branch writes its columns in.
 */
class CypherUnionColumnOrderIssue13841Test extends TestHelper {
  @Test
  void unionAllLinesTheRowsUpByColumnName() {
    final List<Result> rows = rows("RETURN 1 AS x, 2 AS y UNION ALL RETURN 20 AS y, 10 AS x");

    assertThat(rows).hasSize(2);
    assertThat(pair(rows.get(0))).containsExactly(1L, 2L);
    assertThat(pair(rows.get(1))).containsExactly(10L, 20L);
  }

  @Test
  void unionRemovesTheDuplicatesAcrossBranchesWritingTheColumnsInAnotherOrder() {
    final List<Result> rows = rows("RETURN 1 AS x, 2 AS y UNION RETURN 2 AS y, 1 AS x");

    assertThat(rows).hasSize(1);
    assertThat(pair(rows.getFirst())).containsExactly(1L, 2L);
  }

  @Test
  void unionKeepsTheRowsThatDifferOnceTheColumnsAreLinedUp() {
    // (x: 1, y: 2) against (x: 2, y: 1): the same values, but not the same row once matched by name
    final List<Result> rows = rows("RETURN 1 AS x, 2 AS y UNION RETURN 1 AS y, 2 AS x");

    assertThat(rows).hasSize(2);
    assertThat(rows.stream().map(CypherUnionColumnOrderIssue13841Test::pair).toList()).containsExactlyInAnyOrder(List.of(1L, 2L),
        List.of(2L, 1L));
  }

  @Test
  void threeBranchesInThreeOrders() {
    final List<Result> rows = rows("RETURN 1 AS a, 2 AS b, 3 AS c UNION RETURN 3 AS c, 1 AS a, 2 AS b UNION RETURN 2 AS b, 3 AS c, 1 AS a");

    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<Long>getProperty("a")).isEqualTo(1L);
    assertThat(rows.getFirst().<Long>getProperty("b")).isEqualTo(2L);
    assertThat(rows.getFirst().<Long>getProperty("c")).isEqualTo(3L);
  }

  @Test
  void matchedBranchesOverStoredData() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1, s: 'a'}), (:Q {id: 1, s: 'a'}), (:Q {id: 2, s: 'b'})"));

    final List<Result> rows = rows("MATCH (n:P) RETURN n.id AS id, n.s AS s UNION MATCH (m:Q) RETURN m.s AS s, m.id AS id");

    assertThat(rows).hasSize(2);
    assertThat(rows.stream().map(r -> r.<Long>getProperty("id") + r.<String>getProperty("s")).toList()).containsExactlyInAnyOrder("1a", "2b");
  }

  @Test
  void insideACallSubquery() {
    final List<Result> rows = rows("CALL { RETURN 1 AS x, 2 AS y UNION ALL RETURN 20 AS y, 10 AS x } RETURN x, y");

    assertThat(rows).hasSize(2);
    assertThat(pair(rows.get(0))).containsExactly(1L, 2L);
    assertThat(pair(rows.get(1))).containsExactly(10L, 20L);
  }

  /** Whatever reads a row in property order or by position sees the columns in the order the first branch names them. */
  @Test
  void everyRowAnswersTheColumnsInTheOrderOfTheFirstBranch() {
    for (final String query : new String[] {
        "RETURN 1 AS x, 2 AS y UNION ALL RETURN 20 AS y, 10 AS x",
        "RETURN 1 AS x, 2 AS y UNION RETURN 20 AS y, 10 AS x",
        "RETURN 20 AS y, 10 AS x UNION ALL RETURN 1 AS x, 2 AS y UNION ALL RETURN 3 AS y, 4 AS x" }) {
      final List<Result> rows = rows(query);
      assertThat(rows).as(query).hasSizeGreaterThan(1);
      final List<String> first = names(rows.getFirst());
      for (final Result row : rows)
        assertThat(names(row)).as(query).isEqualTo(first);
    }
    final List<Result> rows = rows("RETURN 1 AS x, 2 AS y UNION ALL RETURN 20 AS y, 10 AS x");
    assertThat(names(rows.get(1))).containsExactly("x", "y");
    assertThat(pair(rows.get(1))).containsExactly(10L, 20L);
  }

  @Test
  void threeBranchesAnswerOneColumnOrder() {
    final List<Result> rows = rows("RETURN 1 AS a, 2 AS b, 3 AS c UNION ALL RETURN 6 AS c, 4 AS a, 5 AS b UNION ALL RETURN 8 AS b, 9 AS c, 7 AS a");

    assertThat(rows).hasSize(3);
    for (final Result row : rows)
      assertThat(names(row)).containsExactly("a", "b", "c");
    assertThat(rows.get(1).<Long>getProperty("a")).isEqualTo(4L);
    assertThat(rows.get(2).<Long>getProperty("c")).isEqualTo(9L);
  }

  /** The columns are the first branch's even when it answers no row, and the first row seen comes from a later branch. */
  @Test
  void anEmptyFirstBranchStillNamesTheColumnOrder() {
    final List<Result> rows = rows("MATCH (n:Nothing) RETURN n.x AS x, n.y AS y UNION ALL RETURN 20 AS y, 10 AS x UNION ALL RETURN 30 AS y, 40 AS x");

    assertThat(rows).hasSize(2);
    for (final Result row : rows)
      assertThat(names(row)).containsExactly("x", "y");
    assertThat(pair(rows.get(0))).containsExactly(10L, 20L);
    assertThat(pair(rows.get(1))).containsExactly(40L, 30L);
  }

  @Test
  void aBranchThatAnswersNoRowInTheMiddle() {
    final List<Result> rows = rows(
        "RETURN 1 AS x, 2 AS y UNION ALL MATCH (n:Nothing) RETURN n.y AS y, n.x AS x UNION ALL RETURN 20 AS y, 10 AS x");

    assertThat(rows).hasSize(2);
    for (final Result row : rows)
      assertThat(names(row)).containsExactly("x", "y");
  }

  @Test
  void aCallSubqueryAnswersTheColumnOrderOfItsFirstBranch() {
    final List<Result> rows = rows("CALL { RETURN 1 AS x, 2 AS y UNION ALL RETURN 20 AS y, 10 AS x } RETURN *");

    assertThat(rows).hasSize(2);
    for (final Result row : rows)
      assertThat(names(row)).containsExactly("x", "y");
    assertThat(pair(rows.get(1))).containsExactly(10L, 20L);
  }

  /** A RETURN * answers its columns sorted by name, so a branch of it lines up with an explicit one in either position. */
  @Test
  void returnStarBranchesLineUpToo() {
    List<Result> rows = rows("WITH 1 AS y, 2 AS x RETURN * UNION ALL RETURN 20 AS y, 10 AS x");
    assertThat(rows).hasSize(2);
    for (final Result row : rows)
      assertThat(names(row)).containsExactly("x", "y");
    assertThat(pair(rows.get(1))).containsExactly(10L, 20L);

    rows = rows("RETURN 1 AS y, 2 AS x UNION ALL WITH 20 AS x, 10 AS y RETURN *");
    assertThat(rows).hasSize(2);
    for (final Result row : rows)
      assertThat(names(row)).containsExactly("y", "x");
    assertThat(rows.get(1).<Long>getProperty("y")).isEqualTo(10L);
    assertThat(rows.get(1).<Long>getProperty("x")).isEqualTo(20L);
  }

  /** A first branch that is a standalone CALL names the order of the columns, and the later branches line up to it. */
  @Test
  void aStandaloneCallFirstBranchNamesTheColumnOrder() {
    final List<Result> rows = rows("CALL apoc.meta.stats() YIELD relCount, nodeCount UNION ALL RETURN 20 AS nodeCount, 10 AS relCount");
    assertThat(rows).hasSize(2);
    final List<String> first = names(rows.getFirst());
    assertThat(first).containsExactlyInAnyOrder("nodeCount", "relCount");
    for (final Result row : rows)
      assertThat(names(row)).isEqualTo(first);
    assertThat(rows.get(1).<Long>getProperty("nodeCount")).isEqualTo(20L);
    assertThat(rows.get(1).<Long>getProperty("relCount")).isEqualTo(10L);
  }

  /**
   * A first branch that is a standalone CALL declares the fields it yields, in YIELD order, which is the order Bolt and HTTP announce:
   * when it answers no row (no relationship type exists here) the later branches line up to that order, not to their own.
   */
  @Test
  void anEmptyStandaloneCallFirstBranchNamesTheColumnOrderByItsYield() {
    final List<Result> rows = rows(
        "CALL apoc.meta.relTypeProperties() YIELD relType, propertyName UNION ALL RETURN 'b' AS propertyName, 'a' AS relType");
    assertThat(rows).hasSize(1);
    assertThat(names(rows.getFirst())).containsExactly("relType", "propertyName");
    assertThat(rows.getFirst().<String>getProperty("relType")).isEqualTo("a");
    assertThat(rows.getFirst().<String>getProperty("propertyName")).isEqualTo("b");
  }

  /** A UNION of whole nodes has one column per row, so there is no order to keep. */
  @Test
  void aUnionOfWholeNodesKeepsTheElementRows() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:Q {id: 2})"));
    final List<Result> rows = rows("MATCH (n:P) RETURN n UNION ALL MATCH (m:Q) RETURN m AS n");
    assertThat(rows).hasSize(2);
    for (final Result row : rows)
      assertThat(names(row)).containsExactly("n");
  }

  @Test
  void differentNamesAreStillRefused() {
    assertThatThrownBy(() -> rows("RETURN 1 AS x, 2 AS y UNION RETURN 1 AS x, 3 AS z")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("same return column names");
    assertThatThrownBy(() -> rows("RETURN 1 AS x, 2 AS y UNION RETURN 2 AS y")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("same return column names");
    assertThatThrownBy(() -> rows("RETURN 1 AS x, 2 AS y UNION RETURN 1 AS x, 2 AS y, 3 AS z")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("same return column names");
  }

  private static List<String> names(final Result row) {
    return new ArrayList<>(row.getPropertyNames());
  }

  private static List<Object> pair(final Result row) {
    final List<Object> values = new ArrayList<>();
    values.add(row.getProperty("x"));
    values.add(row.getProperty("y"));
    return values;
  }

  private List<Result> rows(final String query) {
    try (final ResultSet resultSet = database.query("opencypher", query)) {
      return resultSet.stream().toList();
    }
  }
}
