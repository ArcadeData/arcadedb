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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The schedule of a SQL MATCH starts at the first alias with no dependency. When a node has a {@code where:} that reads an alias through
 * {@code $matched} and that alias is reached only through the node, a start that has an edge of its own to walk left the alias for a later
 * pass, which started from a node no hop had bound: its hops left from nothing and the statement answered no rows. (A pass that schedules no
 * edge at all was already undone, #12943.) The same statement written with the aliases in another order answered the rows (#15111). The
 * planner fix is the start selection of {@code MatchExecutionPlanner.getTopologicalSortedSchedule}, already on main with #15140 (PR #15160):
 * the first start is one that reaches every node with the {@code $matched} dependencies honoured, and a hop that would still leave from an
 * unbound alias is bound with a joined root. This test pins the shapes of #15111 against it.
 */
class MatchWalkableFirstStartTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("Node");
    // n2 is the only Rare vertex: a node typed Rare is the cheapest root of a pattern
    database.getSchema().createVertexType("Rare").addSuperType("Node");
    database.getSchema().createEdgeType("Parent");
    database.getSchema().createEdgeType("Owner");
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX Node SET name = 'z', k = 7");
      database.command("sql", "CREATE VERTEX Rare SET name = 'n2', k = 8");
      database.command("sql", "CREATE VERTEX Node SET name = 'n1', k = 1");
      database.command("sql", "CREATE VERTEX Node SET name = 'n0', k = 1");
      database.command("sql", "CREATE VERTEX Node SET name = 'other', k = 2");
      for (final String[] edge : new String[][] { { "Parent", "z", "n2" }, { "Parent", "n2", "n1" }, { "Owner", "n0", "n1" },
          { "Owner", "other", "n1" } })
        database.command("sql", "CREATE EDGE " + edge[0] + " FROM (SELECT FROM Node WHERE name = '" + edge[1] + "') TO (SELECT FROM Node WHERE name = '"
            + edge[2] + "')");
    });
  }

  private List<String> rows(final String sql, final String... columns) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder sb = new StringBuilder();
        for (final String column : columns)
          sb.append(sb.isEmpty() ? "" : ",").append((Object) row.getProperty(column));
        rows.add(sb.toString());
      }
    }
    return rows;
  }

  @Test
  void aNodeAheadOfTheDependentNodeDoesNotStartThePattern() {
    // n1 waits for n0, which only n1 leads to: the chain n1 <- n2 <- z must not start the walk
    final String where = "{as: n1, where: (k = $matched.n0.k)}.in('Parent'){as: n2}.in('Parent'){as: z}, {as: n0}.out('Owner'){as: n1}";
    assertThat(rows("MATCH " + where + " RETURN n0.name AS a, n1.name AS b, n2.name AS c, z.name AS d", "a", "b", "c", "d"))
        .containsExactly("n0,n1,n2,z");
  }

  @Test
  void theSameStatementWithTheDependentNodeWalkedBackwardsFromTheLastAlias() {
    // z is reached by out('Parent') from n2, and the only Parent edge leaving n2 goes back to n1: z is n1 again
    assertThat(rows("MATCH {as: n1, where: (k = $matched.n0.k)}.in('Parent'){as: n2}.out('Parent'){as: z}, {as: n0}.out('Owner'){as: n1}"
        + " RETURN n0.name AS a, n1.name AS b, n2.name AS c, z.name AS d", "a", "b", "c", "d")).containsExactly("n0,n1,n2,n1");
  }

  @Test
  void anEdgeHopBetweenTheDependentNodeAndTheAliasAheadOfIt() {
    assertThat(rows("MATCH {as: n1, where: (k = $matched.n0.k)}.inE('Parent'){as: e}.outV(){as: n2}, {as: n0}.out('Owner'){as: n1}"
        + " RETURN n0.name AS a, n1.name AS b, n2.name AS c", "a", "b", "c")).containsExactly("n0,n1,n2");
  }

  @Test
  void theCheapestTypedRootIsAheadOfTheDependentNode() {
    // n2 typed Rare estimates smaller than n0 typed Node, but n1 waits for n0: n2 must not leave n0 to a pass started from nothing
    assertThat(rows("MATCH {type: Node, as: n0}.out('Owner'){as: n1, where: (k = $matched.n0.k)}, {as: n1}.inE('Parent'){as: e}.outV(){type: Rare, as: n2}"
        + " RETURN n0.name AS a, n1.name AS b, n2.name AS c", "a", "b", "c")).containsExactly("n0,n1,n2");
  }

  @Test
  void theStatementsThatPlannedBeforeAnswerAsBefore() {
    // the dependent node written after the alias it waits for, and no $matched at all
    assertThat(rows("MATCH {as: n0}.out('Owner'){as: n1, where: (k = $matched.n0.k)}.in('Parent'){as: n2}.in('Parent'){as: z}"
        + " RETURN n0.name AS a, n1.name AS b, n2.name AS c, z.name AS d", "a", "b", "c", "d")).containsExactly("n0,n1,n2,z");
    assertThat(rows("MATCH {as: n1}.in('Parent'){as: n2}.in('Parent'){as: z}, {as: n0}.out('Owner'){as: n1}"
        + " RETURN n0.name AS a, n1.name AS b, n2.name AS c, z.name AS d", "a", "b", "c", "d"))
        .containsExactlyInAnyOrder("n0,n1,n2,z", "other,n1,n2,z");
  }
}
