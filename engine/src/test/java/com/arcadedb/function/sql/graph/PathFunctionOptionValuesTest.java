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
package com.arcadedb.function.sql.graph;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The option values of shortestPath(), astar() and dijkstra(): a number or a null in the list of edge types of shortestPath() raised an
 * ArrayStoreException or a NullPointerException, and a null {@code direction} or {@code heuristicFormula} of astar() and dijkstra() a
 * NullPointerException, where every other null option means "not given" and every other wrong value is a CommandSQLParsingException.
 */
class PathFunctionOptionValuesTest extends TestHelper {
  private String a;
  private String c;

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("City");
    database.getSchema().createEdgeType("Road");
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX City SET name = 'a'");
      database.command("sql", "CREATE VERTEX City SET name = 'b'");
      database.command("sql", "CREATE VERTEX City SET name = 'c'");
      database.command("sql", "CREATE EDGE Road FROM (SELECT FROM City WHERE name = 'a') TO (SELECT FROM City WHERE name = 'b') SET w = 1");
      database.command("sql", "CREATE EDGE Road FROM (SELECT FROM City WHERE name = 'b') TO (SELECT FROM City WHERE name = 'c') SET w = 2");
    });
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS a FROM City WHERE name = 'a'")) {
      a = rs.next().getProperty("a").toString();
    }
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS c FROM City WHERE name = 'c'")) {
      c = rs.next().getProperty("c").toString();
    }
  }

  private List<?> path(final String function, final String arguments) {
    try (final ResultSet rs = database.query("sql", "SELECT " + function + "(" + a + ", " + c + ", " + arguments + ") AS p")) {
      return rs.next().getProperty("p");
    }
  }

  @Test
  void aListOfEdgeTypesThatAreNotStringsIsRefusedByShortestPath() {
    for (final String list : new String[] { "[1]", "['Road', 1]", "[null]", "[['Road']]" }) {
      assertThatThrownBy(() -> path("shortestPath", "'OUT', " + list)).as("positional " + list).isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("must be strings");
      assertThatThrownBy(() -> path("shortestPath", "{direction: 'OUT', edgeTypeNames: " + list + "}")).as("option " + list)
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("must be strings");
    }
  }

  @Test
  void aListOfEdgeTypeNamesStillWorks() {
    assertThat(path("shortestPath", "'OUT', ['Road']")).hasSize(3);
    assertThat(path("shortestPath", "{direction: 'OUT', edgeTypeNames: ['Road']}")).hasSize(3);
  }

  @Test
  void aNullDirectionOrFormulaIsNoOptionForAstarAndDijkstra() {
    final List<?> expected = path("astar", "'w'");
    assertThat(expected).hasSize(3);
    assertThat(path("astar", "'w', {direction: null}")).isEqualTo(expected);
    assertThat(path("astar", "'w', {heuristicFormula: null}")).isEqualTo(expected);
    assertThat(path("astar", "'w', {direction: null, heuristicFormula: null, vertexAxisNames: ['w']}")).isEqualTo(expected);
    assertThat(path("dijkstra", "'w', {direction: null}")).isEqualTo(path("dijkstra", "'w'"));
    assertThat(path("dijkstra", "'w', {direction: null}")).hasSize(3);
  }

  @Test
  void aNullFormulaNextToACustomFormulaIsNotAContradiction() {
    database.command("sqlscript", "DEFINE FUNCTION geo.zero \"return 0;\" PARAMETERS [a,b,c,d,e,f] LANGUAGE js").close();
    assertThat(path("astar", "'w', {heuristicFormula: null, customHeuristicFormula: 'geo.zero'}")).hasSize(3);
  }
}
