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
import com.arcadedb.exception.CommandSQLParsingException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The shape of the paths of a SQL MATCH: a hop of a NOT pattern that has no node written after it ({@code NOT {as: x}.out('E')}, the natural
 * way to say "x has no such edge") failed with a NullPointerException, because the planner gave an alias to the unwritten nodes of the
 * positive paths only (fixed by issue #14857, these cases pin more shapes of it); a path that starts with a method or an arrow, or one that
 * writes a node after a dot, failed with a NullPointerException at planning or execution time, where the parser can say what is wrong
 * (issue #15113).
 */
class MatchNotPatternShapeTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("Knows");
    database.transaction(() -> {
      for (final String name : new String[] { "a", "b", "c", "d" })
        database.command("sql", "CREATE VERTEX Person SET name = '" + name + "'");
      // a -> b -> c, d alone
      for (final String[] edge : new String[][] { { "a", "b" }, { "b", "c" } })
        database.command("sql", "CREATE EDGE Knows FROM (SELECT FROM Person WHERE name = '" + edge[0] + "') TO (SELECT FROM Person WHERE name = '"
            + edge[1] + "')");
    });
  }

  private List<String> names(final String sql) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    return names;
  }

  @Test
  void aNotHopWithNoNodeWrittenAfterIt() {
    assertThat(names("MATCH {type: Person, as: x}, NOT {as: x}.out('Knows') RETURN x.name AS name")).containsExactlyInAnyOrder("c", "d");
    assertThat(names("MATCH {type: Person, as: x}, NOT {as: x}-Knows-> RETURN x.name AS name")).containsExactlyInAnyOrder("c", "d");
    assertThat(names("MATCH {type: Person, as: x}, NOT {as: x}.in('Knows') RETURN x.name AS name")).containsExactlyInAnyOrder("a", "d");
  }

  @Test
  void aNotPathOfTwoHopsWithNoNodeWrittenAfterThem() {
    // only a has a path of two hops
    assertThat(names("MATCH {type: Person, as: x}, NOT {as: x}.out('Knows').out('Knows') RETURN x.name AS name")).containsExactlyInAnyOrder("b", "c", "d");
    assertThat(names("MATCH {type: Person, as: x}, NOT {as: x}.out('Knows'){as: y}.out('Knows') RETURN x.name AS name")).containsExactlyInAnyOrder("b", "c",
        "d");
  }

  @Test
  void aNotHopAfterAHopOfThePositivePattern() {
    assertThat(names("MATCH {type: Person, as: x}.out('Knows'){as: y}, NOT {as: y}.out('Knows') RETURN y.name AS name")).containsExactly("c");
    // both ways at once: a node nobody points to and that points to nobody is no row of a path
    assertThat(names("MATCH {type: Person, as: x}.out('Knows'){as: y}, NOT {as: y}.out('Knows'), NOT {as: x}.in('Knows') RETURN y.name AS name"))
        .isEmpty();
  }

  @Test
  void aPathThatDoesNotStartWithANodeIsRefusedByTheParser() {
    for (final String sql : new String[] { "MATCH -Knows->{type: Person, as: a} RETURN a.name", "MATCH -->{as: a} RETURN a.name",
        "MATCH {type: Person, as: x}, NOT -Knows->{as: y} RETURN x.name" })
      assertThatThrownBy(() -> database.query("sql", sql).close()).as(sql).isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("has to start with a node");
  }

  @Test
  void aNodeWrittenAfterADotThatNoMethodLeadsToIsRefusedByTheParser() {
    for (final String sql : new String[] { "MATCH {type: Person, as: a}-Knows->.{as: b} RETURN a.name",
        "MATCH {type: Person, as: a}.out('Knows').{as: b} RETURN a.name" })
      assertThatThrownBy(() -> database.query("sql", sql).close()).as(sql).isInstanceOf(CommandSQLParsingException.class)
          .hasMessageContaining("after a dot");
  }
}
