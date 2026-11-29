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
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13806: an ORDER BY that repeats an expression the projection just projected sorts by that projection's column, even
 * when the column's name shadows the variable the expression reads. After {@code RETURN n.age AS n} the column {@code n} holds
 * the age, so {@code ORDER BY n.age} is the age and not a property of the age: the reference implementation answers it, and
 * answers the same rows as {@code ORDER BY n}.
 */
class CypherOrderByProjectedExpressionShadowingIssue13806Test extends TestHelper {

  @BeforeEach
  void createNodes() {
    database.command("opencypher", """
        CREATE (:Node {id: 1, name: 'alice', age: 30}),
               (:Node {id: 2, name: 'bob', age: 25}),
               (:Node {id: 3, name: 'carol', age: 35})""");
  }

  /** The ORDER BY repeats the projected expression, whose alias shadows the variable the expression reads. */
  @Test
  void anOrderByThatRepeatsAProjectedExpressionSortsByThatColumn() {
    assertThat(numbers("MATCH (n:Node) RETURN n.age AS n ORDER BY n.age", "n")).containsExactly(25L, 30L, 35L);
    assertThat(strings("MATCH (n:Node) RETURN n.name AS n ORDER BY n.name", "n")).containsExactly("alice", "bob", "carol");
    assertThat(numbers("MATCH (n:Node) RETURN n.name AS n, n.age AS a ORDER BY n.age", "a")).containsExactly(25L, 30L, 35L);
    assertThat(strings("MATCH (n:Node) RETURN n.name AS n, n.age AS a ORDER BY n.name", "n")).containsExactly("alice", "bob", "carol");
    assertThat(numbers("MATCH (n:Node) RETURN n.age AS n ORDER BY n.age DESC", "n")).containsExactly(35L, 30L, 25L);
  }

  /** The same, in the WITH clause that projects the shadowing name. */
  @Test
  void aWithThatProjectsTheShadowingNameSortsByThatColumn() {
    assertThat(numbers("MATCH (n:Node) WITH n.age AS n ORDER BY n.age RETURN n", "n")).containsExactly(25L, 30L, 35L);
    assertThat(numbers("MATCH (n:Node) WITH n.name AS n, n.age AS a ORDER BY n.age RETURN a", "a")).containsExactly(25L, 30L, 35L);
  }

  /** An ORDER BY that does not repeat a projected expression still reads the shadowing column, and is refused as such. */
  @Test
  void anOrderByThatDoesNotRepeatAProjectedExpressionStillReadsTheShadowingColumn() {
    assertThatThrownBy(() -> consume("MATCH (n:Node) RETURN n.age AS n ORDER BY n.name"))
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining("Cannot access property 'name'");
    assertThatThrownBy(() -> consume("MATCH (n:Node) RETURN n.age AS n ORDER BY n.age + 0"))
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining("Cannot access property 'age'");
  }

  /** Runs a statement and reads its rows: the sort key is evaluated while the rows are pulled, not when the statement is parsed. */
  private void consume(final String query) {
    try (final ResultSet rs = database.command("opencypher", query)) {
      rs.forEachRemaining(r -> {
      });
    }
  }

  private List<Long> numbers(final String query, final String column) {
    final List<Long> values = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      rs.forEachRemaining(r -> values.add(r.<Number>getProperty(column).longValue()));
    }
    return values;
  }

  private List<String> strings(final String query, final String column) {
    final List<String> values = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      rs.forEachRemaining(r -> values.add(r.getProperty(column)));
    }
    return values;
  }
}
