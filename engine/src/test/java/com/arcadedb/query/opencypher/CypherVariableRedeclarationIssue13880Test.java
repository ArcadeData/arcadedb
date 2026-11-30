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
 * Issue #13880: an {@code UNWIND}, a {@code CALL ... YIELD} and a path variable of a {@code MATCH} that named a variable already bound
 * replaced it silently on every row, where {@code WITH}, {@code RETURN}, {@code CREATE} and {@code MERGE} refuse the redeclaration and
 * Neo4j refuses all of them ({@code Variable `x` already declared}).
 */
class CypherVariableRedeclarationIssue13880Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})-[:R {w: 1}]->(:A {id: 2}), (:B {id: 3})"));
  }

  @Test
  void unwindOfABoundScalarIsRefused() {
    assertRedeclared("UNWIND [1, 2] AS x UNWIND [10, 20] AS x RETURN x", "x");
    assertRedeclared("UNWIND [1] AS x WITH x UNWIND [2] AS x RETURN x", "x");
    assertRedeclared("UNWIND [1] AS x WITH * UNWIND [2] AS x RETURN x", "x");
  }

  @Test
  void unwindOfABoundNodeRelationshipOrPathIsRefused() {
    assertRedeclared("MATCH (x:A) UNWIND [2] AS x RETURN x", "x");
    assertRedeclared("MATCH (x:A) WITH x UNWIND [2] AS x RETURN x", "x");
    assertRedeclared("MATCH (a:A)-[r:R]->(b:A) UNWIND [1] AS r RETURN r", "r");
    assertRedeclared("MATCH (a:A)-[r:R]->(b:A) UNWIND [1] AS a RETURN a", "a");
    assertRedeclared("MATCH p = (a:A) UNWIND [1] AS p RETURN p", "p");
  }

  @Test
  void unwindInsideASubqueryOfAnImportedNameIsRefused() {
    assertRedeclared("MATCH (a:A) CALL { WITH a UNWIND [1] AS a RETURN a AS z } RETURN z", "a");
    assertRedeclared("MATCH (a:A) CALL (a) { UNWIND [1] AS a RETURN a AS z } RETURN z", "a");
    assertRedeclared("MATCH (x:A) WHERE EXISTS { UNWIND [1] AS x RETURN x } RETURN x.id", "x");
  }

  @Test
  void yieldOfABoundNameIsRefused() {
    assertRedeclared("UNWIND [1] AS label CALL db.labels() YIELD label RETURN label", "label");
    assertRedeclared("UNWIND [1] AS x CALL db.labels() YIELD label AS x RETURN x", "x");
    assertRedeclared("CALL db.labels() YIELD label CALL db.labels() YIELD label RETURN label", "label");
    assertRedeclared("CALL db.labels() YIELD label, label RETURN label", "label");
  }

  @Test
  void aPathVariableOfABoundNameIsRefused() {
    assertRedeclared("MATCH p = (a:A) MATCH p = (b:B) RETURN p", "p");
    assertRedeclared("MATCH (a:A) OPTIONAL MATCH p = (a)-->() OPTIONAL MATCH p = (a)<--() RETURN count(*)", "p");
    assertRedeclared("MATCH p = (a:A), p = (b:B) RETURN 1", "p");
  }

  @Test
  void redeclaringANameAfterAProjectionDroppedItIsFine() {
    assertThat(values("UNWIND [1] AS x WITH 5 AS y UNWIND [2] AS x RETURN x + y AS v")).containsExactly(7L);
    assertThat(values("MATCH (n:A) WITH count(*) AS n UNWIND [1] AS x RETURN n + x AS v")).containsExactly(3L);
    assertThat(values("UNWIND [1] AS x RETURN x AS v UNION UNWIND [2] AS x RETURN x AS v ORDER BY v")).containsExactly(1L, 2L);
  }

  @Test
  void namesThatAreDeclaredOnceStillWork() {
    assertThat(values("UNWIND [1, 2] AS x UNWIND [10, 20] AS y RETURN x + y AS v ORDER BY v")).containsExactly(11L, 12L, 21L, 22L);
    assertThat(values("MATCH p = (a:A {id: 1})-->(b:A) MATCH q = (b)<--(a) RETURN length(p) + length(q) AS v")).containsExactly(2L);
    assertThat(values("MATCH (n:A) UNWIND [1] AS x RETURN count(*) AS v")).containsExactly(2L);
    assertThat(values("UNWIND [1] AS x CALL db.labels() YIELD label RETURN count(label) AS v")).containsExactly(2L);
    assertThat(values("MATCH (a:A) RETURN [x IN [1, 2] | x + a.id] AS v ORDER BY a.id").getFirst()).isEqualTo(List.of(2L, 3L));
    assertThat(values("UNWIND [1] AS x RETURN [x IN [5, 6] | x] AS v").getFirst()).isEqualTo(List.of(5L, 6L));
    assertThat(values("MATCH (a:A {id: 1}) MATCH (a)-[r:R]->(b) MATCH (b) RETURN b.id AS v")).containsExactly(2L);
  }

  private void assertRedeclared(final String query, final String variable) {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }).isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableAlreadyBound").hasMessageContaining("'" + variable + "'");
  }

  private List<Object> values(final String query) {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        final Object value = rs.next().getProperty("v");
        out.add(value instanceof Number number && !(value instanceof Double) && !(value instanceof Float) ? (Object) number.longValue() : value);
      }
    }
    return out;
  }
}
