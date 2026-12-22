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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14008: {@code apoc.cypher.run}, {@code doIt}, {@code runWrite}, {@code runFirstColumnSingle} and {@code runFirstColumnMany}. The expected values were read from a
 * live Neo4j 5.26.33 with APOC 5.26.33.
 */
class CypherApocCypherRunIssue14008Test extends TestHelper {
  @Test
  void runAnswersTheColumnsOfEveryRowAsAMap() {
    assertThat(rows("CALL apoc.cypher.run('RETURN $a + 1 AS x, 2 AS y', {a: 1}) YIELD value RETURN value.x AS x, value.y AS y")).containsExactly(List.of(2L, 2L));
    assertThat(rows("CALL apoc.cypher.run('UNWIND range(1,3) AS i RETURN i', {}) YIELD value RETURN value.i AS i ORDER BY i")).containsExactly(List.of(1L), List.of(2L), List.of(3L));
  }

  @Test
  void runIsReadOnly() {
    assertThatThrownBy(() -> rows("CALL apoc.cypher.run('CREATE (:CYX)', {}) YIELD value RETURN value")).isInstanceOf(RuntimeException.class);
    assertThat(rows("MATCH (n:CYX) RETURN count(n) AS c")).containsExactly(List.of(0L));
  }

  @Test
  void doItAndRunWriteMayWrite() {
    assertThat(rows("CALL apoc.cypher.doIt('CREATE (n:CYX {v: $v}) RETURN n.v AS v', {v: 5}) YIELD value RETURN value.v AS v")).containsExactly(List.of(5L));
    assertThat(rows("CALL apoc.cypher.runWrite('CREATE (n:CYX {v: $v}) RETURN n.v AS v', {v: 6}) YIELD value RETURN value.v AS v")).containsExactly(List.of(6L));
    assertThat(rows("MATCH (n:CYX) RETURN count(n) AS c")).containsExactly(List.of(2L));
  }

  @Test
  void aStatementThatDoesNotParseFailsTheCall() {
    assertThatThrownBy(() -> rows("CALL apoc.cypher.run('bad', {}) YIELD value RETURN value")).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> rows("CALL apoc.cypher.run(5, {}) YIELD value RETURN value")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void firstColumnFunctionsAnswerTheValueOrTheList() {
    assertThat(rows("RETURN apoc.cypher.runFirstColumnSingle('RETURN 5 AS x', {}) AS v")).containsExactly(List.of(5L));
    assertThat(rows("RETURN apoc.cypher.runFirstColumnMany('UNWIND range(1,3) AS i RETURN i', {}) AS v")).containsExactly(List.of(List.of(1L, 2L, 3L)));
    assertThat(rows("RETURN apoc.cypher.runFirstColumnSingle('MATCH (n:CYNone) RETURN n.x AS x', {}) AS v")).containsExactly(java.util.Collections.singletonList(null));
    assertThat(rows("RETURN apoc.cypher.runFirstColumnMany('MATCH (n:CYNone) RETURN n.x AS x', {}) AS v")).containsExactly(List.of(List.of()));
    assertThat(rows("RETURN apoc.cypher.runFirstColumnSingle('RETURN $a * 2 AS x', {a: 4}) AS v")).containsExactly(List.of(8L));
  }

  /** Every row as the list of its column values, integers widened to Long. */
  private List<List<Object>> rows(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
      return rs.stream().map(row -> row.getPropertyNames().stream().map(name -> normalize(row.getProperty(name))).toList()).toList();
    }
  }

  private static Object normalize(final Object value) {
    if (value instanceof Integer i)
      return i.longValue();
    if (value instanceof List<?> list)
      return list.stream().map(CypherApocCypherRunIssue14008Test::normalize).toList();
    return value;
  }
}
