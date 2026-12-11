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

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14327: an aggregate in the expression of an UNWIND is refused
 * before the statement runs, as Neo4j refuses it. It used to be evaluated once per row, as if each row were alone, so
 * {@code UNWIND collect(n.id) AS m} silently answered no row and {@code UNWIND [count(*)] AS x} answered 1 for every row.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherUnwindAggregateIssue14327Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("P");
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:P {id: 2}), (:P {id: 3})"));
  }

  private List<Result> rows(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.stream().toList();
    }
  }

  @Test
  void anAggregateInTheUnwindExpressionIsRefused() {
    for (final String expression : List.of("count(*)", "collect(n)", "collect(n.id)", "sum(n.id)", "[count(*)][0]",
        "CASE WHEN count(*) > 0 THEN 1 END", "count(*) + 1", "abs(count(*))", "size(collect(n))", "count(DISTINCT n)",
        "max(n.id) + 1", "{k: count(*)}.k", "count(*) > 0", "toString(count(*))", "[x IN collect(n.id) | x]")) {
      for (final String query : List.of("MATCH (n:P) UNWIND " + expression + " AS x RETURN x",
          "MATCH (n:P) UNWIND [" + expression + "] AS x RETURN x"))
        assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("InvalidAggregation");
    }
  }

  /** The UNWIND of a subquery body, of a COLLECT body and of a UNION branch is checked as well. */
  @Test
  void anAggregateInANestedUnwindIsRefused() {
    for (final String query : List.of("MATCH (n:P) CALL (n) { UNWIND collect(n.id) AS m RETURN m } RETURN m",
        "MATCH (n:P) RETURN COLLECT { UNWIND [count(*)] AS x RETURN x } AS l",
        "MATCH (n:P) RETURN n.id AS x UNION MATCH (n:P) UNWIND collect(n.id) AS x RETURN x"))
      assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("InvalidAggregation");
  }

  /** What the refusal asks for, a subquery expression and a list of non-aggregates keep working. */
  @Test
  void theLegalFormsAreAccepted() {
    assertThat(rows("MATCH (n:P) WITH collect(n.id) AS ids UNWIND ids AS m RETURN m ORDER BY m"))
        .extracting(r -> ((Number) r.getProperty("m")).intValue()).containsExactly(1, 2, 3);
    assertThat(rows("MATCH (n:P) UNWIND COLLECT { MATCH (m:P) RETURN m.id } AS x RETURN n.id, x")).hasSize(9);
    assertThat(rows("MATCH (n:P) UNWIND [x IN [1, 2] | x * n.id] AS y RETURN y")).hasSize(6);
  }
}
