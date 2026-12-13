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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for issue #14160: an undefined variable whose name has an upper-case keyword ({@code IN}, {@code AS},
 * {@code IS}, {@code OR}, {@code AND}, {@code NOT}, {@code XOR}, {@code WHERE}) between two lower-case letters, such as
 * {@code fooINbar} or {@code xANDy}, was not refused: it read null, the statement succeeded and a predicate on it filtered every
 * row out. The scope check skipped every name shaped like a keyword glued between two words, a heuristic meant for names the AST
 * builder makes out of the text of an expression. Neo4j answers {@code Variable ... not defined} for all of them.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherKeywordShapedVariableNameIssue14160Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})").close());
  }

  // Regression: #14160
  @Test
  void anUndefinedKeywordShapedNameIsRefusedInAProjection() {
    assertUndefined("RETURN fooINbar AS x", "fooINbar");
    assertUndefined("RETURN xANDy AS x", "xANDy");
    assertUndefined("RETURN aISb AS x", "aISb");
    assertUndefined("RETURN theORthat AS x", "theORthat");
    assertUndefined("RETURN aXORb AS x", "aXORb");
    assertUndefined("RETURN aNOTb AS x", "aNOTb");
    assertUndefined("RETURN aWHEREb AS x", "aWHEREb");
    assertUndefined("MATCH (n:P) RETURN n.id AS i, fooINbar AS x", "fooINbar");
    assertUndefined("MATCH (n:P) RETURN [fooINbar] AS x", "fooINbar");
    assertUndefined("MATCH (n:P) RETURN fooNOTbar.id AS x", "fooNOTbar");
  }

  // Regression: #14160
  @Test
  void anUndefinedKeywordShapedNameIsRefusedInAPredicate() {
    assertUndefined("MATCH (n:P) WHERE fooINbar = 1 RETURN n", "fooINbar");
    assertUndefined("MATCH (n:P) WHERE n.id IN fooINbar RETURN n", "fooINbar");
    assertUndefined("MATCH (n:P) WHERE n.id = 1 AND xANDy RETURN n", "xANDy");
    assertUndefined("MATCH (n:P) WITH n WHERE fooINbar = 1 RETURN n", "fooINbar");
  }

  // Regression: #14160
  @Test
  void anUndefinedKeywordShapedNameIsRefusedInAnOrderBy() {
    assertUndefined("RETURN 1 AS a ORDER BY aISb", "aISb");
    assertUndefined("MATCH (n:P) RETURN n.id AS a ORDER BY aISb", "aISb");
  }

  // Regression: #14160
  @Test
  void aNameThatIsNotKeywordShapedStaysRefused() {
    assertUndefined("RETURN undefinedVar", "undefinedVar");
  }

  // Regression: #14160
  @Test
  void aDefinedKeywordShapedNameStillAnswers() {
    assertThat(rows("MATCH (fooANDbar:P) RETURN fooANDbar.id AS v")).containsExactly("{\"v\":1}");
    assertThat(rows("UNWIND [1] AS fooASbar RETURN fooASbar AS v")).containsExactly("{\"v\":1}");
    assertThat(rows("MATCH (n:P) WITH n.id AS fooINbar RETURN fooINbar AS v")).containsExactly("{\"v\":1}");
    assertThat(rows("MATCH (n:P) WITH n.id AS xANDy WHERE xANDy = 1 RETURN xANDy AS v")).containsExactly("{\"v\":1}");
    assertThat(rows("MATCH (n:P) WHERE n.id IN [1, 2] RETURN n.id AS v")).containsExactly("{\"v\":1}");
    assertThat(rows("MATCH (n:P) WHERE n.id = 1 AND n.id IS NOT NULL OR n.id = 2 RETURN n.id AS v")).containsExactly("{\"v\":1}");
    assertThat(rows("MATCH (n:P) RETURN n.id AS v ORDER BY v")).containsExactly("{\"v\":1}");
  }

  // Regression: #14160
  @Test
  void theExpressionsTheNameHeuristicWasMeantForStayValid() {
    // the spellings the skipped check was written for: lower-case names around a keyword, all of them defined
    final String with = "WITH true AS a, false AS b, 1 AS c, [1, 2] AS d, [true, false] AS eq, 2 AS x ";
    assertThat(rows(with + "RETURN [x IN eq WHERE x] AS r")).containsExactly("{\"r\":[true]}");
    assertThat(rows(with + "RETURN any(x IN eq WHERE x) AS r")).containsExactly("{\"r\":true}");
    assertThat(rows(with + "RETURN all(x IN eq WHERE x) AS r")).containsExactly("{\"r\":false}");
    assertThat(rows(with + "RETURN x IN d AS r")).containsExactly("{\"r\":true}");
    assertThat(rows(with + "RETURN c IN d AS r")).containsExactly("{\"r\":true}");
    assertThat(rows(with + "RETURN a AND b AS r")).containsExactly("{\"r\":false}");
    assertThat(rows(with + "RETURN a OR b AS r")).containsExactly("{\"r\":true}");
    assertThat(rows(with + "RETURN a XOR b AS r")).containsExactly("{\"r\":true}");
    assertThat(rows(with + "RETURN NOT b AS r")).containsExactly("{\"r\":true}");
    assertThat(rows(with + "RETURN a IS NOT NULL AND b IS NOT NULL AS r")).containsExactly("{\"r\":true}");
    assertThat(rows(with + "WHERE a AND NOT b AND c IN d RETURN c AS r")).containsExactly("{\"r\":1}");
    assertThat(rows(with + "RETURN reduce(s = c, x IN d | s + x) AS r")).containsExactly("{\"r\":4}");
  }

  private void assertUndefined(final String query, final String name) {
    assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("UndefinedVariable").hasMessageContaining(name);
  }

  private List<String> rows(final String query) {
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          final Result row = resultSet.next();
          rows.add(row.toJSON().toString());
        }
      }
    });
    return rows;
  }
}
