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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for issue #14194: a pattern comprehension or a pattern predicate written inside a {@code CALL { }} body was
 * checked against the kind of a variable of the OUTER query that the body does not import, and refused with
 * {@code VariableTypeConflict}. A {@code CALL} body sees only the names it imports, so such a name is the body's own there, a new
 * variable of the comprehension, and Neo4j answers. The three subquery expressions ({@code EXISTS}, {@code COUNT},
 * {@code COLLECT}) see the whole outer row and keep their check, and so does a {@code CALL} body for the names it does import.
 * Every expectation is what Neo4j 5.26 answers.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherCallBodyVariableKindIssue14194Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(
        () -> database.command("opencypher", "CREATE (:P {id: 1})-[:R {w: 1}]->(:P {id: 2}), (:P {id: 3})").close());
  }

  // Regression: #14194
  @Test
  void aPatternComprehensionOfACallBodyMayUseAnOuterNodeNameAsARelationship() {
    assertThat(count("MATCH (x:P) CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c")).isEqualTo(9);
    assertThat(count("MATCH (x:P) CALL () { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c")).isEqualTo(9);
  }

  // Regression: #14194
  @Test
  void aPatternPredicateOfACallBodyMayUseAnOuterNodeNameAsARelationship() {
    assertThat(count("MATCH (x:P) CALL { MATCH (a:P) WHERE size([()-[x:R]->() | 1]) > 0 RETURN count(*) AS m } RETURN count(*) AS c"))
        .isEqualTo(3);
  }

  // Regression: #14194
  @Test
  void aPatternComprehensionOfACallBodyMayUseAnOuterRelationshipNameAsANode() {
    assertThat(count("MATCH ()-[x:R]->() CALL { MATCH (a:P) RETURN [(x)-[:R]->() | 1] AS m } RETURN count(*) AS c")).isEqualTo(3);
  }

  // Regression: #14194
  @Test
  void aUnionBodyDecidesPerBranchWhichNamesItImports() {
    // neither branch imports x
    assertThat(count("MATCH (x:P) CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m UNION ALL MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m }"
        + " RETURN count(*) AS c")).isEqualTo(18);
    // the second branch imports x, so its comprehension is held to the kind x has outside
    assertThatThrownBy(() -> count("MATCH (x:P) CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m UNION ALL WITH x MATCH (a:P) "
        + "RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c")).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("VariableTypeConflict");
  }

  // Regression: #14194
  @Test
  void aNameTheCallBodyImportsKeepsItsKind() {
    for (final String query : new String[] {
        "MATCH (x:P) CALL (x) { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c",
        "MATCH (x:P) CALL (*) { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c",
        "MATCH (x:P) CALL { WITH x MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN count(*) AS c",
        "MATCH ()-[x:R]->() CALL (x) { MATCH (a:P) RETURN [(x)-[:R]->() | 1] AS m } RETURN count(*) AS c" })
      assertThatThrownBy(() -> count(query)).as(query).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableTypeConflict");
  }

  // Regression: #14194
  @Test
  void aCallBodyInsideACallBodyImportsOnlyWhatItNames() {
    // the inner body imports nothing, whatever the outer one imports or declares
    assertThat(count("MATCH (x:P) CALL (x) { CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN m } RETURN count(*) AS c"))
        .isEqualTo(9);
    assertThat(count("MATCH (x:P) CALL { CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN m } RETURN count(*) AS c"))
        .isEqualTo(9);
    assertThat(count("MATCH (n:P) CALL { MATCH (x:P) CALL { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN m } "
        + "RETURN count(*) AS c")).isEqualTo(27);
    // a name the inner body imports from the outer one keeps its kind
    assertThatThrownBy(() -> count("MATCH (x:P) CALL (x) { CALL (x) { MATCH (a:P) RETURN [()-[x:R]->() | 1] AS m } RETURN m } "
        + "RETURN count(*) AS c")).isInstanceOf(CommandParsingException.class).hasMessageContaining("VariableTypeConflict");
  }

  // Regression: #14194
  @Test
  void theSubqueryExpressionsStillSeeTheWholeOuterRow() {
    for (final String query : new String[] {
        "MATCH (x:P) WHERE EXISTS { MATCH (a:P) WHERE size([()-[x:R]->() | 1]) > 0 } RETURN count(*) AS c",
        "MATCH (x:P) RETURN COUNT { MATCH (a:P) WHERE size([()-[x:R]->() | 1]) > 0 } AS c" })
      assertThatThrownBy(() -> count(query)).as(query).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableTypeConflict");
  }

  // Regression: #14194
  @Test
  void aSameKindReuseAndAPathNameStayValid() {
    assertThat(count("MATCH (x:P) CALL { MATCH (a:P) WHERE EXISTS { MATCH ()-[x]->() } RETURN count(*) AS m } RETURN count(*) AS c"))
        .isEqualTo(3);
    assertThat(count("MATCH x = (:P) CALL { MATCH (a:P) RETURN [(x)-[:R]->() | 1] AS m } RETURN count(*) AS c")).isEqualTo(9);
    assertThat(count("MATCH (x:P) CALL (x) { MATCH (a:P) RETURN [(x)-[:R]->() | 1] AS m } RETURN count(*) AS c")).isEqualTo(9);
  }

  private long count(final String query) {
    final long[] count = new long[1];
    database.transaction(() -> {
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        count[0] = ((Number) resultSet.next().getProperty("c")).longValue();
      }
    });
    return count[0];
  }
}
