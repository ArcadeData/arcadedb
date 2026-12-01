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

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14193: a name bound to a value that is not a graph element - an {@code UNWIND} variable over literals, a literal, a list, a
 * map, the result of {@code collect()} or {@code count()} - and then used as a node, a relationship or a path in a pattern is a
 * type error in Neo4j 5.26 ("Type mismatch: x defined with conflicting type Integer (expected Node)", "Variable `x` already
 * declared"). It was accepted, and answered an empty result or rebound the name. Every statement asserted as refused is one Neo4j
 * refuses, and every one asserted as valid is one it answers.
 */
class CypherScalarAsGraphElementIssue14193Test extends TestHelper {
  /** The ways a pattern can use `x` where the outer statement bound it to a value. */
  private static final String[] USES = {
      "MATCH (x:P) RETURN count(*) AS c",
      "MATCH ()-[x]->() RETURN count(*) AS c",
      "MATCH x = (:P) RETURN count(*) AS c",
      "OPTIONAL MATCH (x:P) RETURN count(*) AS c",
      "MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS c",
      "MATCH (a:P) WHERE EXISTS { MATCH ()-[x]->() } RETURN count(*) AS c",
      "MATCH (a:P) WHERE (x)-[:R]->() RETURN count(*) AS c",
      "MATCH (a:P) RETURN [(x)-[:R]->() | 1] AS l",
      "MATCH (a:P) WHERE COUNT { MATCH (x)-->() } > 0 RETURN count(*) AS c",
      "MATCH (a:P) WHERE EXISTS { MATCH x = (a)-->() } RETURN count(*) AS c" };

  @Test
  void anUnwindVariableOverLiteralsIsNotAGraphElement() {
    for (final String binding : new String[] { "UNWIND [1, 2] AS x ", "UNWIND range(1, 3) AS x ", "UNWIND ['a'] AS x " })
      for (final String use : USES)
        assertRefused(binding + use);
  }

  @Test
  void aLiteralListOrMapBoundByAWithIsNotAGraphElementInASubqueryOrAPredicate() {
    for (final String binding : new String[] { "WITH 1 AS x ", "WITH {a: 1} AS x ", "WITH [1] AS x ", "WITH 'a' AS x " })
      for (final String use : USES)
        assertRefused(binding + use);
  }

  @Test
  void theResultOfAnAggregationIsNotAGraphElement() {
    for (final String binding : new String[] { "MATCH (q:P) WITH collect(q) AS x ", "MATCH (q:P) WITH count(q) AS x ",
        "MATCH (q:P) WITH collect(q.id) AS x ", "MATCH (q:P) WITH sum(q.id) AS x " })
      for (final String use : USES)
        assertRefused(binding + use);
  }

  @Test
  void aNameCarriedThroughAWithKeepsItsKind() {
    assertRefused("UNWIND [1, 2] AS x WITH x MATCH (x:P) RETURN count(*) AS c");
    assertRefused("UNWIND [1, 2] AS x WITH x AS y MATCH (y:P) RETURN count(*) AS c");
    assertRefused("UNWIND [1, 2] AS x WITH * MATCH (x:P) RETURN count(*) AS c");
    assertRefused("MATCH (a:P) UNWIND [1, 2] AS a RETURN count(*) AS c");
  }

  @Test
  void aValueThatMayBeAGraphElementIsNotGuessedAt() {
    assertValid("MATCH (q:P) WITH collect(q) AS qs UNWIND qs AS x MATCH (x)-[:R]->() RETURN count(*) AS c");
    assertValid("MATCH (q:P) WITH collect(q) AS nodes UNWIND nodes AS q2 RETURN count(q2) AS c");
    assertValid("MATCH (a:P) UNWIND [a] AS x MATCH (x)-[:R]->() RETURN count(*) AS c");
    assertValid("MATCH (a:P) WITH max(a) AS x MATCH (x)-[:R]->() RETURN count(*) AS c");
  }

  /** A null is as good a node as a value, and a parenthesized variable is a Boolean: Neo4j answers all of these. */
  @Test
  void aNullListAnEmptyListAndAParenthesizedBooleanStayValid() {
    assertValid("UNWIND [null] AS x MATCH (x:P) RETURN count(*) AS c");
    assertValid("UNWIND [null, null] AS x MATCH (x:P) RETURN count(*) AS c");
    assertValid("UNWIND [] AS x MATCH (x:P) RETURN count(*) AS c");
    assertValid("UNWIND [null] AS x WITH x WHERE (x)-->() RETURN count(*) AS c");
    assertValid("WITH null AS x MATCH (x:P) RETURN count(*) AS c");
    assertValid("WITH true AS flag WHERE (flag) RETURN flag AS f");
    assertValid("UNWIND [true] AS flag WITH flag WHERE (flag) RETURN flag AS f");
  }

  @Test
  void usingTheValueAsAValueAndRebindingTheNameAfterItIsGoneStayValid() {
    assertValid("UNWIND [1, 2] AS x MATCH (a:P) WHERE a.id = x RETURN count(*) AS c");
    assertValid("UNWIND range(1, 3) AS i MATCH (n:P {id: i}) RETURN count(*) AS c");
    assertValid("UNWIND [1] AS x WITH x AS y MATCH (a:P) WHERE a.id = y RETURN count(*) AS c");
    assertValid("UNWIND [1, 2] AS x UNWIND [3] AS y RETURN x + y AS s");
    assertValid("UNWIND [1, 2] AS x WITH x MATCH (a:P) WHERE a.id = x RETURN count(*) AS c");
    assertValid("UNWIND [1, 2] AS x MATCH (a:P) WHERE EXISTS { MATCH (b:P) WHERE b.id = x } RETURN count(*) AS c");
    assertValid("UNWIND [1, 2] AS x MATCH (a:P) WHERE EXISTS { MATCH (x2:P)-[:R]->() WHERE x2.id = x } RETURN count(*) AS c");
    assertValid("UNWIND [1, 2] AS x MATCH (a:P) RETURN [(a)-[:R]->(b) | b.id + x] AS l");
    assertValid("MATCH (q:P) WITH count(q) AS n MATCH (m:P) WHERE m.id < n RETURN count(*) AS c");
    assertValid("MATCH (q:P) WITH collect(q.id) AS ids MATCH (m:P) WHERE m.id IN ids RETURN count(*) AS c");
    assertValid("MATCH (a:P) WITH a, count(*) AS n MATCH (a)-[:R]->(b) RETURN count(*) AS c");
    assertValid("UNWIND [1] AS x WITH 1 AS one MATCH (x:P) RETURN count(*) AS c");
    assertValid("MATCH (a:P) WITH collect(a) AS x WITH size(x) AS x MATCH (n:P) RETURN count(n) AS c");
  }

  @Test
  void aCallBodyThatDoesNotImportTheNameBindsItsOwn() {
    assertValid("UNWIND [1, 2] AS x CALL { MATCH (x:P) RETURN count(*) AS m } RETURN count(*) AS c");
    assertValid("UNWIND [1, 2] AS x CALL () { MATCH (x:P) RETURN count(*) AS m } RETURN count(*) AS c");
    assertValid("UNWIND [1, 2] AS x CALL { WITH x RETURN x + 1 AS y } RETURN y");
    assertValid("UNWIND [1, 2] AS x CALL { MATCH (a:P) WHERE EXISTS { MATCH (x)-[:R]->() } RETURN count(*) AS m } RETURN count(*) AS c");
  }

  private void assertRefused(final String query) {
    assertThatThrownBy(() -> explain(query)).as(query).isInstanceOf(CommandParsingException.class)
        .hasMessageMatching("(?s).*(VariableTypeConflict|VariableAlreadyBound).*");
  }

  private void assertValid(final String query) {
    assertThatCode(() -> explain(query)).as(query).doesNotThrowAnyException();
  }

  private void explain(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      while (rs.hasNext())
        rs.next();
    }
  }
}
