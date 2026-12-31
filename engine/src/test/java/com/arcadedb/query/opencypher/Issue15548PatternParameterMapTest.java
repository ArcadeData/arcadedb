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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15548: a parameter map written as the property map of a pattern inside an expression ({@code [(a)-[:E $props]->(b) | b]},
 * {@code WHERE (a)-[:E $props]->()}) was ignored, so the pattern matched every relationship and node its labels allowed. Neo4j checks
 * the pattern of a comprehension and of a pattern predicate as a MATCH pattern and refuses the map at compile time ("Parameter maps
 * cannot be used in MATCH patterns"), as ArcadeDB already does for MATCH and MERGE and as the TCK requires (Match2 [8],
 * InvalidParameterUse). The statement is now refused the same way, instead of answering the wrong rows.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15548PatternParameterMapTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (alice:P {name: 'Alice'}), (bob:P {name: 'Bob'}), (dave:P {name: 'Dave'}), "
            + "(alice)-[:E {w: 3}]->(bob), (alice)-[:E {w: 5}]->(dave)").close());
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // the reported shapes: the map on the relationship and on the end node of a pattern comprehension
      "MATCH (a:P {name: 'Alice'}) RETURN [(a)-[:E $props]->(b) | b.name] AS names",
      "MATCH (a:P {name: 'Alice'}) RETURN [(a)-[:E]->(b:P $props) | b.name] AS names",
      // the start node, and a comprehension that only counts
      "MATCH (a:P {name: 'Alice'}) RETURN [(x:P $props)-[:E]->(b) | b.name] AS names",
      "MATCH (a:P {name: 'Alice'}) RETURN size([(a)-[:E $props]->(b) | b]) AS n",
      // a pattern predicate is a pattern expression, checked as a MATCH pattern too
      "MATCH (a:P) WHERE (a)-[:E $props]->() RETURN a.name AS name",
      "MATCH (a:P) WHERE NOT (a)-[:E]->(:P $props) RETURN a.name AS name",
      "MATCH (a:P) RETURN exists((a)-[:E $props]->()) AS e",
      // the body of an EXISTS / COUNT / COLLECT subquery is a MATCH: its text fallback ran it with the map ignored
      "MATCH (a:P) WHERE EXISTS { (a)-[:E $props]->() } RETURN a.name AS name",
      "MATCH (a:P) WHERE EXISTS { MATCH (a)-[:E $props]->() } RETURN a.name AS name",
      "MATCH (a:P) RETURN COUNT { (a)-[:E $props]->() } AS c",
      "MATCH (a:P) RETURN COLLECT { MATCH (a)-[:E]->(b:P $props) RETURN b.name } AS names",
      // a subquery the boolean simplifier could drop is refused too
      "MATCH (a:P) WHERE true OR EXISTS { (a)-[:E $props]->() } RETURN a.name AS name" })
  void aParameterMapInAnExpressionPatternIsRefused(final String query) {
    assertThatThrownBy(() -> database.query("opencypher", query, Map.of("props", Map.of("w", 1))).close())
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("InvalidParameterUse");
  }

  /** The supported spelling: a literal map whose values are parameters, or the entries of a map parameter. */
  @Test
  void aLiteralMapOfParametersStillFilters() {
    assertThat(names("MATCH (a:P {name: 'Alice'}) RETURN [(a)-[:E {w: $w}]->(b) | b.name] AS names", Map.of("w", 1))).isEmpty();
    assertThat(names("MATCH (a:P {name: 'Alice'}) RETURN [(a)-[:E {w: $w}]->(b) | b.name] AS names", Map.of("w", 3)))
        .containsExactly("Bob");
    assertThat(names("MATCH (a:P {name: 'Alice'}) RETURN [(a)-[:E {w: $props.w}]->(b) | b.name] AS names",
        Map.of("props", Map.of("w", 5)))).containsExactly("Dave");
    assertThat(names("MATCH (a:P {name: 'Alice'}) RETURN [(a)-[:E]->(b:P {name: $props.name}) | b.name] AS names",
        Map.of("props", Map.of("name", "Bob")))).containsExactly("Bob");
  }

  /** CREATE is the one clause a parameter map is a property map in, and it keeps working. */
  @Test
  void aParameterMapInCreateIsStillAccepted() {
    database.transaction(() -> database.command("opencypher", "CREATE (n:P $props)", Map.of("props", Map.of("name", "Eve"))).close());
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:P {name: 'Eve'}) RETURN count(n) AS c")) {
      assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(1L);
    }
  }

  private List<Object> names(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      return rs.next().getProperty("names");
    }
  }
}
