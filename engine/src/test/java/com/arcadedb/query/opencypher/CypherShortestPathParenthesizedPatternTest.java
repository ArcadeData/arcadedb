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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code shortestPath(((a)-[:K*]-(b)))} as an expression: the pattern element is a parenthesised path with no node pattern of its own, and
 * the first node was read from an empty list (an IndexOutOfBoundsException reported as "Failed to parse Cypher query"). Neo4j refuses it
 * with a message that says what shortestPath() takes (issue #14832). The refusal is the one of every parenthesized path inside
 * shortestPath()/allShortestPaths() (issue #14037): these are the shapes where the element holds nothing else.
 */
class CypherShortestPathParenthesizedPatternTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("P");
    database.getSchema().createEdgeType("K");
    database.transaction(() -> database.command("opencypher", "CREATE (:P {n: 1})-[:K]->(:P {n: 2})").close());
  }

  @ParameterizedTest
  @ValueSource(strings = { "MATCH (a:P {n: 1}), (b:P {n: 2}) RETURN shortestPath(((a)-[:K*]-(b))) AS p",
      "MATCH (a:P {n: 1}), (b:P {n: 2}) RETURN allShortestPaths(((a)-[:K*]-(b))) AS p",
      // No node pattern anywhere, not even inside the parentheses
      "RETURN allShortestPaths(((  )))" })
  void aParenthesizedPathInTheExpressionIsRefusedWithAMessage(final String statement) {
    assertThatThrownBy(() -> database.query("opencypher", statement).close()).isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("single relationship");
  }

  @Test
  void theUnparenthesizedExpressionStillWorks() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (a:P {n: 1}), (b:P {n: 2}) RETURN length(shortestPath((a)-[:K*]-(b))) AS l")) {
      assertThat(rs.next().<Number>getProperty("l").intValue()).isEqualTo(1);
    }
  }
}
