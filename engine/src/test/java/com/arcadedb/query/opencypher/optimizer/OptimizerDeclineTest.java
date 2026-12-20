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
package com.arcadedb.query.opencypher.optimizer;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Why the openCypher optimizer has no plan for a statement its gate accepted (#15724). */
class OptimizerDeclineTest extends TestHelper {

  @BeforeEach
  void schema() {
    database.getSchema().createVertexType("A");
    database.getSchema().createVertexType("B");
    database.getSchema().createEdgeType("R");
  }

  static Stream<Arguments> declines() {
    return Stream.of(//
        Arguments.of("MATCH (a)<-[:R]-(b)<-[:R]-(c) RETURN a, b, c", null),//
        Arguments.of("MATCH (:A)-[:R]->(:B) RETURN 1", null),//
        Arguments.of("MATCH (:A)-[:R]->(:B) WHERE false RETURN 1", null),//
        Arguments.of("MATCH (n) RETURN n", null),//
        Arguments.of("MATCH (), () RETURN 1", null),//
        Arguments.of("MATCH (a:A)-[:R]->(b:B), (c) RETURN c", null),//
        Arguments.of("MATCH (a:A)-[:R]->(b:A|B) RETURN b", null),//
        Arguments.of("MATCH (a:A)-[:R]->(b), (a:B) RETURN b", OptimizerDecline.UNREPRESENTABLE_LABEL_SET),//
        Arguments.of("MATCH (a:A)-[:R]->(b) RETURN b", null),//
        Arguments.of("MATCH (a:A)-[:R]->(b:B) RETURN a, b", null));
  }

  @ParameterizedTest
  @MethodSource("declines")
  void optimizerNamesWhyItHasNoPlan(final String query, final OptimizerDecline expected) {
    final CypherOptimizer optimizer = new CypherOptimizer((DatabaseInternal) database, new Cypher25AntlrParser().parse(query), Map.of());
    if (expected == null)
      assertThat(optimizer.optimize()).as(query).isNotNull();
    else
      assertThat(optimizer.optimize()).as(query).isNull();
    assertThat(optimizer.getDecline()).as(query).isEqualTo(expected);
  }
}
