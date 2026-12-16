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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node label that names an EDGE type matches no node. The count push-down walked the type of the central node and cast each of
 * its records to a vertex, so with an edge type there it failed with "Cannot cast the edge ... to a vertex" instead of answering
 * 0, as the plain plan and Neo4j do (issue #14076).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherCountPushDownEdgeTypeLabelTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("A");
    database.getSchema().createEdgeType("R");
    database.getSchema().createEdgeType("S");
    database.getSchema().createEdgeType("T");
    database.transaction(() -> {
      database.command("opencypher", "UNWIND range(0, 29) AS i CREATE (:A {id: i})");
      database.command("opencypher",
          "MATCH (a:A), (b:A) WHERE b.id = (a.id + 1) % 30 CREATE (a)-[:R]->(b), (a)-[:S]->(b), (a)-[:T]->(b)");
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:T) OPTIONAL MATCH (a)-[:R]->(b) RETURN count(*) AS c",
      "MATCH (a:T) OPTIONAL MATCH (a)-[:NO_SUCH]->(m:T) RETURN count(*) AS c",
      "MATCH (a:T)-[:R]->(b), (a)-[:S]->(c) RETURN count(*) AS c",
      "MATCH (a:T) WITH a MATCH (a)-[:R]->(b) RETURN count(*) AS c",
      "MATCH (a:R)-[:S]->(b), (a)-[:T]->(c) RETURN count(*) AS c",
      "MATCH (a:T) RETURN count(*) AS c" })
  void anEdgeTypeAsTheCentralLabelCountsNothing(final String query) {
    assertThat(count(query)).as(query).isZero();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[:R]->(b:T), (a)-[:S]->(c) RETURN count(*) AS c",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b:T) RETURN count(b) AS c" })
  void anEdgeTypeAsAnEndpointLabelMatchesNoNode(final String query) {
    assertThat(count(query)).as(query).isZero();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN count(*) AS c",
      "MATCH (a:A)-[:R]->(b), (a)-[:S]->(c) RETURN count(*) AS c",
      "MATCH (a:A) WITH a MATCH (a)-[:R]->(b) RETURN count(*) AS c" })
  void aVertexTypeStillCounts(final String query) {
    assertThat(count(query)).as(query).isEqualTo(30L);
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
