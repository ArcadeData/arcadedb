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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14076: a node pattern whose label names an EDGE type (the vertex and edge types share one namespace) made the count push-down
 * fail with a {@code ClassCastException} in four statement shapes, where every other plan answers 0, as Neo4j does: no node carries the
 * label. Every expectation is what Neo4j 5.26 answers.
 */
class CypherCountPushDownEdgeTypeLabelIssue14076Test extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "UNWIND range(0, 9) AS i CREATE (:A {id: i})"));
    database.transaction(() -> {
      database.command("opencypher", "MATCH (a:A), (b:A) WHERE a.id < b.id AND (a.id * 7 + b.id) % 5 = 0 CREATE (a)-[:R {w: b.id - a.id}]->(b)");
      database.command("opencypher", "MATCH (a:A), (b:A) WHERE a.id = b.id + 1 AND a.id % 3 = 0 CREATE (a)-[:S]->(b), (b)-[:T]->(b)");
    });
  }

  @Test
  void anOptionalMatchAfterAnEdgeTypeLabelCountsNothing() {
    for (final String label : new String[] { "T", "R", "S" }) {
      assertThat(count("MATCH (a:" + label + ") OPTIONAL MATCH (a)-[:R]->(b) RETURN count(*) AS c")).as(label).isZero();
      assertThat(count("MATCH (a:" + label + ") OPTIONAL MATCH (a)-[:NO_SUCH]->(m:" + label + ") RETURN count(*) AS c")).as(label).isZero();
    }
  }

  @Test
  void aStarOfHopsFromAnEdgeTypeLabelCountsNothing() {
    for (final String label : new String[] { "T", "R", "S" })
      assertThat(count("MATCH (a:" + label + ")-[:R]->(b), (a)-[:S]->(c) RETURN count(*) AS c")).as(label).isZero();
  }

  @Test
  void aMatchAfterAWithOnAnEdgeTypeLabelCountsNothing() {
    for (final String label : new String[] { "T", "R", "S" })
      assertThat(count("MATCH (a:" + label + ") WITH a MATCH (a)-[:R]->(b) RETURN count(*) AS c")).as(label).isZero();
  }

  @Test
  void theShapesThatAlreadyAnsweredStillDo() {
    assertThat(count("MATCH (a:T) RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (a:T)-[:R]->(b) RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (a:T) WHERE NOT (a)-[:R]->() RETURN count(*) AS c")).isZero();
    assertThat(count("MATCH (a:T) RETURN COUNT { (a)-[:R]->() } AS c UNION ALL MATCH (a:A) RETURN count(*) AS c")).isEqualTo(10L);
  }

  @Test
  void theVertexLabelsKeepTheirCounts() {
    // the edges R go from a lower id to a higher one when (a.id * 7 + b.id) % 5 = 0
    final long optional = count("MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN count(*) AS c");
    final long plain = count("MATCH (a:A)-[:R]->(b) RETURN count(*) AS c");
    assertThat(plain).isPositive();
    assertThat(optional).isGreaterThanOrEqualTo(plain);
    assertThat(count("MATCH (a:A)-[:R]->(b), (a)-[:S]->(c) RETURN count(*) AS c")).isGreaterThanOrEqualTo(0L);
    assertThat(count("MATCH (a:A) WITH a MATCH (a)-[:R]->(b) RETURN count(*) AS c")).isEqualTo(plain);
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      long last = -1;
      while (rs.hasNext())
        last = rs.next().<Number>getProperty("c").longValue();
      return last;
    }
  }
}
