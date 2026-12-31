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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Relationship uniqueness holds for the relationships of a quantified path pattern whose inner relationship has no variable: a
 * later group or hop of the same MATCH used to find none of them on the row and walked the same edge again (issue #14097).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherQuantifiedPathAnonymousRelationshipUniquenessTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("N");
    database.getSchema().createEdgeType("R");
  }

  private void oneEdge() {
    database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 0})-[:R]->(:N {id: 1})"));
  }

  @Test
  void aSecondGroupDoesNotReuseTheEdgeOfAnAnonymousFirstGroup() {
    oneEdge();
    assertThat(count("MATCH (a:N {id: 0}) ((x)-[:R]-(y)){1} (b) ((u)-[:R]-(v)){1} (c) RETURN count(*) AS n")).isZero();
    // named, the same answer
    assertThat(count("MATCH (a:N {id: 0}) ((x)-[r1:R]-(y)){1} (b) ((u)-[:R]-(v)){1} (c) RETURN count(*) AS n")).isZero();
  }

  @Test
  void aLaterHopDoesNotReuseTheEdgeOfAnAnonymousGroup() {
    oneEdge();
    assertThat(rows("MATCH (a:N {id: 0}) ((x)-[:R]-(y)){1} (b)-[:R]-(c) RETURN c.id AS id")).isEmpty();
    assertThat(rows("MATCH p = (a:N {id: 0}) ((x)-[:R]-(y)){1} (b) ((u)-[:R]-(v)){1} (c) RETURN length(p) AS l")).isEmpty();
  }

  @Test
  void separateClausesStillShareNothing() {
    oneEdge();
    assertThat(rows("MATCH (a:N {id: 0}) ((x)-[:R]-(y)){1} (b) MATCH (b)-[:R]-(c) RETURN c.id AS id")).singleElement()
        .satisfies(row -> assertThat(row.<Number>getProperty("id").longValue()).isEqualTo(0L));
  }

  @Test
  void aSelfLoopIsWalkedOnceAcrossTwoAnonymousGroups() {
    database.transaction(() -> database.command("opencypher", "CREATE (a:N {id: 0})-[:R]->(a)"));
    assertThat(count("MATCH (a:N) ((x)-[:R]->(y)){1} (b) ((u)-[:R]->(v)){1} (c) RETURN count(*) AS n")).isZero();
  }

  @Test
  void anonymousAndNamedGroupsAnswerAlikeOnALargerGraph() {
    database.transaction(() -> {
      database.command("opencypher", "UNWIND range(0, 4) AS i CREATE (:N {id: i})");
      // a self loop, parallel edges and a 2-cycle
      for (final int[] e : new int[][] { { 0, 0 }, { 0, 1 }, { 0, 1 }, { 1, 0 }, { 1, 2 }, { 2, 3 }, { 3, 1 }, { 2, 4 }, { 4, 4 },
          { 4, 0 }, { 3, 3 } })
        database.command("opencypher", "MATCH (a:N {id: $f}), (b:N {id: $t}) CREATE (a)-[:R]->(b)", "f", e[0], "t", e[1]);
    });

    final long named = count("MATCH (a:N {id:0}) ((x)-[r1:R]->(y)){1,2} (b) ((u)-[r2:R]->(v)){1,2} (c) RETURN count(*) AS n");
    assertThat(named).isPositive();
    assertThat(count("MATCH (a:N {id:0}) ((x)-[:R]->(y)){1,2} (b) ((u)-[:R]->(v)){1,2} (c) RETURN count(*) AS n")).isEqualTo(named);
    assertThat(count("MATCH (a:N {id:0}) ((x)-[r1:R]->(y)){1,2} (b) ((u)-[:R]->(v)){1,2} (c) RETURN count(*) AS n")).isEqualTo(named);

    final long namedHop = count("MATCH (a:N {id:0}) ((x)-[r1:R]->(y)){1,2} (b)-[:R]->(c) RETURN count(*) AS n");
    assertThat(count("MATCH (a:N {id:0}) ((x)-[:R]->(y)){1,2} (b)-[:R]->(c) RETURN count(*) AS n")).isEqualTo(namedHop);
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return ((Number) rs.next().getProperty("n")).longValue();
    }
  }

  private List<Result> rows(final String query) {
    final List<Result> result = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        result.add(rs.next());
    }
    return result;
  }
}
