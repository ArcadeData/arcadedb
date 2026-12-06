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

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14182: {@code CREATE p = (a:A {num: 1})} bound the path variable to null when the pattern has no relationship, where
 * Neo4j binds the path of the one created node.
 */
class CypherCreateSingleNodePathIssue14182Test extends TestHelper {
  @Test
  void aSingleNodePathIsBoundByCreate() {
    database.getSchema().createVertexType("A");
    database.begin();
    final ResultSet rs = database.command("opencypher", "CREATE p = (a:A {num: 1}) RETURN length(p) AS len, size(nodes(p)) AS n, nodes(p)[0].num AS num");
    assertThat(rs.hasNext()).isTrue();
    final Result row = rs.next();
    assertThat(((Number) row.getProperty("len")).longValue()).isZero();
    assertThat(((Number) row.getProperty("n")).longValue()).isEqualTo(1L);
    assertThat(((Number) row.getProperty("num")).longValue()).isEqualTo(1L);
    database.commit();
    assertThat(database.countType("A", true)).isEqualTo(1L);
  }

  @Test
  void theSingleNodePathIsReadableAfterAWith() {
    database.getSchema().createVertexType("A");
    database.begin();
    final ResultSet rs = database.command("opencypher", "UNWIND [1, 2] AS i CREATE p = (a:A {num: i}) WITH p, i RETURN i, size(nodes(p)) AS n ORDER BY i");
    final List<Result> rows = rs.stream().toList();
    database.commit();
    assertThat(rows).hasSize(2);
    for (final Result row : rows)
      assertThat(((Number) row.getProperty("n")).longValue()).isEqualTo(1L);
  }

  @Test
  void aPathWithARelationshipIsStillBound() {
    database.getSchema().createVertexType("A");
    database.getSchema().createEdgeType("R");
    database.begin();
    final ResultSet rs = database.command("opencypher", "CREATE p = (a:A)-[:R]->(b:A) RETURN length(p) AS len");
    final Result row = rs.next();
    database.commit();
    assertThat(((Number) row.getProperty("len")).longValue()).isEqualTo(1L);
  }
}
