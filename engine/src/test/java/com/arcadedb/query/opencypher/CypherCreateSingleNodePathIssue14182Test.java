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
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14182: {@code CREATE p = (a:A {num: 1})} binds the path variable to the one-node path, as a pattern with a
 * relationship does and as Neo4j does, instead of leaving it null.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherCreateSingleNodePathIssue14182Test extends TestHelper {

  @Test
  void singleNodePathIsBound() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "CREATE p = (a:A {num: 1}) RETURN p, length(p) AS len, nodes(p) AS ns, a")) {
        final Result row = rs.next();
        final Object p = row.getProperty("p");
        assertThat(p).isInstanceOf(TraversalPath.class);
        final TraversalPath path = (TraversalPath) p;
        assertThat(path.length()).isEqualTo(0);
        final Vertex a = row.getProperty("a");
        assertThat(path.getStartVertex().getIdentity()).isEqualTo(a.getIdentity());
        assertThat(row.<Number>getProperty("len").longValue()).isEqualTo(0L);
        final List<?> nodes = row.getProperty("ns");
        assertThat(nodes).hasSize(1);
        assertThat(((Vertex) nodes.getFirst()).getIdentity()).isEqualTo(a.getIdentity());
        assertThat(rs.hasNext()).isFalse();
      }
    });
  }

  @Test
  void singleNodePathIsBoundThroughWith() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "CREATE p = (a:A {num: 2}) WITH p RETURN size(nodes(p)) AS n")) {
        assertThat(rs.next().<Number>getProperty("n").longValue()).isEqualTo(1L);
      }
    });
  }

  @Test
  void singleNodePathIsBoundPerUnwoundRow() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "UNWIND [1, 2, 3] AS i CREATE p = (:A {num: i}) RETURN length(p) AS len, nodes(p)[0].num AS num ORDER BY num")) {
        for (int i = 1; i <= 3; i++) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("len").longValue()).isEqualTo(0L);
          assertThat(row.<Number>getProperty("num").intValue()).isEqualTo(i);
        }
        assertThat(rs.hasNext()).isFalse();
      }
    });
  }

  @Test
  void pathWithRelationshipIsStillBound() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "CREATE p = (a:A {num: 3})-[:R]->(b:A {num: 4}) RETURN length(p) AS len")) {
        assertThat(rs.next().<Number>getProperty("len").longValue()).isEqualTo(1L);
      }
    });
  }
}
