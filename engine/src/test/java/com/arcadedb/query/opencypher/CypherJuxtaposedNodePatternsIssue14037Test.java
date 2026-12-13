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

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14037: two node patterns written next to each other, {@code (a) (b)}, are a syntax error as in Neo4j 5.26.33 (where every statement below was run), instead
 * of the second node being dropped silently with the properties and labels it carried.
 */
class CypherJuxtaposedNodePatternsIssue14037Test extends TestHelper {
  @Override
  protected void beginTest() {
    run("CREATE (:JXA {a: 1})-[:JXR]->(:JXB {b: 2})");
  }

  @Test
  void twoNodePatternsNextToEachOtherAreRefusedInEveryClause() {
    for (final String statement : new String[] { "MATCH (a:JXA) (b:JXB) RETURN count(*) AS c", "MATCH (a:JXA)(b:JXB) RETURN a.a AS x, b.b AS y",
        "MATCH p = (a:JXA) (b:JXB) RETURN count(p) AS c", "OPTIONAL MATCH (a:JXA) (b:JXB) RETURN count(*) AS c", "CREATE (a:JXE {a: 5}) (b:JXF {a: 6})",
        "MERGE (a:JXG {a: 1}) (b:JXH {a: 2}) RETURN count(*) AS c", "MATCH (a:JXA)-[:JXR]->(b:JXB) (c:JXC) RETURN count(*) AS c",
        "MATCH (a:JXA) (b:JXB)-[:JXR]->(c) RETURN count(*) AS c", "MATCH (a:JXA) (b:JXB) (c:JXC) RETURN count(*) AS c",
        "MATCH p = shortestPath((a:JXA)-[:JXR]->(b:JXB) (c)) RETURN count(p) AS c", "MATCH p = allShortestPaths((a:JXA)-[:JXR]->(b:JXB) (c)) RETURN count(p) AS c" })
      assertThatThrownBy(() -> run(statement)).as(statement).hasMessageContaining("Juxtaposition");
    assertThat(run("MATCH (n) WHERE n:JXE OR n:JXF OR n:JXG OR n:JXH RETURN count(n) AS c")).isEqualTo(0L);
  }

  @Test
  void aParenthesizedPathInsideShortestPathIsRefusedNotDiscarded() {
    for (final String statement : new String[] { "RETURN shortestPath((a:JXA)-[:JXR]->(b:JXB) ((c) (d))) AS c",
        "RETURN shortestPath((a:JXA)-[:JXR]->(b:JXB) ((c)-[:JXR]->(d))) AS c", "RETURN allShortestPaths((a:JXA)-[:JXR]->(b:JXB) ((c)-[:JXR]->(d))) AS c",
        "RETURN shortestPath((a:JXA) ((c)-[:JXR]->(d)){1,2} (b:JXB)) AS c" })
      assertThatThrownBy(() -> run(statement)).as(statement).hasMessageContaining("parenthesized or quantified path pattern");
  }

  @Test
  void aShortestPathWithoutJuxtapositionStillRuns() {
    assertThat(run("MATCH (a:JXA), (b:JXB) RETURN length(shortestPath((a)-[:JXR*]->(b))) AS c")).isEqualTo(1L);
    assertThat(run("MATCH p = shortestPath((a:JXA)-[:JXR*]->(b:JXB)) RETURN length(p) AS c")).isEqualTo(1L);
  }

  @Test
  void commasAndQuantifiedPathPatternsStayValid() {
    assertThat(run("MATCH (a:JXA), (b:JXB) RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(run("MATCH (a:JXA) ((x)-[:JXR]->(y)){0,2} (b:JXB) RETURN count(*) AS c")).isEqualTo(1L);
  }

  private Object run(final String statement) {
    final Object[] answer = new Object[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", statement, Map.of())) {
        if (rs.hasNext())
          answer[0] = rs.next().getProperty("c");
      }
    });
    return answer[0] instanceof Number number ? (Object) number.longValue() : answer[0];
  }
}
