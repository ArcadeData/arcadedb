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
package com.arcadedb.graph.olap;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * Regression for #14351: an edge type named twice in one request ({@code -[:E|E]->} in Cypher, {@code out('E','E')} in SQL) is
 * one set of edges. A Graph Analytical View resolved the request into a set only when one of its types had a sub-type, so a
 * request repeating a type without sub-types walked the same slice twice and answered every edge twice, while the record path
 * answered each edge once.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class GavRepeatedEdgeTypeTest extends TestHelper {
  private static final String[] QUERIES = {
      "opencypher:MATCH (a:V)-[:E|E]->(b) RETURN count(*) AS c",
      "opencypher:MATCH (a:V)-[:E|E]->(b) RETURN count(b.id) AS c",
      "opencypher:MATCH (a:V {id: 1})-[:E|E]->(b) RETURN count(b.id) AS c",
      "opencypher:MATCH (a:V {id: 1})<-[:E|E]-(b) RETURN count(b.id) AS c",
      "opencypher:MATCH (a:V {id: 1})-[:E|E*1..3]->(b) RETURN count(b.id) AS c",
      "sql:SELECT out('E', 'E').size() AS c FROM V WHERE id = 1",
      "sql:SELECT in('E', 'E').size() AS c FROM V WHERE id = 3",
      "sql:SELECT both('E', 'E').size() AS c FROM V WHERE id = 2" };

  // Regression: #14351
  @Test
  void anEdgeTypeNamedTwiceAnswersEachEdgeOnceWhenAViewServesIt() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE EDGE TYPE E").close();
    for (int i = 1; i <= 3; i++)
      write("INSERT INTO V SET id = " + i);
    write("CREATE EDGE E FROM (SELECT FROM V WHERE id = 1) TO (SELECT FROM V WHERE id = 2)");
    write("CREATE EDGE E FROM (SELECT FROM V WHERE id = 1) TO (SELECT FROM V WHERE id = 3)");
    write("CREATE EDGE E FROM (SELECT FROM V WHERE id = 2) TO (SELECT FROM V WHERE id = 3)");

    final Map<String, Long> onRecords = new LinkedHashMap<>();
    for (final String query : QUERIES)
      onRecords.put(query, count(query));
    assertThat(onRecords.get(QUERIES[0])).as("the records answer each E edge once").isEqualTo(3L);
    assertThat(onRecords.get(QUERIES[5])).isEqualTo(2L);

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW G VERTEX TYPES (V) EDGE TYPES (E) UPDATE MODE SYNCHRONOUS").close();
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "G");
    assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();

    final RID first;
    try (final ResultSet rs = database.query("sql", "SELECT FROM V WHERE id = 1")) {
      first = rs.next().getIdentity().get();
    }
    assertSoftly(softly -> {
      for (final String query : QUERIES)
        softly.assertThat(count(query)).as("view ready: " + query).isEqualTo(onRecords.get(query));
      softly.assertThat(view.resolveEdgeTypes("E", "E")).containsExactly("E");
      softly.assertThat(view.getNeighborIds(view.getNodeId(first), Vertex.DIRECTION.OUT, "E", "E")).hasSize(2);
    });
  }

  private long count(final String query) {
    final int colon = query.indexOf(':');
    try (final ResultSet rs = database.query(query.substring(0, colon), query.substring(colon + 1))) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private void write(final String statement) {
    database.transaction(() -> database.command("sql", statement).close());
  }
}
