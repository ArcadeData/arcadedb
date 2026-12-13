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
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13268: a lookup of relationships by an indexed property through an UNDIRECTED pattern never sought the relationship index:
 * {@code MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity) WHERE e.uuid IN $ids} scanned every Entity and expanded every edge, where the
 * directed spelling seeks the index. The seek now answers the undirected hop too, binding each edge it finds in both orders of its
 * endpoints and a self-loop once, as the expansion does. Every statement is checked against the same statement written so that no
 * index can answer it ({@code e.uuid + ''}), which the expansion answers.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherUndirectedRelationshipIndexSeekIssue13268Test extends TestHelper {
  private static final int VERTICES = 200;
  private static final int EDGES    = 1_000;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE INDEX entity_uuid IF NOT EXISTS FOR (n:Entity) ON (n.uuid)");
      database.command("opencypher", "CREATE INDEX relates_uuid IF NOT EXISTS FOR ()-[e:RELATES_TO]-() ON (e.uuid)");
    });
    database.transaction(() -> database.command("opencypher",
        "UNWIND range(1, $n) AS i CREATE (:Entity {uuid: 'v' + toString(i)})", Map.of("n", VERTICES)));
    database.transaction(() -> database.command("opencypher",
        "UNWIND range(1, $e) AS i MATCH (s:Entity {uuid: 'v' + toString(1 + i % $v)}), (t:Entity {uuid: 'v' + toString(1 + (i * 7 + 1) % $v)}) "
            + "CREATE (s)-[:RELATES_TO {uuid: 'e' + toString(i)}]->(t)", Map.of("e", EDGES, "v", VERTICES)));
    database.transaction(() -> {
      // a self-loop, and edges to and from a vertex of another label
      database.command("opencypher", "MATCH (s:Entity {uuid: 'v5'}) CREATE (s)-[:RELATES_TO {uuid: 'loop'}]->(s)");
      database.command("opencypher",
          "MATCH (s:Entity {uuid: 'v1'}) CREATE (s)-[:RELATES_TO {uuid: 'toOther'}]->(:Other {uuid: 'o1'})");
      database.command("opencypher",
          "MATCH (s:Entity {uuid: 'v2'}) CREATE (s)<-[:RELATES_TO {uuid: 'fromOther'}]-(:Other {uuid: 'o2'})");
    });
  }

  @Test
  void theCostBasedPlanSeeksTheIndexAndBindsBothOrders() {
    final Map<String, Object> params = Map.of("ids", List.of("e10", "e500", "loop", "toOther", "fromOther", "missing"));
    final String query = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity) WHERE e.uuid IN $ids RETURN n.uuid + '-' + e.uuid + '-' + m.uuid AS r";

    final List<String> rows = new ArrayList<>();
    final String plan = run(query, params, rows);
    assertThat(plan).contains("EdgeIndexSeek").doesNotContain("NodeByLabelScan");
    // two orders of each edge between two Entity vertices, a self-loop once, none for an edge to another label
    assertThat(rows).hasSize(5).containsExactlyInAnyOrderElementsOf(expected(query, params));
    assertThat(rows).contains("v5-loop-v5");
  }

  @Test
  void aDistinctProjectionAnswersEachEdgeOnce() {
    final Map<String, Object> params = Map.of("ids", List.of("e10", "e11", "e12", "loop"));
    final String query = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity) WHERE e.uuid IN $ids RETURN DISTINCT e.uuid AS r";
    final List<String> rows = new ArrayList<>();
    assertThat(run(query, params, rows)).contains("EdgeIndexSeek");
    assertThat(rows).containsExactlyInAnyOrder("e10", "e11", "e12", "loop");
  }

  @Test
  void anEndpointLabelIsCheckedInEachOrder() {
    // enough vertices of the other label that a scan of it is no cheaper start than the seek
    database.transaction(() -> database.command("opencypher", "UNWIND range(1, $n) AS i CREATE (:Other {uuid: 'x' + toString(i)})",
        Map.of("n", VERTICES)));
    final Map<String, Object> params = Map.of("ids", List.of("toOther", "fromOther", "e10"));
    final String query = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Other) WHERE e.uuid IN $ids RETURN n.uuid + '-' + e.uuid + '-' + m.uuid AS r";
    final List<String> rows = new ArrayList<>();
    assertThat(run(query, params, rows)).contains("EdgeIndexSeek");
    assertThat(rows).containsExactlyInAnyOrder("v1-toOther-o1", "v2-fromOther-o2");
    assertThat(rows).containsExactlyInAnyOrderElementsOf(expected(query, params));
  }

  @Test
  void anEqualityAndAnInlineMapSeekToo() {
    final String byWhere = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity) WHERE e.uuid = $u RETURN n.uuid + '-' + m.uuid AS r";
    final List<String> rows = new ArrayList<>();
    assertThat(run(byWhere, Map.of("u", "e10"), rows)).contains("EdgeIndexSeek");
    assertThat(rows).containsExactlyInAnyOrderElementsOf(expected(byWhere, Map.of("u", "e10"))).hasSize(2);

    rows.clear();
    assertThat(run("MATCH (n)-[e:RELATES_TO {uuid: $u}]-(m) RETURN n.uuid + '-' + m.uuid AS r", Map.of("u", "e10"), rows))
        .contains("MATCH EDGE BY INDEX");
    assertThat(rows).containsExactlyInAnyOrderElementsOf(expected(byWhere, Map.of("u", "e10")));
  }

  @Test
  void theStepByStepPlanSeeksTheUndirectedHopToo() {
    // anonymous endpoints: the step-by-step plan seeds the pattern from the index
    final Map<String, Object> params = Map.of("ids", List.of("e10", "loop", "toOther"));
    final String query = "MATCH (n)-[e:RELATES_TO]-(m) WHERE e.uuid IN $ids RETURN n.uuid + '-' + e.uuid + '-' + m.uuid AS r";
    final List<String> rows = new ArrayList<>();
    assertThat(run(query, params, rows)).contains("MATCH EDGE BY INDEX");
    assertThat(rows).hasSize(5).containsExactlyInAnyOrderElementsOf(expected(query, params));
  }

  @Test
  void aRepeatedEndpointVariableFindsTheSelfLoopOnce() {
    final Map<String, Object> params = Map.of("ids", List.of("e10", "loop"));
    final String query = "MATCH (n)-[e:RELATES_TO]-(n) WHERE e.uuid IN $ids RETURN n.uuid + '-' + e.uuid AS r";
    final List<String> rows = new ArrayList<>();
    run(query, params, rows);
    assertThat(rows).containsExactly("v5-loop");
    assertThat(rows).containsExactlyInAnyOrderElementsOf(expected(query, params));
  }

  @Test
  void aCountAndALongerPatternAgreeWithTheExpansion() {
    final Map<String, Object> params = Map.of("ids", List.of("e10", "e20", "loop"));
    final String count = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity) WHERE e.uuid IN $ids RETURN toString(count(*)) AS r";
    final List<String> rows = new ArrayList<>();
    run(count, params, rows);
    assertThat(rows).containsExactlyElementsOf(expected(count, params)).containsExactly("5");

    rows.clear();
    final String longer = "MATCH (n:Entity)-[e:RELATES_TO]-(m:Entity)-[f:RELATES_TO]->(o:Entity) WHERE e.uuid IN $ids "
        + "RETURN n.uuid + '-' + e.uuid + '-' + m.uuid + '-' + f.uuid + '-' + o.uuid AS r";
    assertThat(run(longer, params, rows)).contains("EdgeIndexSeek");
    assertThat(rows).isNotEmpty().containsExactlyInAnyOrderElementsOf(expected(longer, params));
  }

  /** The rows of the statement with its relationship predicate written so that no index can answer it: what the expansion answers. */
  private List<String> expected(final String query, final Map<String, Object> params) {
    final String unseekable = query.replace("e.uuid IN $ids", "e.uuid + '' IN $ids").replace("e.uuid = $u", "e.uuid + '' = $u");
    assertThat(unseekable).isNotEqualTo(query);
    final List<String> rows = new ArrayList<>();
    final String plan = run(unseekable, params, rows);
    assertThat(plan).doesNotContain("EdgeIndexSeek").doesNotContain("MATCH EDGE BY INDEX");
    return rows;
  }

  private String run(final String query, final Map<String, Object> params, final List<String> rows) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query, params)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getProperty("r"));
      }
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }
}
