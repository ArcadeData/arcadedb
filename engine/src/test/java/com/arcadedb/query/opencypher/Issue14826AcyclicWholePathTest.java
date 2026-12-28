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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14826: path mode {@code ACYCLIC} holds on the whole path, not
 * only inside one variable-length relationship. Fixed hops, a quantified group, several segments and a fixed hop over a self-loop
 * answer no path that repeats a vertex.
 * <p>
 * Graph: 0->1 (k0), 1->0 (k1), 1->2 (k2), 2->1 (k3), and a self-loop 3->3 (k9) on a node of its own.
 */
class Issue14826AcyclicWholePathTest extends TestHelper {
  private static final String IDS = " RETURN [x IN nodes(p) | x.id] AS ids";

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:N {id:0}), (:N {id:1}), (:N {id:2}), (:N {id:3})");
      database.command("opencypher", "MATCH (a:N {id:0}), (b:N {id:1}) CREATE (a)-[:A {k:0}]->(b)");
      database.command("opencypher", "MATCH (a:N {id:1}), (b:N {id:0}) CREATE (a)-[:A {k:1}]->(b)");
      database.command("opencypher", "MATCH (a:N {id:1}), (b:N {id:2}) CREATE (a)-[:A {k:2}]->(b)");
      database.command("opencypher", "MATCH (a:N {id:2}), (b:N {id:1}) CREATE (a)-[:A {k:3}]->(b)");
      database.command("opencypher", "MATCH (a:N {id:3}) CREATE (a)-[:L {k:9}]->(a)");
    });
  }

  @Test
  void singleVariableLengthHopAndLoweredGroupStayAcyclic() {
    assertThat(paths("MATCH p = ACYCLIC (a:N {id:0})-[:A*2]->(b)" + IDS)).containsExactly(List.of(0, 1, 2));
    assertThat(paths("MATCH p = ACYCLIC (a:N {id:0})-[:A]->{2}(b)" + IDS)).containsExactly(List.of(0, 1, 2));
  }

  @Test
  void twoFixedHops() {
    assertThat(paths("MATCH p = ACYCLIC (a:N {id:0})-[r:A]->(c)-[s:A]->(b)" + IDS)).containsExactly(List.of(0, 1, 2));
  }

  @Test
  void quantifiedGroup() {
    assertThat(paths("MATCH p = ACYCLIC (a:N {id:0}) ((x)-[r:A]->(y)){2} (b)" + IDS)).containsExactly(List.of(0, 1, 2));
    assertThat(paths("MATCH p = ACYCLIC (a:N {id:0}) ((x)-[r:A]->(y)){1,3} (b)" + IDS))
        .containsExactlyInAnyOrder(List.of(0, 1), List.of(0, 1, 2));
  }

  @Test
  void twoVariableLengthSegments() {
    assertThat(paths("MATCH p = ACYCLIC (a:N {id:0})-[:A*1]->(c)-[:A*1]->(b)" + IDS)).containsExactly(List.of(0, 1, 2));
  }

  @Test
  void unnamedPatternIsCheckedToo() {
    assertThat(longOf("MATCH ACYCLIC (a:N {id:0})-[:A]->(c)-[:A]->(b) RETURN count(*) AS n")).isEqualTo(1L);
    assertThat(longOf("MATCH ACYCLIC (a:N)-[:A]->(c)-[:A]->(b) RETURN count(*) AS n")).isEqualTo(2L);
    // the internal path does not reach RETURN *
    try (final ResultSet rs = database.query("opencypher", "MATCH ACYCLIC (a:N {id:0})-[:A]->(c)-[:A]->(b) RETURN *")) {
      final Result row = rs.next();
      assertThat(row.getPropertyNames()).containsExactlyInAnyOrder("a", "b", "c");
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void fixedHopOverASelfLoop() {
    assertThat(longOf("MATCH ACYCLIC (a:N)-[:L]->(b) RETURN count(*) AS n")).isEqualTo(0L);
    assertThat(longOf("MATCH (a:N)-[:L]->(b) RETURN count(*) AS n")).isEqualTo(1L);
  }

  @Test
  void zeroLengthSegmentSharesItsVertexLegitimately() {
    // [*0..1] binds c to a itself on its zero-length path, which is still one vertex of the path
    assertThat(paths("MATCH p = ACYCLIC (a:N {id:0})-[:A*0..1]->(c)-[:A]->(b)" + IDS))
        .containsExactlyInAnyOrder(List.of(0, 1), List.of(0, 1, 2));
  }

  @Test
  void optionalMatchKeepsTheRowWhenEveryPathRepeatsAVertex() {
    final String query = """
        MATCH (a:N {id:0})
        OPTIONAL MATCH p = ACYCLIC (a)-[:A]->(c)-[:A]->(b) WHERE b.id = 0
        RETURN a.id AS a, p""";
    try (final ResultSet rs = database.query("opencypher", query)) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("p")).isNull();
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void endpointBoundByAnEarlierClause() {
    assertThat(paths("MATCH (a:N {id:0}) MATCH p = ACYCLIC (a)-[:A]->(c)-[:A]->(b)" + IDS)).containsExactly(List.of(0, 1, 2));
    assertThat(paths("MATCH (a:N {id:0}), (b:N {id:0}) MATCH p = ACYCLIC (a)-[:A]->(c)-[:A]->(b)" + IDS)).isEmpty();
    assertThat(paths("MATCH (a:N {id:0}), (b:N {id:0}) MATCH p = (a)-[:A]->(c)-[:A]->(b)" + IDS)).containsExactly(List.of(0, 1, 0));
  }

  @Test
  void eachPatternOfTheClauseIsCheckedOnItsOwn() {
    // q revisits c of p (0->1->2 then 2->1): a vertex of the other path, not a repeated vertex of either one
    assertThat(longOf("""
        MATCH p = ACYCLIC (a:N {id:0})-[:A]->(c)-[:A]->(b), q = ACYCLIC (b)-[:A]->(d)
        RETURN count(*) AS n""")).isEqualTo(1L);
    // but each of them is still checked: q = 1->0->1 and 1->2->1 both repeat a vertex
    assertThat(longOf("""
        MATCH p = ACYCLIC (a:N {id:0})-[:A]->(c), q = ACYCLIC (c)-[:A]->(d)-[:A]->(e)
        RETURN count(*) AS n""")).isEqualTo(0L);
  }

  @Test
  void existsSubquery() {
    assertThat(longOf("""
        MATCH (a:N) WHERE EXISTS { MATCH ACYCLIC (a)-[:A]->(c)-[:A]->(b) }
        RETURN count(*) AS n""")).isEqualTo(2L);
    assertThat(longOf("""
        MATCH (a:N) WHERE EXISTS { MATCH ACYCLIC (a)-[:A]->(c)-[:A]->(a) }
        RETURN count(*) AS n""")).isEqualTo(0L);
    assertThat(longOf("""
        MATCH (a:N) WHERE EXISTS { MATCH ACYCLIC (a)-[:L]->(b) }
        RETURN count(*) AS n""")).isEqualTo(0L);
  }

  @Test
  void countSubquery() {
    assertThat(longOf("""
        MATCH (a:N {id:1}) RETURN COUNT { MATCH ACYCLIC (a)-[:A]->(c)-[:A]->(b) } AS n""")).isEqualTo(0L);
    assertThat(longOf("""
        MATCH (a:N {id:0}) RETURN COUNT { MATCH ACYCLIC (a)-[:A]->(c)-[:A]->(b) } AS n""")).isEqualTo(1L);
    assertThat(longOf("""
        MATCH (a:N {id:0}) RETURN COUNT { MATCH (a)-[:A]->(c)-[:A]->(b) } AS n""")).isEqualTo(2L);
  }

  @Test
  void callSubquery() {
    assertThat(paths("""
        MATCH (a:N {id:0})
        CALL (a) { MATCH p = ACYCLIC (a) ((x)-[:A]->(y)){2} (b) RETURN p }""" + IDS)).containsExactly(List.of(0, 1, 2));
    assertThat(longOf("""
        MATCH (a:N {id:0})
        CALL (a) { MATCH ACYCLIC (a)-[:A]->(c)-[:A]->(b) RETURN b }
        RETURN count(*) AS n""")).isEqualTo(1L);
  }

  // Grouped and optional counts have shortcuts that count the edges of a vertex and never assemble a path

  @Test
  void groupedCountOverASelfLoop() {
    try (final ResultSet rs = database.query("opencypher", "MATCH ACYCLIC (a:N)-[:L]->(b) RETURN a.id AS id, count(b) AS n")) {
      assertThat(rs.hasNext()).isFalse();
    }
    try (final ResultSet rs = database.query("opencypher", "MATCH p = ACYCLIC (a:N)-[:L]->(b) RETURN a.id AS id, count(*) AS n")) {
      assertThat(rs.hasNext()).isFalse();
    }
    assertThat(longOf("MATCH (a:N)-[:L]->(b) RETURN a.id AS id, count(b) AS n")).isEqualTo(1L);
  }

  @Test
  void optionalMatchCountOverASelfLoop() {
    assertThat(longOf("""
        MATCH (a:N {id:3}) OPTIONAL MATCH ACYCLIC (a)-[:L]->(b)
        WITH a, count(b) AS n RETURN n""")).isEqualTo(0L);
    assertThat(longOf("""
        MATCH (a:N {id:3}) OPTIONAL MATCH (a)-[:L]->(b)
        WITH a, count(b) AS n RETURN n""")).isEqualTo(1L);
  }

  @Test
  void chainedOptionalMatchCountOverASelfLoop() {
    assertThat(longOf("""
        MATCH (a:N {id:3}) OPTIONAL MATCH (a)-[:L]->(b) OPTIONAL MATCH (c)-[:L]->(b)
        WITH a, count(c) AS n RETURN n""")).isEqualTo(1L);
    assertThat(longOf("""
        MATCH (a:N {id:3}) OPTIONAL MATCH ACYCLIC (a)-[:L]->(b) OPTIONAL MATCH (c:Missing)-[:L]->(b)
        WITH a, count(c) AS n RETURN n""")).isEqualTo(0L);
    assertThat(longOf("""
        MATCH (a:N {id:3}) OPTIONAL MATCH (a)-[:L]->(b) OPTIONAL MATCH ACYCLIC (c)-[:L]->(b)
        WITH a, count(c) AS n RETURN n""")).isEqualTo(0L);
  }

  @Test
  void partitionedTriangleCount() {
    database.transaction(() -> database.command("opencypher", """
        CREATE (co:Country), (ci:City)-[:PART_OF]->(co),
               (x:Person)-[:LIVES_IN]->(ci), (y:Person)-[:LIVES_IN]->(ci), (z:Person)-[:LIVES_IN]->(ci),
               (x)-[:KNOWS]->(y), (y)-[:KNOWS]->(z), (z)-[:KNOWS]->(x)"""));
    final String query = """
        MATCH (co:Country)
        MATCH %s(p1:Person)-[:LIVES_IN]->(:City)-[:PART_OF]->(co)
        MATCH (p2:Person)-[:LIVES_IN]->(:City)-[:PART_OF]->(co)
        MATCH (p3:Person)-[:LIVES_IN]->(:City)-[:PART_OF]->(co)
        MATCH %s(p1)-[:KNOWS]-(p2)-[:KNOWS]-(p3)-[:KNOWS]-(p1)
        RETURN count(*) AS n""";
    assertThat(longOf(query.formatted("", ""))).isEqualTo(6L);
    // the chain repeats no vertex, the triangle closes on the one it starts from
    assertThat(longOf(query.formatted("ACYCLIC ", ""))).isEqualTo(6L);
    assertThat(longOf(query.formatted("", "ACYCLIC "))).isEqualTo(0L);
  }

  @Test
  void pathLongerThanThePairwiseScan() {
    // a ring of 20: every walk of 19 hops is acyclic, the 20th closes it
    database.transaction(() -> {
      database.command("opencypher", "UNWIND range(0, 19) AS i CREATE (:Ring {id: i})");
      database.command("opencypher", "MATCH (a:Ring), (b:Ring) WHERE b.id = (a.id + 1) % 20 CREATE (a)-[:NEXT]->(b)");
    });
    final String group = "(a:Ring {id:0}) ((x)-[:NEXT]->(y)){10} (c) ((u)-[:NEXT]->(v)){%d} (b) RETURN count(*) AS n";
    assertThat(longOf("MATCH ACYCLIC " + group.formatted(9))).isEqualTo(1L);
    assertThat(longOf("MATCH ACYCLIC " + group.formatted(10))).isEqualTo(0L);
    assertThat(longOf("MATCH " + group.formatted(10))).isEqualTo(1L);
    // fixed hops, which only the check of the whole path sees
    assertThat(longOf("MATCH ACYCLIC (a:Ring {id:0})" + "-[:NEXT]->()".repeat(19) + " RETURN count(*) AS n")).isEqualTo(1L);
    assertThat(longOf("MATCH ACYCLIC (a:Ring {id:0})" + "-[:NEXT]->()".repeat(20) + " RETURN count(*) AS n")).isEqualTo(0L);
  }

  @Test
  void openEndedGroupLeavesABranchAsSoonAsItRepeatsAVertex() {
    // a complete graph of 7: 1957 acyclic paths from one vertex, against the trails over 42 relationships, which do not end
    database.transaction(() -> {
      database.command("opencypher", "UNWIND range(0, 6) AS i CREATE (:K {id: i})");
      database.command("opencypher", "MATCH (a:K), (b:K) WHERE a.id <> b.id CREATE (a)-[:E]->(b)");
    });
    assertThat(longOf("MATCH ACYCLIC (a:K {id:0}) ((x)-[:E]->(y))* (b) RETURN count(*) AS n")).isEqualTo(1957L);
    // two hops in one repetition: a vertex repeated inside it, or in an earlier segment, ends the branch too
    assertThat(longOf("MATCH ACYCLIC (a:K {id:0})-[:E]->(m) ((x)-[:E]->(y)-[:E]->(z))+ (b) RETURN count(*) AS n"))
        .isEqualTo(6L * 5 * 4 + 6L * 5 * 4 * 3 * 2);
  }

  @Test
  void pathModeInsideAParenthesizedPathIsNamedInTheError() {
    for (final String pattern : List.of("(a:N) (ACYCLIC (x)-[:A]->(y)) (b)", "(a:N) (ACYCLIC (x)-[:A]->(y)){1,2} (b)",
        "(a:N) (ACYCLIC ()-[:A]->()){1,2} (b)"))
      assertThatThrownBy(() -> longOf("MATCH " + pattern + " RETURN count(*) AS n")).as(pattern)
          .hasStackTraceContaining("path mode inside a");
  }

  @Test
  void otherModesAreUnchanged() {
    assertThat(paths("MATCH p = TRAIL (a:N {id:0})-[r:A]->(c)-[s:A]->(b)" + IDS))
        .containsExactlyInAnyOrder(List.of(0, 1, 0), List.of(0, 1, 2));
    assertThat(paths("MATCH p = (a:N {id:0}) ((x)-[r:A]->(y)){2} (b)" + IDS))
        .containsExactlyInAnyOrder(List.of(0, 1, 0), List.of(0, 1, 2));
  }

  private long longOf(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return ((Number) rs.next().getProperty("n")).longValue();
    }
  }

  private List<List<Integer>> paths(final String query) {
    final List<List<Integer>> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final List<Integer> ids = new ArrayList<>();
        for (final Object id : rs.next().<List<?>>getProperty("ids"))
          ids.add(((Number) id).intValue());
        rows.add(ids);
      }
    }
    return rows;
  }
}
