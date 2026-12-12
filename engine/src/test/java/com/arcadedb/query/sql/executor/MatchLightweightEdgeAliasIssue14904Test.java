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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.MutableVertex;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14904: a MATCH node typed with a LIGHTWEIGHT edge type ({@code {type: R}}) emptied the whole result. A light edge
 * keeps no record, so the type's record count is 0, and the planner read that 0 as "no edge can match" and short-circuited
 * to an empty plan. The same shapes over a regular edge type, and the same MATCH without {@code type: R}, answered the edge.
 */
class MatchLightweightEdgeAliasIssue14904Test extends TestHelper {

  @BeforeEach
  void graph() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE A");
      database.command("sql", "CREATE VERTEX TYPE B");
      database.command("sql", "CREATE EDGE TYPE R LIGHTWEIGHT");
      database.command("sql", "CREATE EDGE TYPE H");
      // NOT DECLARED LIGHTWEIGHT, BUT HOLDING A LIGHT EDGE ONLY: ITS RECORD COUNT IS 0 TOO
      database.command("sql", "CREATE EDGE TYPE P");
      database.command("sql", "CREATE VERTEX A SET k = 1");
      database.command("sql", "CREATE VERTEX B SET k = 2");
      database.command("sql", "CREATE EDGE R FROM (SELECT FROM A) TO (SELECT FROM B)");
      database.command("sql", "CREATE EDGE H FROM (SELECT FROM A) TO (SELECT FROM B)");
      final MutableVertex a = database.iterateType("A", false).next().asVertex().modify();
      a.newLightEdge("P", database.iterateType("B", false).next().asVertex());
    });
  }

  @Test
  void edgeAliasTypedWithTheLightweightType() {
    assertThat(rows("MATCH {type: A, as: a}.outE('R'){type: R, as: r}.inV(){as: b} RETURN a.k AS a, b.k AS b"))
        .containsExactly("1-2");
    assertThat(rows("MATCH {type: A, as: a}.outE(){type: R, as: r}.inV(){as: b} RETURN a.k AS a, b.k AS b"))
        .containsExactly("1-2");
  }

  @Test
  void edgeAliasTypedWithALightEdgeOfANonLightweightType() {
    assertThat(rows("MATCH {type: A, as: a}.outE('P'){type: P, as: r}.inV(){as: b} RETURN a.k AS a, b.k AS b"))
        .containsExactly("1-2");
  }

  @Test
  void lightweightTypeAsTheRoot() {
    assertThat(rows("MATCH {type: R, as: r} RETURN r.@out.k AS a, r.@in.k AS b")).containsExactly("1-2");
    assertThat(rows("MATCH {type: R, as: r, where: (true)} RETURN r.@out.k AS a, r.@in.k AS b")).containsExactly("1-2");
    assertThat(rows("MATCH {type: R, as: r}.inV(){as: b} RETURN r.@out.k AS a, b.k AS b")).containsExactly("1-2");
  }

  @Test
  void lightweightTypeInACartesianProduct() {
    assertThat(rows("MATCH {type: A, as: a}, {type: R, as: r} RETURN a.k AS a, r.@in.k AS b")).containsExactly("1-2");
  }

  @Test
  void answersLikeTheRegularEdgeType() {
    assertThat(rows("MATCH {type: A, as: a}.outE('R'){type: R, as: r}.inV(){as: b} RETURN a.k AS a, b.k AS b"))
        .isEqualTo(rows("MATCH {type: A, as: a}.outE('H'){type: H, as: r}.inV(){as: b} RETURN a.k AS a, b.k AS b"));
    assertThat(rows("MATCH {type: R, as: r} RETURN r.@out.k AS a, r.@in.k AS b"))
        .isEqualTo(rows("MATCH {type: H, as: r} RETURN r.@out.k AS a, r.@in.k AS b"));
  }

  @Test
  void aLightweightTypeIsNotPreferredAsTheRootOverALargeVertexType() {
    // MORE A VERTICES THAN THE PLANNER'S THRESHOLD, THE RANK AN UNKNOWN ESTIMATE TAKES: THE ROOT MUST STAY a, BECAUSE FETCHING
    // THE LIGHT EDGES OF R WALKS THE EDGE LISTS OF EVERY VERTEX
    database.transaction(() -> {
      for (int i = 0; i < 200; i++)
        database.newVertex("A").set("k", 100 + i).save();
    });
    final String query = "MATCH {type: A, as: a}.outE('R'){type: R, as: r} RETURN a.k AS a, r.@in.k AS b";
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + query)) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).doesNotContain("LIGHTWEIGHT EDGES");
    }
    assertThat(rows(query)).containsExactly("1-2");
  }

  @Test
  void anEmptyVertexTypeStillShortCircuits() {
    database.command("sql", "CREATE VERTEX TYPE Nothing");
    try (final ResultSet rs = database.query("sql", "EXPLAIN MATCH {type: A, as: a}-->{type: Nothing, as: n} RETURN a")) {
      assertThat(rs.getExecutionPlan().get().getSteps()).anyMatch(s -> s instanceof EmptyStep);
    }
  }

  private List<String> rows(final String query) {
    final List<String> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        out.add(r.getProperty("a") + "-" + r.getProperty("b"));
      }
    }
    out.sort(null);
    return out;
  }
}
