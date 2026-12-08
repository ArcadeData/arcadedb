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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A recursive hop whose source and target are the same alias ({@code {type: V, as: n}.out(){as: n, while: ..., where: ($depth > 0)}}, the
 * vertices that lie on a cycle) answered no rows: the {@code where:} of the hop reads {@code $depth}, and the root fetch of the alias applied
 * it with {@code $depth} unbound, so it was false for every candidate. The root is filtered by what the alias holds apart from the
 * {@code where:} that reads {@code $depth}, which the hop applies to the vertices it returns.
 * <p>
 * Graph: a -E-> b -E-> c -E-> a (a cycle of three) and c -E-> d.
 */
class MatchSelfAliasDepthWhereRootTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").set("name", "a").save();
      final MutableVertex b = database.newVertex("V").set("name", "b").save();
      final MutableVertex c = database.newVertex("V").set("name", "c").save();
      final MutableVertex d = database.newVertex("V").set("name", "d").save();
      a.newEdge("E", b).save();
      b.newEdge("E", c).save();
      c.newEdge("E", a).save();
      c.newEdge("E", d).save();
    });
  }

  @Test
  void theVerticesOnACycleWithAWhileAndADepthWhere() {
    assertThat(rows("MATCH {type: V, as: n}.out(){as: n, while: ($depth < 4), where: ($depth > 0)} RETURN n.name AS n"))
        .containsExactly("a", "b", "c");
  }

  @Test
  void theVerticesOnACycleWithAMaxDepthAndADepthWhere() {
    assertThat(rows("MATCH {type: V, as: n}.out(){as: n, maxDepth: 3, where: ($depth > 0)} RETURN n.name AS n"))
        .containsExactly("a", "b", "c");
  }

  @Test
  void theDepthOfTheWalkThatReturnsToTheStart() {
    assertThat(rows("MATCH {type: V, as: n}.out(){as: n, maxDepth: 3, where: ($depth > 0), depthAlias: dd} RETURN n.name AS n, dd"))
        .containsExactly("a,3", "b,3", "c,3");
  }

  @Test
  void aSourceWithNoType() {
    assertThat(rows("MATCH {as: n}.out(){as: n, while: ($depth < 4), where: ($depth > 0)} RETURN n.name AS n"))
        .containsExactly("a", "b", "c");
  }

  @Test
  void aDepthWhereTogetherWithAnotherConditionOfTheAlias() {
    // the root is still filtered by the other where: of the alias
    assertThat(rows("MATCH {type: V, as: n, where: (name <> 'b')}.out(){as: n, maxDepth: 3, where: ($depth > 0)} RETURN n.name AS n"))
        .containsExactly("a", "c");
  }

  @Test
  void theSameWalkToAnotherAliasStillAnswers() {
    assertThat(rows("MATCH {type: V, as: n}.out(){as: m, maxDepth: 3, where: ($depth = 3 and @rid = $matched.n.@rid)} RETURN n.name AS n"))
        .containsExactly("a", "b", "c");
  }

  @Test
  void aDepthWhereThatAlsoReadsAnAliasOfAnotherSubPattern() {
    // the $matched read keeps the sub-pattern of n after the one of x, the $depth read stays with the hop
    assertThat(rows("MATCH {type: V, as: x, where: (name = 'a')}, {type: V, as: n}.out(){as: n, maxDepth: 3,"
        + " where: ($depth > 0 and $matched.x.name = 'a')} RETURN x.name AS x, n.name AS n"))
        .containsExactly("a,a", "a,b", "a,c");
  }

  @Test
  void aDepthWhereThatAlsoReadsAnAliasOfTheSamePattern() {
    // the self hop of n reads x, so it runs only once x is bound
    assertThat(rows("MATCH {type: V, as: x, where: (name = 'a')}.out(){as: n}.out(){as: n, maxDepth: 3,"
        + " where: ($depth > 0 and $matched.x.name = 'a')} RETURN x.name AS x, n.name AS n"))
        .containsExactly("a,b");
  }

  private List<String> rows(final String match) {
    final List<String> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", match)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder sb = new StringBuilder();
        for (final String name : row.getPropertyNames()) {
          if (!sb.isEmpty())
            sb.append(',');
          sb.append((Object) row.getProperty(name));
        }
        out.add(sb.toString());
      }
    }
    out.sort(null);
    return out;
  }
}
