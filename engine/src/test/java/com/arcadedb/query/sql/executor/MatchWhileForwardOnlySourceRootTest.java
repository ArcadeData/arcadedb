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
 * A {@code while:} hop whose condition reads a property of the vertices is walked only forward, from its source. When the source has no
 * {@code type:}, {@code bucket:} or {@code rid:} (no size estimate) and another node of the pattern is a cheaper root, the schedule started at
 * that node and left the forward-only edge to a later pass, which starts at the source with no root step to bind it: the hop was walked from an
 * alias nothing had bound and the pattern answered no rows. The schedule now starts at a node from which every forward-only edge can be walked
 * forward.
 * <p>
 * Graph: a -E-> b -E-> c, all of type V.
 */
class MatchWhileForwardOnlySourceRootTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").set("name", "a").save();
      final MutableVertex b = database.newVertex("V").set("name", "b").save();
      final MutableVertex c = database.newVertex("V").set("name", "c").save();
      a.newEdge("E", b).save();
      b.newEdge("E", c).save();
    });
  }

  @Test
  void aWhileReadingAPropertyWhoseSourceHasNoTypeAndAnotherNodeIsTheCheapestRoot() {
    assertThat(rows("MATCH {as: x}.out(){as: y, while: (name <> 'zzz'), maxDepth: 1}, {type: V, as: z, where: (name = 'b')}.out(){as: y} "
        + "RETURN x.name AS x, y.name AS y, z.name AS z")).containsExactly("b,c,b", "c,c,b");
  }

  @Test
  void theSameHopWithAWhileThatReadsOnlyDepthAnswersTheSame() {
    assertThat(rows("MATCH {as: x}.out(){as: y, while: ($depth < 5), maxDepth: 1}, {type: V, as: z, where: (name = 'b')}.out(){as: y} "
        + "RETURN x.name AS x, y.name AS y, z.name AS z")).containsExactly("b,c,b", "c,c,b");
  }

  @Test
  void theSameStatementWithAnUntypedCheapNodeAnswersTheSame() {
    // z has no type: the schedule always started at x
    assertThat(rows("MATCH {as: x}.out(){as: y, while: (name <> 'zzz'), maxDepth: 1}, {as: z, where: (name = 'b')}.out(){as: y} "
        + "RETURN x.name AS x, y.name AS y, z.name AS z")).containsExactly("b,c,b", "c,c,b");
  }

  @Test
  void theWhileConditionIsStillEvaluatedFromTheSource() {
    // the walk stops at a vertex whose name is 'b': x=b expands nothing, so y=c is reached from x=c at depth 0 only
    assertThat(rows("MATCH {as: x}.out(){as: y, while: (name <> 'b'), maxDepth: 2}, {type: V, as: z, where: (name = 'b')}.out(){as: y} "
        + "RETURN x.name AS x, y.name AS y, z.name AS z")).containsExactly("c,c,b");
  }

  @Test
  void aWhileReadingAPropertyWhenNoNodeHasATypeAtAll() {
    // no estimate anywhere: the first pattern written starts the schedule, and it reaches b before a, the forward-only source
    final List<String> inWrittenOrder = rows("MATCH {as: a}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1}, {as: c}.out(){as: b} "
        + "RETURN a.name AS a, b.name AS b, c.name AS c");
    assertThat(inWrittenOrder).containsExactly("a,b,a", "b,b,a", "b,c,b", "c,c,b");
    assertThat(rows("MATCH {as: c}.out(){as: b}, {as: a}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1} "
        + "RETURN a.name AS a, b.name AS b, c.name AS c")).isEqualTo(inWrittenOrder);
  }

  @Test
  void aWhileReadingAPropertyWhenEveryNodeHasTheSameType() {
    assertThat(rows("MATCH {type: V, as: c}.out(){as: b}, {type: V, as: a}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1} "
        + "RETURN a.name AS a, b.name AS b, c.name AS c")).containsExactly("a,b,a", "b,b,a", "b,c,b", "c,c,b");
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
