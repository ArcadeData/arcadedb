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
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.graph.MutableVertex;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The items of a nested path {@code .( ... )} and the field hop of SQL MATCH. Every nested form is checked against the flat form it stands for.
 * <ul>
 * <li>The {@code where:}, {@code type:} and {@code maxDepth:} of an item inside a nested path apply with or without a {@code while:}.</li>
 * <li>A nested path or a field hop has no backwards walk, so it must be walked forward even when the target is the cheaper root.</li>
 * </ul>
 * Graph: the chain P(0) -K-> P(1) -K-> P(2); 20 X(n = 0..19) and one Y, with X(0..2) -K-> Y and X(0..1).l = Y; Y -J-> Z(7).
 */
class MatchNestedPathTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("P");
    database.getSchema().createVertexType("Q");
    database.getSchema().createVertexType("X");
    database.getSchema().createVertexType("Y");
    database.getSchema().createVertexType("Z");
    database.getSchema().createEdgeType("K");
    database.getSchema().createEdgeType("J");
    database.transaction(() -> {
      final MutableVertex[] p = new MutableVertex[3];
      for (int i = 0; i < 3; i++)
        p[i] = database.newVertex("P").set("n", i).save();
      p[0].newEdge("K", p[1]).save();
      p[1].newEdge("K", p[2]).save();

      final MutableVertex y = database.newVertex("Y").set("n", 100).save();
      y.newEdge("J", database.newVertex("Z").set("n", 7).save()).save();
      for (int i = 0; i < 20; i++) {
        final MutableVertex x = database.newVertex("X").set("n", i);
        if (i < 2)
          x.set("l", y.getIdentity());
        x.save();
        if (i < 3)
          x.newEdge("K", y).save();
      }
    });
  }

  // Regression: #14861, #14862
  @Test
  void anInnerWhereRejectsLikeTheFlatForm() {
    assertSame("MATCH {type: P, as: a, where: (n = 0)}.out('K'){where: (n = 99)}.out('K'){as: b} RETURN a.n AS a, b.n AS b",
        "MATCH {type: P, as: a, where: (n = 0)}.(out('K'){where: (n = 99)}.out('K')){as: b} RETURN a.n AS a, b.n AS b");
    assertThat(rows("MATCH {type: P, as: a, where: (n = 0)}.(out('K'){where: (n = 99)}.out('K')){as: b} RETURN a.n AS a, b.n AS b"))
        .isEmpty();
  }

  // Regression: #14861, #14862
  @Test
  void anInnerWhereThatMatchesKeepsThePath() {
    assertThat(rows("MATCH {type: P, as: a, where: (n = 0)}.(out('K'){where: (n = 1)}.out('K')){as: b} RETURN a.n AS a, b.n AS b"))
        .containsExactly("0,2");
    assertThat(rows("MATCH {type: P, as: a}.(out('K'){where: (n = 1)}.out('K')){as: b} RETURN a.n AS a, b.n AS b"))
        .containsExactly("0,2");
  }

  // Regression: #14861, #14862
  @Test
  void anInnerTypeRejectsLikeTheFlatForm() {
    assertSame("MATCH {type: P, as: a, where: (n = 0)}.out('K'){type: Q}.out('K'){as: b} RETURN a.n AS a, b.n AS b",
        "MATCH {type: P, as: a, where: (n = 0)}.(out('K'){type: Q}.out('K')){as: b} RETURN a.n AS a, b.n AS b");
    assertThat(rows("MATCH {type: P, as: a, where: (n = 0)}.(out('K'){type: NoSuchType}.out('K')){as: b} RETURN a.n AS a, b.n AS b"))
        .isEmpty();
  }

  // Regression: #14861, #14862
  @Test
  void aOneItemNestedPathAppliesItsWhere() {
    assertThat(rows("MATCH {type: P, as: a, where: (n = 0)}.(out('K'){where: (n = 99)}){as: b} RETURN a.n AS a, b.n AS b")).isEmpty();
  }

  // Regression: #14861, #14862
  @Test
  void anInnerWhereIsAppliedAtEveryDepthOfAnOuterWhile() {
    assertThat(rows("MATCH {type: P, as: a, where: (n = 0)}.(out('K'){where: (n = 99)}){as: b, while: (true)} RETURN a.n AS a, b.n AS b"))
        .containsExactly("0,0");
    assertThat(rows("MATCH {type: P, as: a, where: (n = 0)}.(out('K'){where: (n = 1)}){as: b, while: (true)} RETURN a.n AS a, b.n AS b"))
        .containsExactly("0,0", "0,1");
  }

  // Regression: #14861, #14862
  @Test
  void anInnerEdgeWhereRejectsLikeTheFlatForm() {
    assertSame("MATCH {type: P, as: a, where: (n = 0)}.outE('K'){where: (@rid IS NULL)}.inV(){as: b} RETURN a.n AS a, b.n AS b",
        "MATCH {type: P, as: a, where: (n = 0)}.(outE('K'){where: (@rid IS NULL)}.inV()){as: b} RETURN a.n AS a, b.n AS b");
  }

  // Regression: #14861, #14862
  @Test
  void anInnerMaxDepthWithoutWhileIsApplied() {
    assertThat(rows("MATCH {type: P, as: a, where: (n = 0)}.(out('K'){where: (n = 2), maxDepth: 2}){as: b} RETURN a.n AS a, b.n AS b"))
        .containsExactly("0,2");
  }

  // Regression: #14861, #14862
  @Test
  void anInnerWhereReadsTheMatchedAliases() {
    assertSame("MATCH {type: P, as: a, where: (n = 0)}.out('K'){where: ($matched.a.n = 0)}.out('K'){as: b} RETURN a.n AS a, b.n AS b",
        "MATCH {type: P, as: a, where: (n = 0)}.(out('K'){where: ($matched.a.n = 0)}.out('K')){as: b} RETURN a.n AS a, b.n AS b");
    assertThat(rows("MATCH {type: P, as: a, where: (n = 0)}.(out('K'){where: ($matched.a.n = 5)}.out('K')){as: b} RETURN a.n AS a, b.n AS b"))
        .isEmpty();
  }

  // Regression: #14861, #14862
  @Test
  void aNestedPathToACheaperTargetIsWalkedForward() {
    final String flat = "MATCH {type: X, as: x}.out('K'){type: Y, as: y} RETURN x.n AS x, y.n AS y";
    assertThat(rows(flat)).hasSize(3);

    for (final String nested : new String[] { "MATCH {type: X, as: x}.(out('K')){type: Y, as: y} RETURN x.n AS x, y.n AS y",
        "MATCH {type: X, as: x}.(outE('K').inV()){type: Y, as: y} RETURN x.n AS x, y.n AS y",
        "MATCH {as: x}.(out('K')){type: Y, as: y} RETURN x.n AS x, y.n AS y" }) {
      assertThat(explain(nested)).as(nested).doesNotContain("<----");
      assertSame(flat, nested);
    }
  }

  // Regression: #14861, #14862
  @Test
  void aFieldHopToACheaperTargetIsWalkedForward() {
    final String field = "MATCH {type: X, as: x}.l{type: Y, as: y} RETURN x.n AS x, y.n AS y";
    assertThat(explain(field)).doesNotContain("<----");
    assertThat(rows(field)).containsExactly("0,100", "1,100");
    assertSame("MATCH {type: X, as: x}.l{as: y} RETURN x.n AS x, y.n AS y", field);
    assertSame(field, "MATCH {as: x}.l{type: Y, as: y} RETURN x.n AS x, y.n AS y");
    assertSame(field, "MATCH {type: Y, as: y}, {type: X, as: x}.l{as: y} RETURN x.n AS x, y.n AS y");
  }

  // Regression: #14861, #14862
  /**
   * A nested path or a field hop followed by another hop whose node is cheaper still: the source is joined to the rows matched
   * from the cheaper node (#15140) and the hop is walked forward into the bound target. Both answered 0 rows on main.
   */
  @Test
  void aNestedPathOrFieldHopBeforeACheaperHopIsWalkedForward() {
    final String flat = "MATCH {type: X, as: x}.out('K'){type: Y, as: y}.out('J'){type: Z, as: z} RETURN x.n AS x, z.n AS z";
    assertThat(rows(flat)).containsExactly("0,7", "1,7", "2,7");
    assertSame(flat, "MATCH {type: X, as: x}.(out('K')){type: Y, as: y}.out('J'){type: Z, as: z} RETURN x.n AS x, z.n AS z");
    assertThat(rows("MATCH {type: X, as: x}.l{type: Y, as: y}.out('J'){type: Z, as: z} RETURN x.n AS x, z.n AS z"))
        .containsExactly("0,7", "1,7");
  }

  // Regression: #14861, #14862
  /** The source of a nested path reads its target through {@code $matched}: bound by a root of its own, then walked forward (#13415). */
  @Test
  void aNestedPathWhoseSourceReadsTheTargetIsWalkedForward() {
    assertSame("MATCH {type: X, as: x, where: ($matched.y.n = 100)}.out('K'){type: Y, as: y} RETURN x.n AS x, y.n AS y",
        "MATCH {type: X, as: x, where: ($matched.y.n = 100)}.(out('K')){type: Y, as: y} RETURN x.n AS x, y.n AS y");
  }

  // Regression: #14861, #14862
  /**
   * An optional source can only be reached from the target, and a nested path or a field hop has no walk from its target: the
   * planner refuses the query instead of answering 0 rows, as it did on main.
   */
  @Test
  void anOptionalSourceOfANestedPathOrFieldHopIsRefusedNotAnsweredEmpty() {
    assertThatThrownBy(() -> rows("MATCH {type: Y, as: y}, {type: X, as: x, optional: true}.(out('K')){as: y} RETURN x.n AS x, y.n AS y"))
        .isExactlyInstanceOf(CommandSQLParsingException.class);
    assertThatThrownBy(() -> rows("MATCH {type: Y, as: y}, {type: X, as: x, optional: true}.l{as: y} RETURN x.n AS x, y.n AS y"))
        .isExactlyInstanceOf(CommandSQLParsingException.class);
  }

  private void assertSame(final String expected, final String actual) {
    assertThat(rows(actual)).as(actual).isEqualTo(rows(expected));
  }

  private String explain(final String match) {
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + match)) {
      return rs.next().getProperty("executionPlanAsString");
    }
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
