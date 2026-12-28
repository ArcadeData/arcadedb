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
 * Two {@code while:} hops reading a property of the vertices are walked only forward, from their sources. When both lead into the same node,
 * no single start reaches every node walking them forward: the schedule left the second source to a later pass with no root step to bind it,
 * so its hop was walked from an alias nothing had bound and the pattern answered no rows, with no error (issue #15140). A pass that starts at
 * an unbound alias now binds it with a root joined to the rows already matched.
 * <p>
 * Graph: a -E-> b -E-> c, all of type V. The {@code while: (name <> 'zzz')} of the property form is true on every vertex, so it must answer
 * what the {@code while: ($depth < 5)} form answers.
 */
class MatchConvergingForwardOnlyHopsTest extends TestHelper {

  private static final String CONVERGING = "MATCH {as: a}.out(){as: b, while: (%s), maxDepth: 1}, {as: c}.out(){as: b, while: (%s), maxDepth: 1} "
      + "RETURN a.name AS a, b.name AS b, c.name AS c";

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("V");
    database.getSchema().createVertexType("Small");
    database.getSchema().createVertexType("Large");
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
  void twoPropertyReadingWhileHopsIntoTheSameNodeAnswerWhatTheDepthFormAnswers() {
    final List<String> depthForm = rows(CONVERGING.formatted("$depth < 5", "$depth < 5"));
    assertThat(depthForm).containsExactly("a,a,a", "a,b,a", "a,b,b", "b,b,a", "b,b,b", "b,c,b", "b,c,c", "c,c,b", "c,c,c");
    assertThat(rows(CONVERGING.formatted("name <> 'zzz'", "name <> 'zzz'"))).isEqualTo(depthForm);
  }

  @Test
  void onlyOneOfTheTwoHopsReadsAProperty() {
    final List<String> depthForm = rows(CONVERGING.formatted("$depth < 5", "$depth < 5"));
    assertThat(rows(CONVERGING.formatted("name <> 'zzz'", "$depth < 5"))).isEqualTo(depthForm);
    assertThat(rows(CONVERGING.formatted("$depth < 5", "name <> 'zzz'"))).isEqualTo(depthForm);
  }

  @Test
  void aTypedSelectiveSecondSource() {
    final String match = "MATCH {as: a}.out(){as: b, while: (%s), maxDepth: 1}, {type: V, as: c, where: (name = 'b')}.out(){as: b, while: (%s), maxDepth: 1} "
        + "RETURN a.name AS a, b.name AS b, c.name AS c";
    assertThat(rows(match.formatted("$depth < 5", "$depth < 5"))).containsExactly("a,b,b", "b,b,b", "b,c,b", "c,c,b");
    assertThat(rows(match.formatted("name <> 'zzz'", "name <> 'zzz'"))).containsExactly("a,b,b", "b,b,b", "b,c,b", "c,c,b");
  }

  @Test
  void theWhileConditionIsStillEvaluatedFromEachSource() {
    // the walk stops expanding at a vertex named 'b': a source b reaches only itself, so b is reached only from a (a->b) and from b at depth 0
    final String match = "MATCH {as: a}.out(){as: b, while: (name <> 'b'), maxDepth: 2}, {as: c}.out(){as: b, while: (name <> 'b'), maxDepth: 2} "
        + "RETURN a.name AS a, b.name AS b, c.name AS c";
    assertThat(rows(match).stream().filter(row -> row.split(",")[1].equals("b")).toList()).containsExactly("a,b,a", "a,b,b", "b,b,a", "b,b,b");
  }

  @Test
  void aJoinedRootThatReadsAnAliasBoundBeforeItThroughMatched() {
    // c's where: reads a through $matched: the root joined for c sees the partial match it extends
    final String match = "MATCH {as: a}.out(){as: b, while: (%s), maxDepth: 1}, "
        + "{type: V, as: c, where: (name <> $matched.a.name)}.out(){as: b, while: (%s), maxDepth: 1} "
        + "RETURN a.name AS a, b.name AS b, c.name AS c";
    final List<String> depthForm = rows(match.formatted("$depth < 5", "$depth < 5"));
    assertThat(depthForm).containsExactly("a,b,b", "b,b,a", "b,c,c", "c,c,b");
    assertThat(rows(match.formatted("name <> 'zzz'", "name <> 'zzz'"))).isEqualTo(depthForm);
  }

  @Test
  void threeForwardOnlyHopsIntoTheSameNode() {
    final String match = "MATCH {as: a}.out(){as: b, while: (%1$s), maxDepth: 1}, {as: c}.out(){as: b, while: (%1$s), maxDepth: 1}, "
        + "{as: d}.out(){as: b, while: (%1$s), maxDepth: 1} RETURN a.name AS a, b.name AS b, c.name AS c, d.name AS d";
    final List<String> depthForm = rows(match.formatted("$depth < 5"));
    // b=a: 1 source each, b=b: 2 each, b=c: 2 each
    assertThat(depthForm).hasSize(1 + 8 + 8);
    assertThat(rows(match.formatted("name <> 'zzz'"))).isEqualTo(depthForm);
  }

  @Test
  void theCheapestStartThatDoesNotWaitForAForwardOnlySourceIsTakenWhenNoStartReachesEveryNode() {
    // no start reaches every node walking the two forward-only hops forward. b, a RID, is the cheapest root, but it waits for a and c, which
    // can start: of those the cheapest, a, starts the schedule. Started at b, the fallback bound b and d and left BOTH forward-only sources
    // to later passes
    database.transaction(() -> {
      for (int i = 0; i < 2; i++)
        database.newVertex("Small").set("name", "s" + i).save();
      for (int i = 0; i < 20; i++)
        database.newVertex("Large").set("name", "l" + i).save();
    });
    final String bRid;
    try (final ResultSet rs = database.query("sql", "SELECT FROM V WHERE name = 'b'")) {
      bRid = rs.next().getIdentity().orElseThrow().toString();
    }
    final String explain = plan("MATCH {type: Small, as: a}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1}, "
        + "{type: Large, as: c}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1}, {as: b, rid: " + bRid + "}.out(){as: d} RETURN a, b, c, d");
    assertThat(firstRootAlias(explain)).isEqualTo("a");
  }

  @Test
  void theStartCheckDoesNotEnterANodeBeforeTheAliasItsMatchedReads() {
    // from s the start check used to enter m, whose where: reads y through $matched, which the schedule never does before y is bound: s
    // passed, its pass bound s and p only, and x was left to a later pass with nothing bound. x is now the start, from which one pass
    // reaches every node, y before m
    database.transaction(() -> database.newVertex("Small").set("name", "s").save());
    final String match = "MATCH {type: Small, as: s}.out(){as: p}, {as: s}.out(){as: m, where: (name <> $matched.y.name)}.out(){as: x}"
        + ".out(){as: y, while: (%s), maxDepth: 1} RETURN s.name AS s, p.name AS p, m.name AS m, x.name AS x, y.name AS y";
    final String explain = plan(match.formatted("name <> 'zzz'"));
    assertThat(firstRootAlias(explain)).isEqualTo("x");
    assertThat(explain).doesNotContain("+ JOIN");
    assertThat(rows(match.formatted("name <> 'zzz'"))).isEqualTo(rows(match.formatted("$depth < 5")));
  }

  @Test
  void aLaterPassIsBoundByAHopFromANodeAnEarlierPassBoundWhenItHasOne() {
    // m reads y through $matched, so the pass started at w leaves it. The pass that starts at m walks w -> m first, from the bound w, rather
    // than s <- m from m, which nothing had bound: no root has to be joined
    final String match = "MATCH {as: s}.out(){as: m, where: (name <> $matched.y.name)}, {as: w}.out(){as: m}, "
        + "{as: w}.out(){as: y, while: (%s), maxDepth: 1} RETURN s.name AS s, m.name AS m, w.name AS w, y.name AS y";
    final List<String> depthForm = rows(match.formatted("$depth < 5"));
    assertThat(depthForm).isNotEmpty();
    assertThat(rows(match.formatted("name <> 'zzz'"))).isEqualTo(depthForm);
    assertThat(plan(match.formatted("name <> 'zzz'"))).doesNotContain("+ JOIN");
  }

  @Test
  void aLaterPassStartWithAnOutEdgeToABoundNodeIsStillBoundByTheHopFromItsBoundNeighbour() {
    // c reads z through $matched, so it is left to a later pass. c has an out-edge to the bound b and an in-edge from the bound y: the hop
    // y -> c binds c, while c -> b would be walked from c, which nothing had bound. No root has to be joined
    final String match = "MATCH {as: a}.out(){as: b, while: (%s), maxDepth: 1}, {as: a}.out(){as: y}, "
        + "{as: y}.out(){as: c, where: (name <> $matched.z.name)}, {as: c}.in(){as: b, while: (%s), maxDepth: 1}, {as: a}.both(){as: z} "
        + "RETURN a.name AS a, b.name AS b, c.name AS c, y.name AS y, z.name AS z";
    final List<String> depthForm = rows(match.formatted("$depth < 5", "$depth < 5"));
    assertThat(depthForm).containsExactly("a,b,c,b,b");
    assertThat(rows(match.formatted("name <> 'zzz'", "name <> 'zzz'"))).isEqualTo(depthForm);
    assertThat(plan(match.formatted("$depth < 5", "$depth < 5"))).doesNotContain("+ JOIN");
    assertThat(plan(match.formatted("name <> 'zzz'", "name <> 'zzz'"))).doesNotContain("+ JOIN");
  }

  @Test
  void aPrefetchedSourceIsJoinedFromItsPrefetchedCandidates() {
    // both sources are typed and selective, so both are prefetched: one starts the schedule, the other is joined from its prefetch
    final String match = "MATCH {type: V, as: a, where: (name = 'a')}.out(){as: b, while: (%1$s), maxDepth: 1}, "
        + "{type: V, as: c, where: (name = 'b')}.out(){as: b, while: (%1$s), maxDepth: 1} RETURN a.name AS a, b.name AS b, c.name AS c";
    final String explain = plan(match.formatted("name <> 'zzz'"));
    final String joined = explain.contains("+ JOIN a") ? "a" : "c";
    assertThat(explain).contains("+ JOIN " + joined).contains("+ PREFETCH " + joined);
    assertThat(rows(match.formatted("name <> 'zzz'"))).containsExactly("a,b,b").isEqualTo(rows(match.formatted("$depth < 5")));
  }

  @Test
  void aJoinedRootIsShownByExplain() {
    assertThat(plan(CONVERGING.formatted("name <> 'zzz'", "name <> 'zzz'"))).contains("+ JOIN c");
  }

  private String plan(final String match) {
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + match)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  /** The alias the first SET step of the plan binds from the database. */
  private static String firstRootAlias(final String explain) {
    final String[] lines = explain.split("\n");
    for (int i = 0; i < lines.length - 1; i++)
      if (lines[i].trim().equals("+ SET"))
        return lines[i + 1].trim();
    throw new AssertionError("No root step in\n" + explain);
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
