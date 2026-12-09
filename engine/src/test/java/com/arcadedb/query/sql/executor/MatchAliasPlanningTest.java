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
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for how the SQL MATCH planner handles an alias written more than once and the direction it walks a hop:
 * closing hops of a cycle, the WHERE and the options (type, bucket, RID) of every occurrence of an alias, $matched
 * dependencies, path and depth aliases of a hop walked from its target, and OPTIONAL hops over an empty type.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class MatchAliasPlanningTest {
  /**
   * Regression test for #12902: a SQL MATCH that closes a cycle answered a handful of rows. {@code MatchEdgeTraverser.next()} answers null
   * for a candidate whose end point differs from the alias the row already holds, which is the normal outcome of a closing hop (it walks
   * every neighbour of its start and one of them is the bound alias). {@code MatchStep.fetchNext} skipped such a null for the first candidate
   * of a traverser but read it as the end of the data for the next ones, and the stream stopped for good when a batch opened on a second
   * non-closing candidate.
   */
  @Nested
  class ClosingHop extends TestHelper {

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("P");
      database.getSchema().createEdgeType("Knows");
    }

    /** Every ordered pair of the {@code n} vertices is joined by an edge: the directed triangles are the ordered triples of distinct vertices. */
    private void completeDigraph(final int n) {
      database.transaction(() -> {
        final MutableVertex[] v = new MutableVertex[n];
        for (int i = 0; i < n; i++)
          v[i] = database.newVertex("P").set("id", i).save();
        for (int i = 0; i < n; i++)
          for (int j = 0; j < n; j++)
            if (i != j)
              v[i].newEdge("Knows", v[j]).save();
      });
    }

    // Regression: #12902
    @Test
    void aTriangleOnACompleteDigraphIsAnsweredInFull() {
      final int n = 12;
      completeDigraph(n);
      assertThat(rows("MATCH {type: P, as: a}.out('Knows'){as: b}.out('Knows'){as: c}.out('Knows'){as: a} RETURN a.id AS a, b.id AS b, c.id AS c"))
          .hasSize(n * (n - 1) * (n - 2));
    }

    // Regression: #12902
    @Test
    void theCommaFormOfTheClosingHopIsAnsweredInFull() {
      final int n = 12;
      completeDigraph(n);
      assertThat(rows("MATCH {type: P, as: a}.out('Knows'){as: b}.out('Knows'){as: c}, {as: c}.out('Knows'){as: a} RETURN a.id AS a, b.id AS b, c.id AS c"))
          .hasSize(n * (n - 1) * (n - 2));
    }

    // Regression: #12902
    @Test
    void aClosingHopWalkedBackwardIsAnsweredInFull() {
      final int n = 12;
      completeDigraph(n);
      // a -> b -> c and a -> c, the last one walked from c through its incoming edges: same rows as the forward closing hop
      assertThat(rows("MATCH {type: P, as: a}.out('Knows'){as: b}.out('Knows'){as: c}, {as: c}.in('Knows'){as: a} RETURN a.id AS a, b.id AS b, c.id AS c"))
          .hasSize(n * (n - 1) * (n - 2));
    }

    // Regression: #12902
    @Test
    void everyRowOfTheClosingHopIsDistinctAndValid() {
      final int n = 7;
      completeDigraph(n);
      final List<String> rows = rows(
          "MATCH {type: P, as: a}.out('Knows'){as: b}.out('Knows'){as: c}.out('Knows'){as: a} RETURN a.id AS a, b.id AS b, c.id AS c");
      assertThat(rows).hasSize(n * (n - 1) * (n - 2)).doesNotHaveDuplicates();
      for (final String row : rows) {
        final String[] ids = row.split(",");
        assertThat(ids[0]).isNotEqualTo(ids[1]);
        assertThat(ids[1]).isNotEqualTo(ids[2]);
        assertThat(ids[0]).isNotEqualTo(ids[2]);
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
      return out;
    }
  }

  /**
   * Regression test for #12903. An alias written in several patterns of one MATCH is one node: the {@code where:} of every occurrence applies to
   * it, whichever occurrence the traversal reaches it through. The planner merges the filters of an alias (it ANDs them in {@code addAliases})
   * and rebinds the merged filter to the occurrences, but the pattern the edges walk was built from copies made before the rebinding, so a node
   * bound by an occurrence that does not carry its {@code where:} was never filtered by it.
   * <p>
   * The graph is the triangle 0 -> 1 -> 2 -> 0 of vertices {@code V(id, c)} with {@code c = id}.
   */
  @Nested
  class AliasFilterMerge extends TestHelper {

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("E");
      database.transaction(() -> {
        final MutableVertex[] v = new MutableVertex[3];
        for (int i = 0; i < 3; i++)
          v[i] = database.newVertex("V").set("id", i).set("c", i).save();
        for (int i = 0; i < 3; i++)
          v[i].newEdge("E", v[(i + 1) % 3]).save();
      });
    }

    // Regression: #12903
    @Test
    void aWhereOnTheOccurrenceTheTraversalDoesNotUseStillFilters() {
      // z is typed, so the walk starts at z and reaches y through the second pattern, whose {as: y} carries no where:
      assertThat(rows("MATCH {as: x}.out(){as: y, where: (c = 0)}, {type: V, as: z}.out(){as: y} RETURN x.id AS x, y.id AS y, z.id AS z"))
          .containsExactly("2,0,2");
    }

    // Regression: #12903
    @Test
    void aWhereOnALaterOccurrenceFiltersTheNodeBoundByAnEarlierOne() {
      assertThat(rows("MATCH {type: V, as: z}.out(){as: y}, {type: V, as: x}.out(){as: y, where: (c = 0)} RETURN x.id AS x, y.id AS y, z.id AS z"))
          .containsExactly("2,0,2");
    }

    // Regression: #12903
    @Test
    void aWhereOnABareNodePatternFiltersTheNode() {
      assertThat(rows("MATCH {type: V, as: z}.out(){as: y}, {as: y, where: (c = 0)} RETURN z.id AS z, y.id AS y"))
          .containsExactly("2,0");
      assertThat(rows("MATCH {as: y, where: (c = 0)}, {type: V, as: z}.out(){as: y} RETURN z.id AS z, y.id AS y"))
          .containsExactly("2,0");
    }

    // Regression: #12903
    @Test
    void aWhereOnTheClosingHopOfACycleFiltersTheNode() {
      // y is bound by the first hop and met again by the last one, which is the only occurrence carrying the where:
      assertThat(rows("MATCH {type: V, as: x}.out(){as: y}.out(){as: z}.out(){as: w}.out(){as: y, where: (c = 0)} "
          + "RETURN x.id AS x, y.id AS y, z.id AS z, w.id AS w")).containsExactly("2,0,1,2");
    }

    // Regression: #12903
    @Test
    void theWheresOfSeveralOccurrencesAreAnded() {
      // c = 0 on one occurrence and id > 0 on the other: no vertex satisfies both
      assertThat(rows("MATCH {as: x}.out(){as: y, where: (c = 0)}, {type: V, as: z}.out(){as: y, where: (id > 0)} "
          + "RETURN x.id AS x, y.id AS y, z.id AS z")).isEmpty();
      // c >= 1 and id < 2 leave the vertex 1
      assertThat(rows("MATCH {as: x}.out(){as: y, where: (c >= 1)}, {type: V, as: z}.out(){as: y, where: (id < 2)} "
          + "RETURN x.id AS x, y.id AS y, z.id AS z")).containsExactly("0,1,0");
    }

    // Regression: #12903
    @Test
    void aDepthWhereBelongsToItsRecursiveHopAndIsNotCopiedToTheOtherOccurrencesOfItsAlias() {
      // b is bound by the plain hop a -> m -> b and met again by the recursive hop: where: ($depth = 2) means something only on the
      // recursive hop, so the plain one must not be filtered by it (no walk has given $depth a value there)
      assertThat(rows("MATCH {type: V, as: a}.out(){as: m}.out(){as: b}, {as: a}.out(){as: b, while: ($depth < 2), where: ($depth = 2)} "
          + "RETURN a.id AS a, b.id AS b")).containsExactly("0,2", "1,0", "2,1");
      // the plain where: of the other occurrence still applies, whichever of the two is written first
      assertThat(rows("MATCH {type: V, as: a}.out(){as: m}.out(){as: b, where: (id = 0)}, "
          + "{as: a}.out(){as: b, while: ($depth < 2), where: ($depth = 2)} RETURN a.id AS a, b.id AS b")).containsExactly("1,0");
      assertThat(rows("MATCH {type: V, as: a}.out(){as: b, while: ($depth < 2), where: ($depth = 2)}, "
          + "{as: a}.out(){as: m}.out(){as: b, where: (id = 0)} RETURN a.id AS a, b.id AS b")).containsExactly("1,0");
    }

    // Regression: #12903
    @Test
    void aWhereThatReadsAnotherAliasFiltersTheNodeBoundThroughAnOccurrenceWithoutIt() {
      // y is bound by the first path (x -> m -> y), whose last hop carries no where:; the second path closes on it with the only
      // where:, which reads x through $matched. Both paths are two hops long, so y is the vertex two hops from x
      assertThat(rows("MATCH {type: V, as: x}.out(){as: m}.out(){as: y}, {as: x}.out(){as: n}.out(){as: y, where: ($matched.x.id = 1)} "
          + "RETURN x.id AS x, y.id AS y")).containsExactly("1,0");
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

  /**
   * Regression test for #12937. The {@code type:}, {@code bucket:} and {@code rid:} of an alias written on one occurrence apply to the node
   * whichever occurrence the walk binds it through. The planner merges them over the occurrences and a backwards walk already uses the merged
   * values, but a forward walk took them from the item it walked, so a node reached through a chained hop ({@code outE().inV()}, which the AST
   * builder flattens into one pattern edge per method) was accepted whatever its type, bucket or RID.
   * <p>
   * Graph: V(id=0), W(id=1) and V(id=2), with W extending V; 0 -A-> 1, 0 -A-> 2, 1 -A-> 0 and 2 -A-> 0.
   */
  @Nested
  class MultiHopNodeOptions extends TestHelper {
    private String v0Rid;
    private String wRid;
    private String wBucket;

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("V");
      database.getSchema().createVertexType("W").addSuperType("V");
      database.getSchema().createEdgeType("A");
      wBucket = database.getSchema().getType("W").getBuckets(false).getFirst().getName();
      database.transaction(() -> {
        final MutableVertex v0 = database.newVertex("V").set("id", 0).save();
        final MutableVertex w1 = database.newVertex("W").set("id", 1).save();
        final MutableVertex v2 = database.newVertex("V").set("id", 2).save();
        v0Rid = v0.getIdentity().toString();
        wRid = w1.getIdentity().toString();
        v0.newEdge("A", w1).save();
        v0.newEdge("A", v2).save();
        w1.newEdge("A", v0).save();
        v2.newEdge("A", v0).save();
      });
    }

    // Regression: #12937
    @Test
    void aTypeOnAnotherOccurrenceFiltersTheNodeOfAChainedHop() {
      assertThat(rows("MATCH {type: V, as: a, where: (id = 0)}.outE('A').inV(){as: b}, {as: b, type: W} RETURN a.id AS a, b.id AS b"))
          .containsExactly("0,1");
      assertThat(rows("MATCH {type: V, as: a, where: (id = 0)}.outE('A').inV(){as: b}, {type: W, as: b}.out('A'){as: c} "
          + "RETURN a.id AS a, b.id AS b, c.id AS c")).containsExactly("0,1,0");
    }

    // Regression: #12937
    @Test
    void theOtherChainedHopsAreFilteredToo() {
      assertThat(rows("MATCH {type: V, as: a, where: (id = 0)}.bothE('A').bothV(){as: b}, {as: b, type: W} RETURN a.id AS a, b.id AS b"))
          .containsExactly("0,1", "0,1");
      // inE().outV() reaches the vertices that point at 0; only 1 is a W
      assertThat(rows("MATCH {type: V, as: a, where: (id = 0)}.inE('A').outV(){as: b}, {as: b, type: W} RETURN a.id AS a, b.id AS b"))
          .containsExactly("0,1");
    }

    // Regression: #12937
    @Test
    void aBucketOnAnotherOccurrenceFiltersTheNodeOfAChainedHop() {
      assertThat(rows("MATCH {type: V, as: a, where: (id = 0)}.outE('A').inV(){as: b}, {as: b, bucket: " + wBucket
          + "} RETURN a.id AS a, b.id AS b")).containsExactly("0,1");
    }

    // Regression: #12937
    @Test
    void aRidOnAnotherOccurrenceFiltersTheNodeOfAChainedHop() {
      assertThat(rows("MATCH {type: V, as: a, where: (id = 0)}.outE('A').inV(){as: b}, {as: b, rid: " + wRid + "} RETURN a.id AS a, b.id AS b"))
          .containsExactly("0,1");
    }

    // Regression: #12937
    @Test
    void theOptionsWrittenOnTheWalkedItemStillApply() {
      assertThat(rows("MATCH {type: V, as: a, where: (id = 0)}.outE('A').inV(){as: b, type: W} RETURN a.id AS a, b.id AS b"))
          .containsExactly("0,1");
      assertThat(rows("MATCH {type: V, as: a, where: (id = 0)}.out('A'){as: b}, {as: b, type: W} RETURN a.id AS a, b.id AS b"))
          .containsExactly("0,1");
      // V is the base type: both vertices are Vs
      assertThat(rows("MATCH {type: V, as: a, where: (id = 0)}.outE('A').inV(){as: b}, {as: b, type: V} RETURN a.id AS a, b.id AS b"))
          .containsExactly("0,1", "0,2");
    }

    // Regression: #12937
    @Test
    void theOptionsApplyToTheMultiItemSyntax() {
      assertThat(rows("MATCH {type: V, as: a, where: (id = 0)}.(outE('A').inV()){as: b}, {as: b, type: W} RETURN a.id AS a, b.id AS b"))
          .containsExactly("0,1");
    }

    // Regression: #12937
    @Test
    void anOptionalHopIsFilteredToo() {
      // the optional hop reaches 1 and 2 through two edges, two partial matches: only 1 is a W, so the other keeps its row with no b,
      // exactly as when the type is written on the walked item
      final List<String> merged = rows("MATCH {type: V, as: a, where: (id = 0)}.outE('A').inV(){as: b, optional: true}, {as: b, type: W} "
          + "RETURN a.id AS a, b.id AS b");
      assertThat(merged).containsExactly("0,1", "0,null");
      assertThat(merged).isEqualTo(
          rows("MATCH {type: V, as: a, where: (id = 0)}.outE('A').inV(){as: b, optional: true, type: W} RETURN a.id AS a, b.id AS b"));
    }

    // Regression: #12937
    @Test
    void aBackwardWalkStillTakesTheOptionsOfTheAliasItReaches() {
      // rooted at the RID of 0 (the cheapest alias), the planner walks the chained hop backwards to a: only W 1 points at 0
      assertThat(rows("MATCH {as: a}.outE('A').inV(){as: b}, {as: a, type: W}, {as: b, rid: " + v0Rid + "} RETURN a.id AS a, b.id AS b"))
          .containsExactly("1,0");
    }

    // Regression: #12937
    /**
     * With more than the planner's prefetch threshold of candidates on the far side, nothing rescues a forward walk: the plain {@code out()}
     * hop, the {@code while:} walk and the {@code .(...)} syntax have to take the type of the other occurrence themselves.
     */
    @Test
    void aForwardWalkNobodyPrefetchesForTakesTheTypeOfAnotherOccurrence() {
      database.getSchema().createEdgeType("B");
      database.transaction(() -> {
        final Vertex v0 = database.lookupByRID(new RID(v0Rid), true).asVertex();
        for (int i = 0; i < 150; i++) {
          v0.newEdge("B", database.newVertex("V").set("id", 1000 + i).save());
          v0.newEdge("B", database.newVertex("W").set("id", 2000 + i).save());
        }
      });

      final List<String> plain = rows("MATCH {as: a, rid: " + v0Rid + "}.out('B'){as: b}, {as: b, type: W} RETURN b.id AS b");
      assertThat(plain).hasSize(150);
      assertThat(plain).allMatch(id -> Integer.parseInt(id) >= 2000);

      final List<String> chained = rows("MATCH {as: a, rid: " + v0Rid + "}.outE('B').inV(){as: b}, {as: b, type: W} RETURN b.id AS b");
      assertThat(chained).isEqualTo(plain);

      final List<String> multiItem = rows("MATCH {as: a, rid: " + v0Rid + "}.(outE('B').inV()){as: b}, {as: b, type: W} RETURN b.id AS b");
      assertThat(multiItem).isEqualTo(plain);

      // depth 0 is 0 itself, a V: the type of the other occurrence decides which vertices of the walk bind b
      final List<String> recursive = rows(
          "MATCH {as: a, rid: " + v0Rid + "}.out('B'){as: b, while: ($depth < 1)}, {as: b, type: W} RETURN b.id AS b");
      assertThat(recursive).isEqualTo(plain);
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

  /**
   * Regression test for #12943. The schedule of a MATCH starts a depth-first pass at the cheapest root candidate. When that node's only neighbour
   * waits for an alias through a {@code $matched} filter, the pass schedules nothing, yet it left the node marked as visited: a later edge that
   * reached it was scheduled from it as if it were bound, and its walk started from an alias no step had bound, so the pattern answered no rows.
   * <p>
   * Graph: V0(c=1), V1(c=1), W2(c=2), W3(c=1) with 0 -A-> 1, 2 -A-> 1 and 3 -A-> 1, W extending V. The typed {@code a2} (W) is a cheaper root than
   * the {@code a0} (V, which holds every vertex).
   */
  @Nested
  class MatchedDependencyRoot extends TestHelper {

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("V");
      database.getSchema().createVertexType("W").addSuperType("V");
      database.getSchema().createEdgeType("A");
      database.transaction(() -> {
        final MutableVertex v0 = database.newVertex("V").set("id", 0).set("c", 1).save();
        final MutableVertex v1 = database.newVertex("V").set("id", 1).set("c", 1).save();
        final MutableVertex w2 = database.newVertex("W").set("id", 2).set("c", 2).save();
        final MutableVertex w3 = database.newVertex("W").set("id", 3).set("c", 1).save();
        v0.newEdge("A", v1).save();
        w2.newEdge("A", v1).save();
        w3.newEdge("A", v1).save();
      });
    }

    // Regression: #12943
    @Test
    void aMatchedWhereOnAMiddleNodeInOneChain() {
      assertThat(rows("MATCH {type: V, as: a0}.out('A'){as: a1, where: ($matched.a0.c = c)}.in('A'){type: W, as: a2} "
          + "RETURN a0.id AS a0, a1.id AS a1, a2.id AS a2")).containsExactly("0,1,2", "0,1,3", "3,1,2", "3,1,3");
    }

    // Regression: #12943
    @Test
    void theMatchedWhereInItsOwnClauseAnswersTheSame() {
      // the second spelling of the issue: the where: of a1 on a clause of its own, merged into the same pattern by the shared alias
      // (the merge onto the hop that binds a1 is #12903)
      assertThat(rows("MATCH {type: V, as: a0}.out('A'){as: a1}, {as: a1, where: ($matched.a0.c = c)}.in('A'){type: W, as: a2} "
          + "RETURN a0.id AS a0, a1.id AS a1, a2.id AS a2")).containsExactly("0,1,2", "0,1,3", "3,1,2", "3,1,3");
    }

    // Regression: #12943
    /**
     * a1 waits for a0 AND a2 through {@code $matched}: whichever end starts, its pass schedules nothing, and one root cannot bind
     * both ends before a1 (the right answer, 0,1,3 and 3,1,3, needs a second root). Before the fix this answered no rows, the second
     * end walked from unbound; it is refused now. Should the planner learn to bind a second root, assert those rows instead.
     */
    @Test
    void aMiddleNodeReadingBothEndsIsRefusedNotAnsweredWrong() {
      assertThatThrownBy(() -> rows("MATCH {type: V, as: a0}.out('A'){as: a1, where: ($matched.a0.c = c AND $matched.a2.c = c)}"
          + ".in('A'){type: W, as: a2} RETURN a0.id AS a0, a1.id AS a1, a2.id AS a2"))//
          .isExactlyInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot be evaluated");
    }

    // Regression: #12943
    /**
     * The undone start r (the cheapest root) is the only node that can walk its forward-only {@code while:} edge to n, and it is
     * never a start candidate again. Putting it back among the starts would not bind it either: only the first scheduled edge gets a
     * root step, so its edge would be walked from r unbound, which is the empty answer this statement gave before the fix. The right
     * answer (0,1,2 / 0,1,3 / 3,1,2 / 3,1,3) needs r bound by a second root; until then the statement is refused, not answered wrong.
     */
    @Test
    void anUndoneStartThatOnlyItCouldWalkFromIsRefusedNotAnsweredWrong() {
      assertThatThrownBy(() -> rows("MATCH {type: V, as: x}.out('A'){as: n, where: ($matched.x.c = c)}, "
          + "{type: W, as: r}.out('A'){as: n, while: (c > 0), maxDepth: 1} RETURN x.id AS x, n.id AS n, r.id AS r"))//
          .isExactlyInstanceOf(CommandSQLParsingException.class).hasMessageContaining("cannot be evaluated");
    }

    // Regression: #12943
    @Test
    void theSameStatementWithAnAsBigTargetStillAnswers() {
      // a2 is a V as well: not a cheaper root than a0, so the schedule never started at it
      assertThat(rows("MATCH {type: V, as: a0}.out('A'){as: a1, where: ($matched.a0.c = c)}.in('A'){type: V, as: a2} "
          + "RETURN a0.id AS a0, a1.id AS a1, a2.id AS a2")).containsExactly("0,1,0", "0,1,2", "0,1,3", "3,1,0", "3,1,2", "3,1,3");
    }

    // Regression: #12943
    @Test
    void aMatchedWhereOnTheLastNodeStillFilters() {
      assertThat(rows("MATCH {type: V, as: a0}.out('A'){as: a1}.in('A'){type: W, as: a2, where: ($matched.a0.c = c)} "
          + "RETURN a0.id AS a0, a1.id AS a1, a2.id AS a2")).containsExactly("0,1,3", "2,1,2", "3,1,3");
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

  /**
   * Regression test for #12945. The {@code pathAlias} of a {@code while:}/{@code maxDepth:} hop is the path from the hop's source to its target,
   * whichever end the planner starts the walk from. A walk started at the target (a selective {@code where:} makes it the root) crosses the
   * vertices in the opposite order and used to report them that way.
   * <p>
   * The graph is the chain 0 -A-> 1 -A-> 2 -A-> 3 of vertices {@code V(id)}.
   */
  @Nested
  class PathAliasReverseWalk extends TestHelper {

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("A");
      database.transaction(() -> {
        final MutableVertex[] v = new MutableVertex[4];
        for (int i = 0; i < 4; i++)
          v[i] = database.newVertex("V").set("id", i).save();
        for (int i = 0; i < 3; i++)
          v[i].newEdge("A", v[i + 1]).save();
      });
    }

    // Regression: #12945
    @Test
    void aForwardWalkReportsThePathFromTheSourceToTheTarget() {
      assertThat(rows("MATCH {type: V, as: a, where: (id = 3)}.in('A'){as: b, while: ($depth < 3), pathAlias: p} RETURN a.id AS a, b.id AS b, p"))
          .containsExactly("3,0,[2, 1, 0]", "3,1,[2, 1]", "3,2,[2]", "3,3,[]");
    }

    // Regression: #12945
    @Test
    void aWalkStartedAtTheTargetReportsTheSamePath() {
      final String match = "MATCH {type: V, as: a}.in('A'){type: V, as: b, where: (id < 1), while: ($depth < 3), pathAlias: p} RETURN a.id AS a, b.id AS b, p";
      assertThat(explain(match)).as("the planner must start at b and walk the hop backwards, or this test checks nothing").contains("<----");
      assertThat(rows(match)).containsExactly("0,0,[]", "1,0,[0]", "2,0,[1, 0]", "3,0,[2, 1, 0]");
    }

    // Regression: #12945
    @Test
    void anOutHopWalkedFromItsTargetReportsThePathToo() {
      final String match = "MATCH {type: V, as: a}.out('A'){type: V, as: b, where: (id = 3), while: ($depth < 3), pathAlias: p} RETURN a.id AS a, b.id AS b, p";
      assertThat(explain(match)).contains("<----");
      assertThat(rows(match)).containsExactly("0,3,[1, 2, 3]", "1,3,[2, 3]", "2,3,[3]", "3,3,[]");
    }

    // Regression: #12945
    @Test
    void aMaxDepthHopWalkedFromItsTargetReportsThePathToo() {
      final String match = "MATCH {type: V, as: a}.out('A'){type: V, as: b, where: (id = 3), maxDepth: 2, pathAlias: p} RETURN a.id AS a, b.id AS b, p";
      assertThat(explain(match)).contains("<----");
      assertThat(rows(match)).containsExactly("1,3,[2, 3]", "2,3,[3]", "3,3,[]");
    }

    // Regression: #12945
    @Test
    void theDepthAliasIsTheSameFromEitherEnd() {
      assertThat(rows("MATCH {type: V, as: a}.in('A'){type: V, as: b, where: (id < 1), while: ($depth < 3), depthAlias: d} RETURN a.id AS a, b.id AS b, d"))
          .containsExactly("0,0,0", "1,0,1", "2,0,2", "3,0,3");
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
            final Object value = row.getProperty(name);
            if (value instanceof List<?> list) {
              final List<Integer> ids = new ArrayList<>();
              for (final Object item : list) {
                // A FORWARD WALK REPORTS THE RIDS OF THE VERTICES IT CROSSED: A REVERSE WALK MUST NOT MIX A RECORD INTO THEM
                assertThat(item).as("every element of the path is a RID, whichever end the walk started from").isInstanceOf(RID.class);
                ids.add(database.lookupByRID((RID) item, true).asVertex().getInteger("id"));
              }
              sb.append(ids);
            } else
              sb.append(value);
          }
          out.add(sb.toString());
        }
      }
      out.sort(null);
      return out;
    }
  }

  /**
   * Regression test for #12960. The {@code where:} of an alias that reads {@code $depth} belongs to the variable-depth hop the alias is the target
   * of. The filter a backwards walk of another hop applies to the node it arrives at is the merged filter of the alias, which kept that condition:
   * there {@code $depth} is not bound, {@code $depth >= 1} is {@code null >= 1}, and the pattern answered no rows.
   * <p>
   * The graph is 0 -A2-> 1 -A-> 2 (A2 extends A) of vertices {@code V(id)}.
   */
  @Nested
  class DepthWhereLeftFilter extends TestHelper {

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("A");
      database.getSchema().createEdgeType("A2").addSuperType("A");
      database.transaction(() -> {
        final MutableVertex v0 = database.newVertex("V").set("id", 0).save();
        final MutableVertex v1 = database.newVertex("V").set("id", 1).save();
        final MutableVertex v2 = database.newVertex("V").set("id", 2).save();
        v0.newEdge("A2", v1).save();
        v1.newEdge("A", v2).save();
      });
    }

    // Regression: #12960
    @Test
    void aDepthWhereOnTheWhileTargetDoesNotFilterAClosingHopWalkedBackwards() {
      final String hop = "MATCH {type: V, as: a0}.in('A'){as: a2, where: ($depth >= 1), while: ($depth < 2)}";
      // the walk alone: a0 reaches a2 at depth 1 or 2
      assertThat(rows(hop + " RETURN a0.id AS a0, a2.id AS a2")).containsExactly("1,0", "2,0", "2,1");
      // closed by an A2 edge between the two ends: 0 and 1 are the only ones joined by it
      assertThat(rows(hop + ", {as: a2}-A2-{as: a0} RETURN a0.id AS a0, a2.id AS a2")).containsExactly("1,0");
    }

    // Regression: #12960
    @Test
    void theSameWithAMaxDepth() {
      assertThat(rows("MATCH {type: V, as: a0}.in('A'){as: a2, where: ($depth >= 1), maxDepth: 2}, {as: a2}-A2-{as: a0} "
          + "RETURN a0.id AS a0, a2.id AS a2")).containsExactly("1,0");
    }

    // Regression: #12960
    @Test
    void aTypedTargetAndAnAnyDirectionClosingHop() {
      assertThat(rows("MATCH {type: V, as: a0}.in('A'){as: a2, where: ($depth >= 1), while: ($depth < 2)}, {type: V, as: a2}.both(){as: a0} "
          + "RETURN a0.id AS a0, a2.id AS a2")).containsExactly("1,0", "2,1");
    }

    // Regression: #12960
    @Test
    void aWhereMixingDepthAndAPropertyIsLeftWholeToTheHopThatOwnsIt() {
      // the occurrence where: is dropped from the left filter as a whole, the property test with it: the while: hop still applies it
      assertThat(rows("MATCH {type: V, as: a0}.in('A'){as: a2, where: ($depth >= 1 AND id = 0), while: ($depth < 2)}, {as: a2}-A2-{as: a0} "
          + "RETURN a0.id AS a0, a2.id AS a2")).containsExactly("1,0");
      assertThat(rows("MATCH {type: V, as: a0}.in('A'){as: a2, where: ($depth >= 1 AND id = 1), while: ($depth < 2)}, {as: a2}-A2-{as: a0} "
          + "RETURN a0.id AS a0, a2.id AS a2")).isEmpty();
    }

    // Regression: #12960
    @Test
    void aPropertyWhereOnAnotherOccurrenceStillFiltersTheBackwardsWalk() {
      // the where: of the other occurrence reads no $depth, so the left filter keeps it
      assertThat(rows("MATCH {type: V, as: a0}.in('A'){as: a2, where: ($depth >= 1), while: ($depth < 2)}, {as: a2, where: (id = 1)}.both(){as: a0} "
          + "RETURN a0.id AS a0, a2.id AS a2")).containsExactly("2,1");
    }

    // Regression: #12960
    @Test
    void theClosingHopWrittenFirst() {
      assertThat(rows("MATCH {type: V, as: a2}-A2-{as: a0}, {type: V, as: a0}.in('A'){as: a2, where: ($depth >= 1), while: ($depth < 2)} "
          + "RETURN a0.id AS a0, a2.id AS a2")).containsExactly("1,0");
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

  /**
   * Issue #12749: a MATCH node marked {@code optional: true} whose root estimate is 0 (an empty type, or a where: an index
   * answers with nothing) emptied the whole result, because the planner short-circuited to an empty plan on any estimate of 0.
   */
  @Nested
  class OptionalEmptyEstimate extends TestHelper {

    @BeforeEach
    void graph() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE OB");
        database.command("sql", "CREATE VERTEX TYPE OA");
        database.command("sql", "CREATE PROPERTY OA.id INTEGER");
        database.command("sql", "CREATE INDEX ON OA (id) UNIQUE");
        database.command("sql", "CREATE VERTEX TYPE OEmpty");
        // SAME SHAPE AS OEmpty, BUT HOLDING ONE VERTEX NOTHING LINKS TO: ITS ESTIMATE IS NOT 0, SO IT TAKES THE NORMAL PLAN
        database.command("sql", "CREATE VERTEX TYPE OLone");
        database.command("sql", "CREATE VERTEX OLone");
        database.command("sql", "CREATE EDGE TYPE OR1");
        database.command("opencypher", "CREATE (b1:OB {id: 1}), (b2:OB {id: 2}), (a1:OA {id: 10}), (b1)-[:OR1]->(a1)");
      });
    }

    private List<String> rows(final String query) {
      final List<String> out = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          final Object e = r.getProperty("e");
          out.add(r.getProperty("b") + ":" + (e == null ? "null" : "set"));
        }
      }
      out.sort(null);
      return out;
    }

    // Regression: #12749
    @Test
    void optionalOutOnEmptyType() {
      assertThat(rows("MATCH {type: OB, as: b}-->{type: OEmpty, as: e, optional: true} RETURN b.id AS b, e AS e"))
          .containsExactly("1:null", "2:null");
    }

    // Regression: #12749
    @Test
    void optionalInOnEmptyType() {
      assertThat(rows("MATCH {type: OB, as: b}<--{type: OEmpty, as: e, optional: true} RETURN b.id AS b, e AS e"))
          .containsExactly("1:null", "2:null");
    }

    // Regression: #12749
    @Test
    void optionalAtEndOfTwoHopChain() {
      assertThat(rows("MATCH {type: OB, as: b}-OR1->{type: OA, as: a}-->{type: OEmpty, as: e, optional: true} RETURN b.id AS b, e AS e"))
          .containsExactly("1:null");
    }

    // Regression: #12749
    @Test
    void optionalWhereIndexAnswersNothing() {
      assertThat(rows("MATCH {type: OB, as: b}-->{type: OA, as: e, where: (id = 999), optional: true} RETURN b.id AS b, e AS e"))
          .containsExactly("1:null", "2:null");
    }

    // Regression: #12749
    @Test
    void optionalWhereIndexAnswersSomething() {
      assertThat(rows("MATCH {type: OB, as: b}-->{type: OA, as: e, where: (id = 10), optional: true} RETURN b.id AS b, e AS e"))
          .containsExactly("1:set", "2:null");
    }

    // Regression: #12749
    @Test
    void mandatoryNodeOnEmptyTypeStillAnswersNothing() {
      assertThat(rows("MATCH {type: OB, as: b}-->{type: OEmpty, as: e} RETURN b.id AS b, e AS e")).isEmpty();
      try (final ResultSet rs = database.query("sql", "EXPLAIN MATCH {type: OB, as: b}-->{type: OEmpty, as: e} RETURN b.id AS b, e AS e")) {
        final ExecutionPlan plan = rs.getExecutionPlan().get();
        assertThat(plan.getSteps()).anyMatch(s -> s instanceof EmptyStep);
      }
    }

    // Regression: #12749
    @Test
    void emptyTypeAnswersLikeANonEmptyTypeNothingReaches() {
      assertThat(rows("MATCH {type: OB, as: b}-->{type: OEmpty, as: e, optional: true} RETURN b.id AS b, e AS e"))
          .isEqualTo(rows("MATCH {type: OB, as: b}-->{type: OLone, as: e, optional: true} RETURN b.id AS b, e AS e"));
    }

    // Regression: #12749
    @Test
    void optionalBetweenTwoMandatoryNodesAnswersLikeANonEmptyType() {
      final List<String> emptyType = rows(
          "MATCH {type: OB, as: b}-->{type: OEmpty, as: e, optional: true}-->{type: OA, as: a} RETURN b.id AS b, e AS e");
      final List<String> lonelyType = rows(
          "MATCH {type: OB, as: b}-->{type: OLone, as: e, optional: true}-->{type: OA, as: a} RETURN b.id AS b, e AS e");
      assertThat(emptyType).isEqualTo(lonelyType);
    }

    // Regression: #12749
    @Test
    void optionalOnEmptyTypeWithMandatoryHopAfterTheRoot() {
      assertThat(rows("MATCH {type: OA, as: a}<-OR1-{type: OB, as: b}-->{type: OEmpty, as: e, optional: true} RETURN b.id AS b, e AS e"))
          .containsExactly("1:null");
    }

    // Regression: #12749
    @Test
    void notPatternOnEmptyTypeUnaffected() {
      assertThat(rows("MATCH {type: OB, as: b}, NOT {as: b}-->{type: OEmpty} RETURN b.id AS b, null AS e"))
          .containsExactly("1:null", "2:null");
    }
  }
}
