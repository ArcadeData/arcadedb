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
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.java.JavaMethodFunctionLibraryDefinition;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * @author Luigi Dell'Aquila (l.dellaquila-(at)-orientdb.com)
 */
public class TraverseStatementExecutionTest extends TestHelper {
  @Test
  void plainTraverse() {
    database.transaction(() -> {
      final String classPrefix = "testPlainTraverse_";
      database.getSchema().createVertexType(classPrefix + "V");
      database.getSchema().createEdgeType(classPrefix + "E");
      database.command("sql", "create vertex " + classPrefix + "V set name = 'a'").close();
      database.command("sql", "create vertex " + classPrefix + "V set name = 'b'").close();
      database.command("sql", "create vertex " + classPrefix + "V set name = 'c'").close();
      database.command("sql", "create vertex " + classPrefix + "V set name = 'd'").close();

      database.command("sql",
          "create edge " + classPrefix + "E from (select from " + classPrefix + "V where name = 'a') to (select from " + classPrefix
              + "V where name = 'b')").close();
      database.command("sql",
          "create edge " + classPrefix + "E from (select from " + classPrefix + "V where name = 'b') to (select from " + classPrefix
              + "V where name = 'c')").close();
      database.command("sql",
          "create edge " + classPrefix + "E from (select from " + classPrefix + "V where name = 'c') to (select from " + classPrefix
              + "V where name = 'd')").close();

      final ResultSet result = database.query("sql", "traverse out() from (select from " + classPrefix + "V where name = 'a')");

      for (int i = 0; i < 4; i++) {
        assertThat(result.hasNext()).isTrue();
        final Result item = result.next();
        assertThat(item.getMetadata("$depth")).isEqualTo(i);
      }
      assertThat(result.hasNext()).isFalse();
      result.close();
    });
  }

  @Test
  void withDepth() {
    database.transaction(() -> {
      final String classPrefix = "testWithDepth_";
      database.getSchema().createVertexType(classPrefix + "V");
      database.getSchema().createEdgeType(classPrefix + "E");
      database.command("sql", "create vertex " + classPrefix + "V set name = 'a'").close();
      database.command("sql", "create vertex " + classPrefix + "V set name = 'b'").close();
      database.command("sql", "create vertex " + classPrefix + "V set name = 'c'").close();
      database.command("sql", "create vertex " + classPrefix + "V set name = 'd'").close();

      database.command("sql",
          "create edge " + classPrefix + "E from (select from " + classPrefix + "V where name = 'a') to (select from " + classPrefix
              + "V where name = 'b')").close();
      database.command("sql",
          "create edge " + classPrefix + "E from (select from " + classPrefix + "V where name = 'b') to (select from " + classPrefix
              + "V where name = 'c')").close();
      database.command("sql",
          "create edge " + classPrefix + "E from (select from " + classPrefix + "V where name = 'c') to (select from " + classPrefix
              + "V where name = 'd')").close();

      final ResultSet result = database.query("sql",
          "traverse out() from (select from " + classPrefix + "V where name = 'a') WHILE $depth < 2");

      for (int i = 0; i < 2; i++) {
        assertThat(result.hasNext()).isTrue();
        final Result item = result.next();
        assertThat(item.getMetadata("$depth")).isEqualTo(i);
      }
      assertThat(result.hasNext()).isFalse();
      result.close();
    });
  }

  @Test
  void maxDepth() {
    database.transaction(() -> {
      final String classPrefix = "testMaxDepth";
      database.getSchema().createVertexType(classPrefix + "V");
      database.getSchema().createEdgeType(classPrefix + "E");
      database.command("sql", "create vertex " + classPrefix + "V set name = 'a'").close();
      database.command("sql", "create vertex " + classPrefix + "V set name = 'b'").close();
      database.command("sql", "create vertex " + classPrefix + "V set name = 'c'").close();
      database.command("sql", "create vertex " + classPrefix + "V set name = 'd'").close();

      database.command("sql",
          "create edge " + classPrefix + "E from (select from " + classPrefix + "V where name = 'a') to (select from " + classPrefix
              + "V where name = 'b')").close();
      database.command("sql",
          "create edge " + classPrefix + "E from (select from " + classPrefix + "V where name = 'b') to (select from " + classPrefix
              + "V where name = 'c')").close();
      database.command("sql",
          "create edge " + classPrefix + "E from (select from " + classPrefix + "V where name = 'c') to (select from " + classPrefix
              + "V where name = 'd')").close();

      ResultSet result = database.query("sql",
          "traverse out() from (select from " + classPrefix + "V where name = 'a') MAXDEPTH 1");

      for (int i = 0; i < 2; i++) {
        assertThat(result.hasNext()).isTrue();
        final Result item = result.next();
        assertThat(item.getMetadata("$depth")).isEqualTo(i);
      }
      assertThat(result.hasNext()).isFalse();
      result.close();

      result = database.query("sql", "traverse out() from (select from " + classPrefix + "V where name = 'a') MAXDEPTH 2");

      for (int i = 0; i < 3; i++) {
        assertThat(result.hasNext()).isTrue();
        final Result item = result.next();
        assertThat(item.getMetadata("$depth")).isEqualTo(i);
      }
      assertThat(result.hasNext()).isFalse();
      result.close();
    });
  }

  @Test
  void maxDepthReturnsMonotonicBallOnMultiPathGraph() {
    // Contract: TRAVERSE ... MAXDEPTH d must return the nodes reachable within d hops (the d-hop ball). That set is monotonically non-decreasing in d -- raising
    // the bound can only add nodes, never remove them -- and once d reaches the root's eccentricity the set is the whole reachable graph. This must hold
    // irrespective of edge-insertion order or of multiple paths to the same node.
    //
    // Graph (a DAG -- cycles are NOT needed to trigger the bug): R reaches X by a short path R->a->X (X at true depth 2) and a long path R->b->c->d->X (depth 4),
    // and X fans out to s1..s10. 16 nodes total. True d-hop ball sizes: d2 = 5; d>=3 = 16 (every node). The two R out-edges are created long-branch-first
    // (R->b before R->a) so the depth-first walk pops the long path first and first-reaches X at depth 4.
    //
    // Regression guard for issue #5159. Before the fix DepthFirstTraverseStep recorded a node's depth on FIRST arrival with no relaxation when a shorter path
    // arrived later, and gated subtree expansion on that recorded depth. So at MAXDEPTH 4, X was stamped depth 4 (via the long path), the gate 4 > 4 was false,
    // and X's 10-node subtree was never expanded -> 6 nodes; at MAXDEPTH 3 the long path is cut before X, so X is reached via the short path at depth 2, expanded,
    // and all 16 appear. The result thus DROPPED from 16 (d3) to 6 (d4) before returning to 16 (d5): a non-monotonic under-approximation, now yielding [16,16,16].
    database.transaction(() -> {
      final String v = "MaxDepthBallV";
      final String e = "MaxDepthBallE";
      database.getSchema().createVertexType(v);
      database.getSchema().createEdgeType(e);

      final Map<String, RID> ids = new HashMap<>();
      final String[] names = { "R", "a", "b", "c", "d", "X", "s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9", "s10" };
      for (final String name : names)
        ids.put(name, database.command("sql", "create vertex " + v + " set name = '" + name + "'").next().getIdentity().get());

      // R->b (long branch) is created before R->a (short branch) so the DFS pops the long path to X first -- the exact order that triggered the pre-fix bug. With
      // the relaxation fix the expected [16,16,16] holds for any adjacency iteration order; this order is kept only so the test keeps exercising that scenario.
      final String[][] edges = { { "R", "b" }, { "R", "a" }, { "a", "X" }, { "b", "c" }, { "c", "d" }, { "d", "X" }, //
          { "X", "s1" }, { "X", "s2" }, { "X", "s3" }, { "X", "s4" }, { "X", "s5" }, { "X", "s6" }, { "X", "s7" }, { "X", "s8" }, { "X", "s9" }, { "X", "s10" } };
      final Map<String, Object> params = new HashMap<>();
      for (final String[] edge : edges) {
        params.put("from", ids.get(edge[0]));
        params.put("to", ids.get(edge[1]));
        database.command("sql", "create edge " + e + " from :from to :to", params).close();
      }

      final int d3 = countWithinDepth(ids.get("R"), e, 3);
      final int d4 = countWithinDepth(ids.get("R"), e, 4);
      final int d5 = countWithinDepth(ids.get("R"), e, 5);

      // Every one of MAXDEPTH 3/4/5 must return the full 16-node graph. The bug yields [16, 6, 16] -- MAXDEPTH 4 loses X's whole subtree.
      assertThat(new int[] { d3, d4, d5 })
          .as("d-hop ball sizes at MAXDEPTH 3,4,5 must all be 16; a dip means raising the bound dropped reachable nodes")
          .containsExactly(16, 16, 16);
    });
  }

  @Test
  void depthMeaningPerStrategyOnMultiPathGraph() {
    // Contract: the SET a depth-bounded TRAVERSE returns does not depend on the strategy, but what $depth and $path describe does. BREADTH_FIRST reaches every
    // node first by a shortest path, so $depth is the hop distance from the root. DEPTH_FIRST reports the path its walk took, which on a multi-path graph can
    // be longer than the shortest one. In both, $path is the walk that produced $depth: it starts at the root, ends at the node and has $depth + 1 elements.
    //
    // Same DAG as maxDepthReturnsMonotonicBallOnMultiPathGraph: X is at distance 2 via R->a->X and at 4 via R->b->c->d->X, and fans out to s1..s10.
    database.transaction(() -> {
      final String v = "DepthMeaningV";
      final String e = "DepthMeaningE";
      database.getSchema().createVertexType(v);
      database.getSchema().createEdgeType(e);

      final Map<String, RID> ids = new HashMap<>();
      final Map<RID, String> namesById = new HashMap<>();
      final String[] names = { "R", "a", "b", "c", "d", "X", "s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9", "s10" };
      for (final String name : names) {
        final RID rid = database.command("sql", "create vertex " + v + " set name = '" + name + "'").next().getIdentity().get();
        ids.put(name, rid);
        namesById.put(rid, name);
      }

      final String[][] edges = { { "R", "b" }, { "R", "a" }, { "a", "X" }, { "b", "c" }, { "c", "d" }, { "d", "X" }, //
          { "X", "s1" }, { "X", "s2" }, { "X", "s3" }, { "X", "s4" }, { "X", "s5" }, { "X", "s6" }, { "X", "s7" }, { "X", "s8" }, { "X", "s9" }, { "X", "s10" } };
      final Map<String, Object> params = new HashMap<>();
      for (final String[] edge : edges) {
        params.put("from", ids.get(edge[0]));
        params.put("to", ids.get(edge[1]));
        database.command("sql", "create edge " + e + " from :from to :to", params).close();
      }

      final Map<String, Integer> distance = new HashMap<>(Map.of("R", 0, "a", 1, "b", 1, "X", 2, "c", 2, "d", 3));
      for (int i = 1; i <= 10; i++)
        distance.put("s" + i, 3);

      params.clear();
      params.put("root", ids.get("R"));

      final Map<String, Integer> depthFirstDepths = new HashMap<>();
      for (final String strategy : new String[] { "BREADTH_FIRST", "DEPTH_FIRST" }) {
        final String traverse = "traverse out('" + e + "') from :root STRATEGY " + strategy;

        final List<String> visited = new ArrayList<>();
        try (final ResultSet rs = database.query("sql", traverse, params)) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            final String name = row.getProperty("name");
            final int depth = (Integer) row.getMetadata("$depth");
            final List<String> path = new ArrayList<>();
            for (final Object step : (List<?>) row.getMetadata("$path"))
              path.add(namesById.get(((Identifiable) step).getIdentity()));
            visited.add(name);

            assertThat(path).as("%s: $path of %s", strategy, name).hasSize(depth + 1).startsWith("R").endsWith(name);
            if (strategy.equals("BREADTH_FIRST"))
              assertThat(depth).as("BREADTH_FIRST: $depth of %s is its distance from the root", name).isEqualTo(distance.get(name));
            else {
              assertThat(depth).as("DEPTH_FIRST: $depth of %s is the length of a real walk, never shorter than the distance", name)
                  .isGreaterThanOrEqualTo(distance.get(name));
              depthFirstDepths.put(name, depth);
            }
          }
        }
        assertThat(visited).as("%s visits every node once", strategy).containsExactlyInAnyOrder(names);

        // The 2-hop ball is the same whichever way it is bounded and whichever strategy walks it.
        assertThat(namesOf("traverse out('" + e + "') from :root MAXDEPTH 2 STRATEGY " + strategy, params)).as("%s MAXDEPTH 2", strategy)
            .containsExactlyInAnyOrder("R", "a", "b", "c", "X");
        assertThat(namesOf("traverse out('" + e + "') from :root WHILE $depth <= 2 STRATEGY " + strategy, params)).as("%s WHILE $depth <= 2", strategy)
            .containsExactlyInAnyOrder("R", "a", "b", "c", "X");
      }

      // The edges are created long-branch-first, so the depth-first walk reaches X through R->b->c->d->X: without this the DEPTH_FIRST half above would pin
      // nothing, since on a tree the two strategies report the same depths.
      assertThat(depthFirstDepths.get("X")).as("DEPTH_FIRST reports X at the depth of the long branch it walked").isEqualTo(4);

      // Filtering the emitted rows by $depth therefore gives the ball only where $depth is the distance, that is under BREADTH_FIRST. Under DEPTH_FIRST the same
      // filter drops X (and does not bound the walk either): MAXDEPTH or WHILE is the way to bound a depth-first traversal.
      assertThat(namesOf("select name from (traverse out('" + e + "') from :root STRATEGY BREADTH_FIRST) where $depth <= 2", params))
          .containsExactlyInAnyOrder("R", "a", "b", "c", "X");
      assertThat(namesOf("select name from (traverse out('" + e + "') from :root STRATEGY DEPTH_FIRST) where $depth <= 2", params))
          .containsExactlyInAnyOrder("R", "a", "b", "c");
    });
  }

  @Test
  void historyIsAnOrdinaryVariableName() {
    // TRAVERSE never set a $history variable, so reserving the name only refused it to users. The context variables TRAVERSE does set stay reserved.
    try (final ResultSet rs = database.command("sqlscript", "LET $history = 42; RETURN $history;")) {
      assertThat(rs.next().<Object>getProperty("value")).isEqualTo(42);
    }
    for (final String reserved : new String[] { "depth", "path", "stack" })
      assertThatThrownBy(() -> database.command("sqlscript", "LET $" + reserved + " = 1; RETURN $" + reserved + ";").close())
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("reserved");
  }

  private List<String> namesOf(final String query, final Map<String, Object> params) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query, params)) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    return names;
  }

  private int countWithinDepth(final RID root, final String edgeType, final int maxDepth) {
    final Map<String, Object> params = new HashMap<>();
    params.put("root", root);
    try (final ResultSet rs = database.query("sql",
        "select count(*) as c from (traverse out('" + edgeType + "') from :root MAXDEPTH " + maxDepth + ")", params)) {
      return ((Number) rs.next().getProperty("c")).intValue();
    }
  }

  @Test
  void breadthFirstOrder() {
    // Contract: STRATEGY BREADTH_FIRST must visit the graph level by level -- every node at depth d is emitted before any node at depth d+1. That level-ordering
    // is the definition of a breadth-first traversal and the only observable difference from DEPTH_FIRST. (Sibling order *within* a level is intentionally not
    // asserted: TRAVERSE has no clause to control expansion order -- SQLParser.g4:217, only MAXDEPTH/WHILE/LIMIT/STRATEGY -- and BFS does not guarantee it.) On
    // the balanced binary tree below (1 -> {2,3}; 2 -> {4,5}; 3 -> {6,7}) the emitted $depth sequence of a correct BFS is therefore exactly [0,1,1,2,2,2,2] for
    // any sibling order. A linear chain cannot catch a violation because BFS and DFS emit identically on it; distinguishing the two strategies requires two
    // branches of equal depth. depthFirstOrder() is the DFS counterpart on the same tree -- the two together pin the strategies apart.
    database.transaction(() -> {
      final String v = "BfsLevelV";
      final String e = "BfsLevelE";
      database.getSchema().createVertexType(v);
      database.getSchema().createEdgeType(e);

      final Map<String, RID> ids = new HashMap<>();
      for (int n = 1; n <= 7; n++)
        ids.put("" + n, database.command("sql", "create vertex " + v + " set name = '" + n + "'").next().getIdentity().get());

      final int[][] edges = { { 1, 2 }, { 1, 3 }, { 2, 4 }, { 2, 5 }, { 3, 6 }, { 3, 7 } };
      final Map<String, Object> params = new HashMap<>();
      for (final int[] edge : edges) {
        params.put("from", ids.get("" + edge[0]));
        params.put("to", ids.get("" + edge[1]));
        database.command("sql", "create edge " + e + " from :from to :to", params).close();
      }

      params.clear();
      params.put("root", ids.get("1"));
      final List<String> names = new ArrayList<>();
      final List<Integer> depths = new ArrayList<>();
      try (final ResultSet result = database.query("sql",
          "traverse out('" + e + "') from :root STRATEGY BREADTH_FIRST", params)) {
        while (result.hasNext()) {
          final Result item = result.next();
          names.add(item.getProperty("name"));
          depths.add((Integer) item.getMetadata("$depth"));
        }
      }

      // Completeness: every node is visited exactly once (the defect is order, not which nodes are reached).
      assertThat(names).containsExactlyInAnyOrder("1", "2", "3", "4", "5", "6", "7");
      // Level ordering: the depth sequence rises monotonically by level. The DFS stack underlying BREADTH_FIRST instead emits [0,1,2,2,1,2,2], diving into node
      // 2's children before visiting node 3.
      assertThat(depths).containsExactly(0, 1, 1, 2, 2, 2, 2);
    });
  }

  @Test
  void depthFirstOrder() {
    // Contract: STRATEGY DEPTH_FIRST (also the default when no STRATEGY is given) must fully explore one child's subtree before moving to the next sibling -- so
    // it descends to depth 2 and back up before visiting the second depth-1 node. This is the mirror of breadthFirstOrder() on the same balanced binary tree
    // (1 -> {2,3}; 2 -> {4,5}; 3 -> {6,7}): a correct DFS emits the $depth sequence [0,1,2,2,1,2,2] (one subtree drained fully, then the other) for any sibling
    // order, versus BFS's [0,1,1,2,2,2,2]. It is exactly this dive-before-breadth shape that BREADTH_FIRST was wrongly producing before the fix. As in the BFS
    // test, sibling order within the tree is not asserted (TRAVERSE exposes no expansion-order clause).
    database.transaction(() -> {
      final String v = "DfsLevelV";
      final String e = "DfsLevelE";
      database.getSchema().createVertexType(v);
      database.getSchema().createEdgeType(e);

      final Map<String, RID> ids = new HashMap<>();
      for (int n = 1; n <= 7; n++)
        ids.put("" + n, database.command("sql", "create vertex " + v + " set name = '" + n + "'").next().getIdentity().get());

      final int[][] edges = { { 1, 2 }, { 1, 3 }, { 2, 4 }, { 2, 5 }, { 3, 6 }, { 3, 7 } };
      final Map<String, Object> params = new HashMap<>();
      for (final int[] edge : edges) {
        params.put("from", ids.get("" + edge[0]));
        params.put("to", ids.get("" + edge[1]));
        database.command("sql", "create edge " + e + " from :from to :to", params).close();
      }

      params.clear();
      params.put("root", ids.get("1"));
      final List<String> names = new ArrayList<>();
      final List<Integer> depths = new ArrayList<>();
      try (final ResultSet result = database.query("sql",
          "traverse out('" + e + "') from :root STRATEGY DEPTH_FIRST", params)) {
        while (result.hasNext()) {
          final Result item = result.next();
          names.add(item.getProperty("name"));
          depths.add((Integer) item.getMetadata("$depth"));
        }
      }

      // Completeness: every node visited exactly once.
      assertThat(names).containsExactlyInAnyOrder("1", "2", "3", "4", "5", "6", "7");
      // Depth-first ordering: one level-1 subtree is drained to depth 2 before the other level-1 node is visited.
      assertThat(depths).containsExactly(0, 1, 2, 2, 1, 2, 2);
    });
  }

  @Test
  void traverseInBatchTx() {
    database.transaction(() -> {
      String script = """
          drop type testTraverseInBatchTx_V if exists unsafe;
          create vertex type testTraverseInBatchTx_V;
          create property testTraverseInBatchTx_V.name STRING;
          drop type testTraverseInBatchTx_E if exists unsafe;
          create edge type testTraverseInBatchTx_E;
          begin;
          insert into testTraverseInBatchTx_V(name) values ('a'), ('b'), ('c');
          create edge testTraverseInBatchTx_E from (select from testTraverseInBatchTx_V where name = 'a') to (select from testTraverseInBatchTx_V where name = 'b');
          create edge testTraverseInBatchTx_E from (select from testTraverseInBatchTx_V where name = 'b') to (select from testTraverseInBatchTx_V where name = 'c');
          let top = (select * from (traverse in('testTraverseInBatchTx_E') from (select from testTraverseInBatchTx_V where name='c')) where in('testTraverseInBatchTx_E').size() == 0);
          commit;
          return $top;
          """;
      final ResultSet result = database.command("sqlscript", script);
      assertThat(result.hasNext()).isTrue();
      result.next();
      assertThat(result.hasNext()).isFalse();
      result.close();
    });
  }

  @Test
  void branchingTreeTraverse() {
    // Regression test for the ArrayList->ArrayDeque swap on entryPoints. A shallow but wide tree stresses the deque depth more than any linear chain covered by
    // the other tests; with the old ArrayList the addFirst/removeFirst hot path was O(n) and the full traversal was O(n^2), which made non-trivial subgraphs
    // visibly slow even though the visited count was small. Correctness (total visited, per-depth count) must be unchanged.
    database.transaction(() -> {
      final String v = "BranchingTreeV";
      final String e = "BranchingTreeE";
      database.getSchema().createVertexType(v);
      database.getSchema().createEdgeType(e);

      final int fanout = 20;
      final RID root = database.command("sql", "create vertex " + v + " set name = 'root'").next().getIdentity().get();
      final Map<String, Object> params = new HashMap<>();
      params.put("from", root);

      int expectedTotal = 1;
      for (int i = 0; i < fanout; i++) {
        final RID child = database.command("sql", "create vertex " + v + " set name = 'c" + i + "'").next().getIdentity().get();
        params.put("to", child);
        database.command("sql", "create edge " + e + " from :from to :to", params).close();
        expectedTotal++;
        for (int j = 0; j < fanout; j++) {
          final RID grand = database.command("sql", "create vertex " + v + " set name = 'g" + i + "_" + j + "'").next().getIdentity().get();
          params.put("from", child);
          params.put("to", grand);
          database.command("sql", "create edge " + e + " from :from to :to", params).close();
          expectedTotal++;
        }
        params.put("from", root);
      }

      params.clear();
      params.put("root", root);
      try (final ResultSet rs = database.query("sql", "select count(*) as c from (traverse out('" + e + "') from :root)", params)) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(((Number) rs.next().getProperty("c")).intValue()).isEqualTo(expectedTotal);
      }
    });
  }

  @Test
  void postFilterPushdownByType() {
    // Outer `SELECT ... FROM (TRAVERSE ...) WHERE @type = 'X'` should evaluate the @type filter inside the traverse step, so non-matching vertices are visited
    // (to keep expansion correct) but not emitted. Correctness is what this test guards; the perf win is that the outer SubQueryStep no longer shuttles every
    // intermediate vertex through a FilterStep.
    database.transaction(() -> {
      final String folder = "PushdownFolderV";
      final String leaf = "PushdownLeafV";
      final String edge = "PushdownE";
      database.getSchema().createVertexType(folder);
      database.getSchema().createVertexType(leaf);
      database.getSchema().createEdgeType(edge);

      final RID root = database.command("sql", "create vertex " + folder + " set name = 'root'").next().getIdentity().get();
      final Map<String, Object> params = new HashMap<>();
      int expectedLeaves = 0;
      for (int i = 0; i < 5; i++) {
        final RID sub = database.command("sql", "create vertex " + folder + " set name = 'sub" + i + "'").next().getIdentity().get();
        params.clear();
        params.put("from", root);
        params.put("to", sub);
        database.command("sql", "create edge " + edge + " from :from to :to", params).close();
        for (int j = 0; j < 4; j++) {
          final RID l = database.command("sql", "create vertex " + leaf + " set name = 'leaf" + i + "_" + j + "'").next().getIdentity().get();
          params.clear();
          params.put("from", sub);
          params.put("to", l);
          database.command("sql", "create edge " + edge + " from :from to :to", params).close();
          expectedLeaves++;
        }
      }

      params.clear();
      params.put("root", root);
      try (final ResultSet rs = database.query("sql",
          "select @rid as rid, @type as t from (traverse out('" + edge + "') from :root) where @type = '" + leaf + "'", params)) {
        int count = 0;
        while (rs.hasNext()) {
          final Result r = rs.next();
          assertThat((String) r.getProperty("t")).isEqualTo(leaf);
          count++;
        }
        assertThat(count).isEqualTo(expectedLeaves);
      }

      // Count form - the pushdown should not change count-aggregation semantics.
      try (final ResultSet rs = database.query("sql",
          "select count(*) as c from (traverse out('" + edge + "') from :root) where @type = '" + leaf + "'", params)) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(((Number) rs.next().getProperty("c")).intValue()).isEqualTo(expectedLeaves);
      }

      // Safety: when outer WHERE references a LET variable, pushdown must NOT fire (because the LET lives in the outer scope) and behavior must still be
      // correct.
      try (final ResultSet rs = database.query("sql",
          "select count(*) as c from (traverse out('" + edge + "') from :root) let $t = '" + leaf + "' where @type = $t", params)) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(((Number) rs.next().getProperty("c")).intValue()).isEqualTo(expectedLeaves);
      }
    });
  }

  @Test
  void traverseFromRID() {
    database.command("sql", "CREATE VERTEX TYPE TVtx IF NOT EXISTS");
    database.command("sql", "CREATE EDGE TYPE TEdg IF NOT EXISTS");

    database.transaction(() -> {
      RID newVtx0Id = database.command("sql", "CREATE VERTEX TVtx").next().getIdentity().get();
      RID newVtx1Id = database.command("sql", "CREATE VERTEX TVtx").next().getIdentity().get();

      Map<String, Object> params = new HashMap<>();
      params.put("fromRid", newVtx0Id);
      params.put("toRid", newVtx1Id);
      RID newEdgRid = database.command("sql", "CREATE EDGE TEdg FROM :fromRid TO :toRid", params).next().getIdentity().get();

      params.clear();
      params.put("rid", newVtx0Id);
      String traverseQuery = "SELECT FROM (TRAVERSE out('TEdg') FROM :rid MAXDEPTH 1)";
      //This also does not recognize RID parameter
      //String traverseQuery="SELECT FROM (TRAVERSE inV() FROM :rid MAXDEPTH 1)";
      database.command("sql", traverseQuery, params);
    });
  }

  /**
   * A LINK property holds a bare RID, not a loaded record: the depth-first step cast it straight to Document and
   * threw ClassCastException, while the breadth-first step loaded it first.
   */
  @Test
  void traverseLinkFieldBothStrategies() {
    database.getSchema().createDocumentType("TLinkNode");
    database.transaction(() -> {
      final RID root = database.newDocument("TLinkNode").set("name", "root").save().getIdentity();
      final RID mid = database.newDocument("TLinkNode").set("name", "mid").set("parent", root).save().getIdentity();
      database.newDocument("TLinkNode").set("name", "leaf").set("parent", mid).save();
    });

    for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" }) {
      final List<String> names = new ArrayList<>();
      try (final ResultSet rs = database.query("sql",
          "traverse parent from (select from TLinkNode where name = 'leaf') strategy " + strategy)) {
        rs.forEachRemaining(r -> names.add(r.getProperty("name")));
      }
      assertThat(names).as(strategy).containsExactly("leaf", "mid", "root");
    }
  }

  // ---- #8795: TRAVERSE runs its projection only on vertices that can still expand ----
  // TRAVERSE ran its projection on every vertex it visited, including those at MAXDEPTH, and dropped the result
  // afterwards. On a graph that fans out the last level is the largest, so most of the out() work loaded neighbor
  // lists nobody used. The projection must run only on vertices that can still expand.
  // The class is public because the projection below is registered as a Java function library and invoked reflectively.

  private static final AtomicInteger DEPTH_PROJECTION_TOUCHED = new AtomicInteger();

  /** The projection under test: counts its calls and leads nowhere. */
  public static Object touch(final Object ignored) {
    DEPTH_PROJECTION_TOUCHED.incrementAndGet();
    return List.of();
  }

  private void createDepthProjectionFixture() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    // A CHAIN OF 6 VERTICES, SO MAXDEPTH 3 REACHES VERTEX 3 AND NOTHING BEYOND
    database.transaction(() -> {
      MutableVertex prev = null;
      for (int i = 0; i < 6; i++) {
        final MutableVertex v = database.newVertex("V").set("id", i).save();
        if (prev != null)
          prev.newEdge("E", v);
        prev = v;
      }
    });
    try {
      database.getSchema().registerFunctionLibrary(
          new JavaMethodFunctionLibraryDefinition("t8795", TraverseStatementExecutionTest.class.getMethod("touch", Object.class)));
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Regression test for issue #8795. */
  @Test
  void projectionDoesNotRunOnVerticesAtMaxDepth() {
    createDepthProjectionFixture();
    try {
      for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" }) {
        DEPTH_PROJECTION_TOUCHED.set(0);
        final List<Integer> ids = new ArrayList<>();
        try (final ResultSet rs = database.query("sql",
            "TRAVERSE out('E'), `t8795.touch`(@rid) FROM (SELECT FROM V WHERE id = 0) MAXDEPTH 3 STRATEGY " + strategy)) {
          while (rs.hasNext())
            ids.add(rs.next().<Integer>getProperty("id"));
        }
        assertThat(ids).as(strategy).containsExactlyInAnyOrder(0, 1, 2, 3);
        // DEPTH 0, 1 AND 2 EXPAND; THE VERTEX AT DEPTH 3 DOES NOT
        assertThat(DEPTH_PROJECTION_TOUCHED.get()).as(strategy).isEqualTo(3);
      }
    } finally {
      database.getSchema().unregisterFunctionLibrary("t8795");
    }
  }

  // ---- #9778: both TRAVERSE strategies accept the same entry points ----
  // The two TRAVERSE strategies differ in the order they visit nodes and in nothing else, so a row that is a valid entry
  // point for one is a valid entry point for the other. The breadth-first step turned a one-column row holding a bare RID
  // (SELECT @rid ..., or a LINK property) into no entry point at all and answered an empty result, while the depth-first
  // step loaded the record and walked the whole graph.

  private static final String[] ENTRY_POINT_SOURCES = {//
      "[%s]",//
      "(SELECT @this AS v FROM V WHERE name = 'a')",//
      "(SELECT FROM V WHERE name = 'a')",//
      "(SELECT @rid FROM V WHERE name = 'a')",//
      "(SELECT @rid AS r FROM V WHERE name = 'a')",//
      "(SELECT link FROM L)",//
      "(SELECT expand(link) FROM L)" };

  /** Creates the a -> b -> c chain plus a document type L linking to a, and returns the RID of a. */
  private String createEntryPointFixture() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.getSchema().createDocumentType("L").createProperty("link", Type.LINK);

    final String[] aRid = new String[1];
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("V").set("name", "a").save();
      final MutableVertex b = database.newVertex("V").set("name", "b").save();
      final MutableVertex c = database.newVertex("V").set("name", "c").save();
      a.newEdge("E", b);
      b.newEdge("E", c);
      database.newDocument("L").set("link", a.getIdentity()).save();
      aRid[0] = a.getIdentity().toString();
    });
    return aRid[0];
  }

  /** Regression test for issue #9778. */
  @Test
  void everyEntryPointShapeTraversesTheWholeGraphUnderBothStrategies() {
    final String aRid = createEntryPointFixture();
    for (final String source : ENTRY_POINT_SOURCES) {
      final String from = source.formatted(aRid);
      assertThat(traverseNames(from, "DEPTH_FIRST")).as("DEPTH_FIRST from %s", from).containsExactlyInAnyOrder("a", "b", "c");
      assertThat(traverseNames(from, "BREADTH_FIRST")).as("BREADTH_FIRST from %s", from).containsExactlyInAnyOrder("a", "b", "c");
    }
  }

  /**
   * Regression test for issue #9778.
   * <p>
   * A row of two or more columns is not an entry point under either strategy. Pinned here for what the issue asks of every
   * shape: the two strategies give the same answer.
   */
  @Test
  void aMultiColumnRowGivesTheSameAnswerUnderBothStrategies() {
    createEntryPointFixture();
    final String from = "(SELECT @rid AS r, name FROM V WHERE name = 'a')";
    assertThat(traverseNames(from, "BREADTH_FIRST")).isEqualTo(traverseNames(from, "DEPTH_FIRST"));
  }

  /**
   * Regression test for issue #9778.
   * <p>
   * A LINK left null projects a one-column row with nothing to start from: skipped by both strategies, never an error.
   */
  @Test
  void aNullLinkIsSkippedByBothStrategies() {
    createEntryPointFixture();
    database.transaction(() -> database.newDocument("L").save());

    for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" })
      assertThat(traverseNames("(SELECT link FROM L)", strategy)).as(strategy).containsExactlyInAnyOrder("a", "b", "c");
  }

  /**
   * Regression test for issue #9778.
   * <p>
   * A LINK whose record was deleted has nothing to start from either: skipped like a null one, not a failed query.
   */
  @Test
  void aLinkToADeletedRecordIsSkippedByBothStrategies() {
    createEntryPointFixture();
    database.transaction(() -> {
      final MutableVertex gone = database.newVertex("V").set("name", "gone").save();
      database.newDocument("L").set("link", gone.getIdentity()).save();
      gone.delete();
    });

    for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" })
      assertThat(traverseNames("(SELECT link FROM L)", strategy)).as(strategy).containsExactlyInAnyOrder("a", "b", "c");
  }

  private Set<String> traverseNames(final String from, final String strategy) {
    final Set<String> names = new HashSet<>();
    try (final ResultSet rs = database.query("sql", "TRAVERSE out() FROM " + from + " STRATEGY " + strategy)) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    return names;
  }

  /*
   * Regression test for #12084: a TRAVERSE target that is a context variable ({@code FROM $x}, {@code FROM $parent.$current}
   * in a LET subquery) was resolved as a type name and failed with "Type with name '$x' was not found", while SELECT FROM the
   * same variable works.
   */
  private void createTraverseFromVariableGraph() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE N");
      database.command("sql", "CREATE EDGE TYPE L");
      database.command("sql", "CREATE PROPERTY N.children LIST OF N");
      database.command("sql", "CREATE VERTEX N SET name = 'A'");
      database.command("sql", "CREATE VERTEX N SET name = 'B'");
      database.command("sql", "CREATE VERTEX N SET name = 'C'");
      database.command("sql", "CREATE VERTEX N SET name = 'D'");
      database.command("sql", "CREATE EDGE L FROM (SELECT FROM N WHERE name = 'A') TO (SELECT FROM N WHERE name = 'B')");
      database.command("sql", "CREATE EDGE L FROM (SELECT FROM N WHERE name = 'C') TO (SELECT FROM N WHERE name = 'D')");
      database.command("sql", "UPDATE N SET children = (SELECT FROM N WHERE name = 'C') WHERE name = 'A'");
    });
  }

  // Regression: #12084
  @Test
  void parentCurrentInLetSubquery() {
    createTraverseFromVariableGraph();
    assertThat(letSize("SELECT expand(out()) FROM $parent.$current")).isEqualTo(1);
    assertThat(letSize("TRAVERSE out() FROM $parent.$current")).isEqualTo(2);
  }

  // Regression: #12084
  @Test
  void parentCurrentLinkListInLetSubquery() {
    createTraverseFromVariableGraph();
    assertThat(letSize("SELECT FROM $parent.$current.children")).isEqualTo(1);
    assertThat(letSize("TRAVERSE out() FROM $parent.$current.children")).isEqualTo(2);
  }

  // Regression: #12084
  /**
   * The variable is read again for every outer row: with two outer rows, each one gets the traversal of its own
   * {@code $parent.$current}, not the one of the row that happened to be planned first.
   */
  @Test
  void parentCurrentIsResolvedPerOuterRow() {
    createTraverseFromVariableGraph();
    final Map<String, List<String>> reachedByRow = new HashMap<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT name, $c.name AS reached FROM N LET $c = (TRAVERSE out() FROM $parent.$current) WHERE name = 'A' OR name = 'C'")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final List<String> reached = new ArrayList<>(row.<Collection<String>>getProperty("reached"));
        Collections.sort(reached);
        reachedByRow.put(row.getProperty("name"), reached);
      }
    }
    assertThat(reachedByRow).containsOnlyKeys("A", "C");
    assertThat(reachedByRow.get("A")).containsExactly("A", "B");
    assertThat(reachedByRow.get("C")).containsExactly("C", "D");
  }

  // Regression: #12084
  @Test
  void scriptVariableBoundToResultSet() {
    createTraverseFromVariableGraph();
    assertThat(script("LET $x = SELECT FROM N WHERE name = 'A'; TRAVERSE out() FROM $x;")).containsExactly("A", "B");
    assertThat(script("LET $x = SELECT FROM N WHERE name = 'A' OR name = 'C'; TRAVERSE out() FROM $x;"))
        .containsExactlyInAnyOrder("A", "B", "C", "D");
  }

  // Regression: #12084
  @Test
  void scriptVariableBoundToSingleRecord() {
    createTraverseFromVariableGraph();
    assertThat(script("LET $r = SELECT FROM N WHERE name = 'A'; LET $x = $r[0]; TRAVERSE out() FROM $x;"))
        .containsExactly("A", "B");
  }

  // Regression: #12084
  @Test
  void scriptVariableBoundToRidAndRidList() {
    createTraverseFromVariableGraph();
    assertThat(script("LET $r = SELECT FROM N WHERE name = 'A'; LET $x = $r[0].@rid; TRAVERSE out() FROM $x;"))
        .containsExactly("A", "B");
    assertThat(script("LET $r = SELECT FROM N WHERE name = 'A' OR name = 'C'; LET $x = $r.@rid; TRAVERSE out() FROM $x;"))
        .containsExactlyInAnyOrder("A", "B", "C", "D");
  }

  // Regression: #12084
  @Test
  void scriptVariableWithModifier() {
    createTraverseFromVariableGraph();
    assertThat(script("LET $x = SELECT FROM N WHERE name = 'A' OR name = 'C' ORDER BY name; TRAVERSE out() FROM $x[1];"))
        .containsExactly("C", "D");
  }

  // Regression: #12084
  @Test
  void nullOrUnknownVariableTraversesNothingAsSelectDoes() {
    createTraverseFromVariableGraph();
    assertThat(script("LET $x = null; SELECT FROM $x;")).isEmpty();
    assertThat(script("LET $x = null; TRAVERSE out() FROM $x;")).isEmpty();
    assertThat(script("SELECT FROM $unknown;")).isEmpty();
    assertThat(script("TRAVERSE out() FROM $unknown;")).isEmpty();
    assertThat(names(database.query("sql", "SELECT FROM $unknown"))).isEmpty();
    assertThat(names(database.query("sql", "TRAVERSE out() FROM $unknown"))).isEmpty();
  }

  // Regression: #12084
  @Test
  void typeTargetStillWorks() {
    createTraverseFromVariableGraph();
    assertThat(names(database.query("sql", "TRAVERSE out() FROM N"))).containsExactlyInAnyOrder("A", "B", "C", "D");
  }

  // Regression: #12084
  /**
   * A back-tick quoted {@code `$Q`} is a name, not a context variable (see {@code Identifier.isQuoted()}): TRAVERSE read it as a
   * type name before this fix and still does, while the unquoted {@code $Q} is now the variable.
   */
  @Test
  void quotedDollarIdentifierStaysATypeName() {
    createTraverseFromVariableGraph();
    database.getSchema().createVertexType("$Q");
    database.transaction(() -> database.newVertex("$Q").set("name", "Q").save());
    assertThat(script("LET $Q = SELECT FROM N WHERE name = 'A'; TRAVERSE out() FROM `$Q`;")).containsExactly("Q");
    assertThat(script("LET $Q = SELECT FROM N WHERE name = 'A'; TRAVERSE out() FROM $Q;")).containsExactly("A", "B");
    assertThat(names(database.query("sql", "TRAVERSE out() FROM `$Q`"))).containsExactly("Q");
  }

  // ---- #14763: a walk the depth does not bound expands every record once ----
  // The depth-first strategy walked the whole subtree of a record again each time a shorter path reached it. Only a walk whose
  // expansion depends on the depth needs that (see AbstractTraverseStep.depthSensitive): in any other one it visits again what it
  // emitted already, which on a chain with shortcuts is quadratic.

  private static final String EXPAND_FUNCTION = "traverseStatement_expand";

  /** Runs {@code body} with a projection that counts the records it expands. */
  private void withCountingExpansion(final Consumer<AtomicInteger> body) {
    final AtomicInteger expansions = new AtomicInteger();
    final SQLQueryEngine sql = (SQLQueryEngine) database.getQueryEngine("sql");
    sql.getFunctionFactory().register(new SQLFunctionAbstract(EXPAND_FUNCTION) {
      @Override
      public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
          final CommandContext context) {
        expansions.incrementAndGet();
        return currentRecord.asVertex().getVertices(Vertex.DIRECTION.OUT, "E");
      }

      @Override
      public String getSyntax() {
        return EXPAND_FUNCTION + "()";
      }
    });
    try {
      body.accept(expansions);
    } finally {
      sql.getFunctionFactory().unregister(EXPAND_FUNCTION);
    }
  }

  /** r -> c0 -> c1 -> ... -> c(3k), then r -> a1 -> ... -> ak with the shortcuts a(i) -> c(3i). Returns the number of vertices. */
  private int createChainWithShortcuts(final int k) {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.transaction(() -> {
      final MutableVertex root = database.newVertex("V").set("name", "r").save();
      final MutableVertex[] chain = new MutableVertex[3 * k + 1];
      for (int i = 0; i < chain.length; i++) {
        chain[i] = database.newVertex("V").set("name", "c" + i).save();
        // THE EDGE TO THE CHAIN COMES FIRST, SO THE DEPTH-FIRST WALK GOES DOWN THE LONG CHAIN BEFORE IT MEETS THE SHORTCUTS
        (i == 0 ? root : chain[i - 1]).newEdge("E", chain[i]);
      }
      MutableVertex previous = root;
      for (int i = 1; i <= k; i++) {
        final MutableVertex a = database.newVertex("V").set("name", "a" + i).save();
        previous.newEdge("E", a);
        a.newEdge("E", chain[3 * i]);
        previous = a;
      }
    });
    return 1 + 3 * k + 1 + k;
  }

  // Regression: #14763
  @Test
  void aWalkTheDepthDoesNotBoundExpandsEveryRecordOnceWhateverTheShortcuts() {
    final int vertices = createChainWithShortcuts(50);
    withCountingExpansion(expansions -> {
      for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" })
        for (final String bound : new String[] { "", " WHILE name <> 'none'", " WHILE name <> '$depth'" }) {
          expansions.set(0);
          final String sql = "TRAVERSE " + EXPAND_FUNCTION + "() FROM (SELECT FROM V WHERE name = 'r')" + bound + " STRATEGY " + strategy;
          assertThat(names(database.query("sql", sql))).as(sql).hasSize(vertices).doesNotHaveDuplicates();
          assertThat(expansions.get()).as("expansions of " + sql).isEqualTo(vertices);
        }
    });
  }

  /**
   * The long way to X is walked first and reaches it at depth 4, the short one at depth 2. Whatever reads the depth and finds
   * nothing below X at depth 4 must still get what it finds at depth 2: a MAXDEPTH, a WHILE and a projection, quoted or not.
   */
  // Regression: #14763
  @Test
  void aWalkThatReadsTheDepthAnywhereStillFollowsTheShorterPath() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.getSchema().createEdgeType("Leaf");
    database.transaction(() -> {
      final Map<String, MutableVertex> vertices = new HashMap<>();
      for (final String name : new String[] { "R", "b", "c", "d", "X", "a", "s0", "s1", "s2" })
        vertices.put(name, database.newVertex("V").set("name", name).save());
      for (final String edge : new String[] { "R b", "R a", "b c", "c d", "d X", "a X" }) {
        final String[] ends = edge.split(" ");
        vertices.get(ends[0]).newEdge("E", vertices.get(ends[1]));
      }
      for (final String leaf : new String[] { "s0", "s1", "s2" })
        vertices.get("X").newEdge("Leaf", vertices.get(leaf));
    });

    final String from = " FROM (SELECT FROM V WHERE name = 'R')";
    for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" }) {
      for (final String bound : new String[] { " MAXDEPTH 4", " WHILE $depth <= 4", " WHILE `$depth` <= 4", " WHILE $path.size() <= 5" }) {
        final String sql = "TRAVERSE out()" + from + bound + " STRATEGY " + strategy;
        assertThat(names(database.query("sql", sql))).as(sql).containsExactlyInAnyOrder("R", "b", "c", "d", "X", "a", "s0", "s1", "s2");
      }
      // X HAS A LEAF OF INDEX 2, THE DEPTH OF THE SHORT PATH, AND NONE OF INDEX 4, THE DEPTH OF THE LONG ONE
      for (final String index : new String[] { "$depth", "`$depth`" }) {
        final String sql = "TRAVERSE out('E'), out('Leaf')[" + index + "]" + from + " STRATEGY " + strategy;
        assertThat(names(database.query("sql", sql))).as(sql).hasSize(7).contains("R", "b", "c", "d", "X", "a").doesNotHaveDuplicates();
      }
    }
  }

  /**
   * Not walking a record again changes the work and nothing else: the rows, their order, their {@code $depth} and their
   * {@code $path} are those of the same walk under a MAXDEPTH no path reaches, which still follows every shorter path. Checked on
   * random graphs with cycles and parallel lightweight edges, from one entry point and from every record, reachable from each other.
   */
  // Regression: #14763
  @Test
  void aWalkTheDepthDoesNotBoundGivesTheSameRowsAsOneUnderAnUnreachableMaxDepth() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.getSchema().buildEdgeType().withName("Light").withBidirectional(true).create();

    final Random random = new Random(14763);
    for (int graph = 0; graph < 10; graph++) {
      final int g = graph;
      database.transaction(() -> {
        final MutableVertex[] vertices = new MutableVertex[25];
        for (int i = 0; i < vertices.length; i++)
          vertices[i] = database.newVertex("V").set("name", "g" + g + "n" + i, "g", g, "n", i).save();
        for (int i = 0; i < 50; i++)
          vertices[random.nextInt(vertices.length)].newEdge("E", vertices[random.nextInt(vertices.length)]);
        for (int i = 0; i < 10; i++) {
          final MutableVertex from = vertices[random.nextInt(vertices.length)];
          final MutableVertex to = vertices[random.nextInt(vertices.length)];
          from.newLightEdge("Light", to);
          from.newLightEdge("Light", to);
        }
      });

      for (final String strategy : new String[] { "DEPTH_FIRST", "BREADTH_FIRST" })
        for (final String projection : new String[] { "out('E')", "out()", "outE(), inV()", "both('E')" })
          for (final String source : new String[] { "n = 0", "n < 5", "n >= 0" })
            for (final String condition : new String[] { "", " WHILE n <> 7" }) {
              final String walk = "TRAVERSE " + projection + " FROM (SELECT FROM V WHERE g = " + g + " AND " + source + ")";
              final List<String> unbounded = walkOf(walk + condition + " STRATEGY " + strategy);
              assertThat(unbounded).as(walk + condition + " " + strategy).isNotEmpty()
                  .isEqualTo(walkOf(walk + " MAXDEPTH 1000000" + condition + " STRATEGY " + strategy));
            }
    }
  }

  /** Every row of {@code sql} in order, as its identity, depth and path. */
  private List<String> walkOf(final String sql) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getIdentity().get() + " " + row.getMetadata("$depth") + " " + new ArrayList<>((List<?>) row.getMetadata("$path")));
      }
    }
    return rows;
  }

  private int letSize(final String subquery) {
    try (final ResultSet rs = database.query("sql",
        "SELECT name, $c.size() AS n FROM N LET $c = (" + subquery + ") WHERE name = 'A'")) {
      final Result row = rs.next();
      assertThat(rs.hasNext()).isFalse();
      return row.<Number>getProperty("n").intValue();
    }
  }

  private List<String> script(final String script) {
    return names(database.command("sqlscript", script));
  }

  private static List<String> names(final ResultSet rs) {
    final List<String> names = new ArrayList<>();
    try (rs) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("name"));
    }
    return names;
  }
}
