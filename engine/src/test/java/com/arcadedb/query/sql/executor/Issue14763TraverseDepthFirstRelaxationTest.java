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
import com.arcadedb.function.java.JavaMethodFunctionLibraryDefinition;
import com.arcadedb.graph.MutableVertex;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14763: without MAXDEPTH and without WHILE, a DEPTH_FIRST TRAVERSE re-expanded a whole subtree each time a shorter path lowered a node's depth (the
 * #5159 relaxation), which changes no row but is quadratic on a long chain with many shortcuts into it. Each vertex must be expanded once. The number of
 * expansions is counted through a projection that records its calls, so the test asserts work done, not elapsed time.
 * <p>
 * Public because the projection is registered as a Java function library and invoked reflectively.
 */
public class Issue14763TraverseDepthFirstRelaxationTest extends TestHelper {
  private static final int           K        = 20;
  private static final AtomicInteger EXPANDED = new AtomicInteger();

  /** Counts its calls and leads nowhere. */
  public static Object touch(final Object ignored) {
    EXPANDED.incrementAndGet();
    return List.of();
  }

  private MutableVertex root;

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    // r -> c0 -> c1 -> ... -> c(3K) AND r -> a1 -> ... -> aK WITH SHORTCUTS a_i -> c(3i). THE CHAIN EDGE OF r IS CREATED FIRST AND EACH SHORTCUT BEFORE THE
    // NEXT a, SO THE DEPTH-FIRST WALK GOES DOWN THE LONG CHAIN FIRST AND EVERY SHORTCUT THEN LOWERS THE DEPTH OF THE REST OF THE CHAIN
    database.transaction(() -> {
      root = database.newVertex("V").set("n", "r").save();
      final MutableVertex[] c = new MutableVertex[3 * K + 1];
      for (int i = 0; i < c.length; i++)
        c[i] = database.newVertex("V").set("n", "c" + i).save();
      final MutableVertex[] a = new MutableVertex[K + 1];
      for (int i = 1; i <= K; i++)
        a[i] = database.newVertex("V").set("n", "a" + i).save();
      root.newEdge("E", c[0]);
      root.newEdge("E", a[1]);
      for (int i = 0; i < 3 * K; i++)
        c[i].newEdge("E", c[i + 1]);
      for (int i = 1; i <= K; i++) {
        a[i].newEdge("E", c[3 * i]);
        if (i < K)
          a[i].newEdge("E", a[i + 1]);
      }
    });
    try {
      database.getSchema().registerFunctionLibrary(
          new JavaMethodFunctionLibraryDefinition("t14763", Issue14763TraverseDepthFirstRelaxationTest.class.getMethod("touch", Object.class)));
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  protected void endTest() {
    database.getSchema().unregisterFunctionLibrary("t14763");
  }

  @Test
  void depthFirstWithoutMaxDepthExpandsEachVertexOnce() {
    final int vertices = 1 + 3 * K + 1 + K;
    for (final String strategy : new String[] { "", " STRATEGY DEPTH_FIRST", " STRATEGY BREADTH_FIRST" }) {
      EXPANDED.set(0);
      final List<String> names = traverse("TRAVERSE out('E'), `t14763.touch`(@rid) FROM " + root.getIdentity() + strategy);
      assertThat(names).as(strategy).hasSize(vertices);
      assertThat(new HashSet<>(names)).as(strategy).hasSize(vertices);
      assertThat(EXPANDED.get()).as(strategy).isEqualTo(vertices);
    }
  }

  @Test
  void maxDepthStillReturnsTheFullBall() {
    // MAXDEPTH 5: THE DEPTH-FIRST WALK REACHES c3 DOWN THE CHAIN AT DEPTH 4 (c4 AT 5, NOT EXPANDED), THEN THROUGH a1 AT DEPTH 2. c5 IS IN THE 5-HOP BALL
    // ONLY BECAUSE THAT SHORTER PATH RE-EXPANDS c3, SO THE RELAXATION MUST STILL RUN UNDER MAXDEPTH (ISSUE #5159)
    final List<String> depthFirst = traverse("TRAVERSE out('E') FROM " + root.getIdentity() + " MAXDEPTH 5 STRATEGY DEPTH_FIRST");
    final List<String> breadthFirst = traverse("TRAVERSE out('E') FROM " + root.getIdentity() + " MAXDEPTH 5 STRATEGY BREADTH_FIRST");
    assertThat(depthFirst).contains("c5");
    assertThat(depthFirst).containsExactlyInAnyOrderElementsOf(breadthFirst);
  }

  private List<String> traverse(final String query) {
    final List<String> names = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext())
        names.add(rs.next().getProperty("n"));
    }
    return names;
  }
}
