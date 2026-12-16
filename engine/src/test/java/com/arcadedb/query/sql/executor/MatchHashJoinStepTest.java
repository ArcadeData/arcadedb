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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.SQLQueryEngine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A hop that a later pass of a MATCH starts from an unbound source, into a node the rows already bound (issue #15140), used to be planned as
 * a nested loop that walked the hop's {@code while:} again for every (row, candidate) pair, although the walk from a candidate does not
 * depend on the row (issue #15159). It is now walked once per candidate and probed by every row.
 * <p>
 * Graph: a chain v0 -E-> v1 -E-> ... -E-> v9. Every {@code while:} calls {@code countWalk(<hop>)}, which counts its evaluations per hop and
 * is always true: with {@code maxDepth: 1} it is evaluated once per walk, at the start vertex.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class MatchHashJoinStepTest extends TestHelper {
  private static final int    VERTICES = 10;
  private static final String FUNCTION = "countWalk";
  private static final String MATCH    = "MATCH {as: a}.out(){as: b, while: (%s), maxDepth: 1}, {as: c}.out(){as: b, while: (%s), maxDepth: 1} "
      + "RETURN a.name AS a, b.name AS b, c.name AS c";

  private final Map<String, AtomicLong> walks = new ConcurrentHashMap<>();

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("E");
    database.transaction(() -> {
      MutableVertex previous = null;
      for (int i = 0; i < VERTICES; i++) {
        final MutableVertex v = database.newVertex("V").set("name", "v" + i).save();
        if (previous != null)
          previous.newEdge("E", v).save();
        previous = v;
      }
    });
  }

  @BeforeEach
  void registerCounter() {
    ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory().register(new SQLFunctionAbstract(FUNCTION) {
      @Override
      public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
          final CommandContext context) {
        walks.computeIfAbsent(String.valueOf(params[0]), k -> new AtomicLong()).incrementAndGet();
        return true;
      }

      @Override
      public String getSyntax() {
        return FUNCTION + "(<hop>)";
      }
    });
  }

  @AfterEach
  void unregisterCounter() {
    ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory().unregister(FUNCTION);
  }

  @Test
  void theJoinedHopIsWalkedOncePerCandidateNotOncePerRowAndCandidate() {
    final String match = MATCH.formatted(FUNCTION + "('a') = true", FUNCTION + "('c') = true");
    final String joined = joinedAlias(plan(match));
    assertThat(plan(match)).contains("+ JOIN " + joined + " BY HASH ON b");

    walks.clear();
    final List<String> rows = rows(match);
    assertThat(rows).isEqualTo(rows(MATCH.formatted("$depth < 5", "$depth < 5")));
    // 10 vertices, each reaching itself and its successor: 19 values of b, the 9 inner ones reached from 2 sources on each side
    assertThat(rows).hasSize(1 + 9 * 4);
    // the hop of the joined source is walked from each of its 10 candidates once. The nested loop walked it 10 times per row of the
    // other hop, 19 rows: 190
    assertThat(walks.get(joined).get()).isEqualTo(VERTICES);
  }

  @Test
  void aTableThatDoesNotFitTheHeapLimitFallsBackToTheNestedLoop() {
    final String match = MATCH.formatted(FUNCTION + "('a') = true", FUNCTION + "('c') = true");
    final String joined = joinedAlias(plan(match));
    final List<String> byHash = rowsInOrder(match);

    // the 10 candidates fit, the 19 walks they reach do not
    final Object previous = database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 15);
    try {
      walks.clear();
      // the same rows, in the same order: per upstream row, by candidate, then by the walk's order
      assertThat(rowsInOrder(match)).isEqualTo(byHash);
      // the build walked every candidate until it gave up, then every row walked every candidate again
      assertThat(walks.get(joined).get()).isGreaterThan(VERTICES);
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, previous);
    }
  }

  @Test
  void aHopWhoseTargetReadsMatchedStaysANestedLoop() {
    // the where: of b reads a through $matched: what the walk from a candidate of the joined source reaches depends on the row
    final String match = "MATCH {as: a}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1}, "
        + "{as: c}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1, where: (name <> $matched.a.name)} RETURN a.name AS a, b.name AS b, c.name AS c";
    final String explain = plan(match);
    assertThat(explain).contains("+ JOIN ").doesNotContain("BY HASH");
    assertThat(rows(match)).isEqualTo(rows(match.replace("name <> 'zzz'", "$depth < 5")));
  }

  @Test
  void aSelectiveSourceAndAnEmptyUpstream() {
    final String match = "MATCH {as: a, where: (name = 'nobody')}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1}, "
        + "{type: V, as: c, where: (name = 'v3')}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1} RETURN a.name AS a, b.name AS b, c.name AS c";
    assertThat(rows(match)).isEmpty();

    final String selective = "MATCH {as: a}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1}, "
        + "{type: V, as: c, where: (name = 'v3')}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1} RETURN a.name AS a, b.name AS b, c.name AS c";
    assertThat(rows(selective)).containsExactly("v2,v3,v3", "v3,v3,v3", "v3,v4,v3", "v4,v4,v3")
        .isEqualTo(rows(selective.replace("name <> 'zzz'", "$depth < 5")));
  }

  @Test
  void theDepthAndPathOfTheJoinedHopAreBound() {
    final String match = "MATCH {as: a}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1}, "
        + "{as: c}.out(){as: b, while: (name <> 'zzz'), maxDepth: 1, depthAlias: d, pathAlias: p} "
        + "RETURN a.name AS a, b.name AS b, c.name AS c, d, p.size() AS p";
    final List<String> rows = rows(match);
    assertThat(rows).hasSize(1 + 9 * 4);
    assertThat(rows).isEqualTo(rows(match.replace("name <> 'zzz'", "$depth < 5")));
    assertThat(rows).contains("v0,v0,v0,0,0", "v0,v1,v0,1,1");
  }

  /** The alias the plan joins by hash, a or c depending on the estimates. */
  private static String joinedAlias(final String explain) {
    return explain.contains("+ JOIN a") ? "a" : "c";
  }

  private String plan(final String match) {
    try (final ResultSet rs = database.query("sql", "EXPLAIN " + match)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private List<String> rows(final String match) {
    final List<String> out = rowsInOrder(match);
    out.sort(null);
    return out;
  }

  private List<String> rowsInOrder(final String match) {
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
