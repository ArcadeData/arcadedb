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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan.NamedPath;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalRelationship;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** What a row looks like once its named paths are bound (#15593). */
class BindPathTest extends TestHelper {
  private static final String HOP = "  __hop0";

  private MutableVertex a;
  private MutableVertex b;
  private MutableEdge   r;

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE EDGE TYPE R");
    database.transaction(() -> {
      a = database.newVertex("A").save();
      b = database.newVertex("A").save();
      r = a.newEdge("R", b).save();
    });
  }

  @Test
  void theRowGainsThePathAndLosesTheNamesThePlanMadeUp() {
    final Result row = bind(oneRow(), "p");

    assertThat(row.getPropertyNames()).containsExactlyInAnyOrder("a", "b", "p");
    final TraversalPath path = row.getProperty("p");
    assertThat(path.getVertices()).containsExactly(a, b);
    assertThat(path.getEdges()).containsExactly(r);
  }

  /** The parser names an ACYCLIC pattern to have it checked. */
  @Test
  void aPathTheQueryDidNotNameIsNotBound() {
    final Result row = bind(oneRow(), "  __path0");

    assertThat(row.getPropertyNames()).containsExactlyInAnyOrder("a", "b");
  }

  /** An operator may keep the rows it hands on, and hand them on again. */
  @Test
  void aRowOfAnotherOwnerIsLeftAsItWas() {
    final ListRows rows = oneRow();
    bind(rows, "p");

    final Result kept = rows.execute(new BasicCommandContext(), 10).next();
    assertThat(kept.getPropertyNames()).containsExactlyInAnyOrder("a", "b", HOP);
  }

  private ListRows oneRow() {
    return new ListRows(1, List.of(new HashMap<>(Map.of("a", a, "b", b, HOP, r))));
  }

  private static Result bind(final ListRows rows, final String path) {
    final LogicalRelationship hop = new LogicalRelationship(HOP, "a", "b", List.of("R"), Direction.OUT, Map.of(), null, null);
    final BindPath bindPath = new BindPath(rows, List.of(new NamedPath(path, List.of("a", "b"), List.of(hop), false, List.of(HOP))), 1, 1);
    try (final ResultSet result = bindPath.execute(new BasicCommandContext(), 10)) {
      final Result row = result.next();
      assertThat(result.hasNext()).isFalse();
      return row;
    }
  }
}
