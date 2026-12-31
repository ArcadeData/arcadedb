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
package com.arcadedb.gremlin;

import com.arcadedb.gremlin.support.TraversalPlans;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.schema.Type;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversal;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14484: an index openCypher creates on a property nothing declares keys every value by its text, so its keys order 12
 * before 7. A {@code has(key, P.gt(7))} answered by the index read the keys above '7' and found nothing. Only the scan answers a
 * range on such an index; an equality still seeks it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class UndeclaredIndexGremlinRangeTest {

  private ArcadeGraph graph;

  @BeforeEach
  void setup() {
    graph = ArcadeGraph.open("./target/test-undeclared-index-range");
    graph.getDatabase().transaction(
        () -> graph.getDatabase().command("opencypher", "CREATE (:C {id: 1}), (:C {id: 7}), (:C {id: 12}), (:C {id: 30})"));
    graph.getDatabase().command("opencypher", "CREATE INDEX cid FOR (n:C) ON (n.id)");
    assertThat(graph.getDatabase().getSchema().getType("C").existsProperty("id")).isFalse();
    assertThat(((IndexInternal) graph.getDatabase().getSchema().getIndexByName("cid")).getKeyTypes()).containsExactly(Type.STRING);
  }

  @AfterEach
  void teardown() {
    if (graph != null)
      graph.drop();
  }

  @Test
  void rangePredicatesMatchTheScan() {
    assertThat(ids(graph.traversal().V().hasLabel("C").has("id", P.gt(7)))).containsExactlyInAnyOrder(12, 30);
    assertThat(ids(graph.traversal().V().hasLabel("C").has("id", P.gte(7)))).containsExactlyInAnyOrder(7, 12, 30);
    assertThat(ids(graph.traversal().V().hasLabel("C").has("id", P.lt(7)))).containsExactlyInAnyOrder(1);
    assertThat(ids(graph.traversal().V().hasLabel("C").has("id", P.lt(25)))).containsExactlyInAnyOrder(1, 7, 12);
    assertThat(ids(graph.traversal().V().hasLabel("C").has("id", P.lte(12)))).containsExactlyInAnyOrder(1, 7, 12);
  }

  @Test
  void aRangeIsNotServedByTheIndexButAnEqualityIs() {
    assertThat(TraversalPlans.hasStepOfType(graph.traversal().V().hasLabel("C").has("id", P.gt(7)), ArcadeFilterByIndexStep.class))
        .isFalse();
    assertThat(TraversalPlans.hasStepOfType(graph.traversal().V().hasLabel("C").has("id", 12), ArcadeFilterByIndexStep.class))
        .isTrue();
    assertThat(ids(graph.traversal().V().hasLabel("C").has("id", 12))).containsExactly(12);
  }

  @Test
  void declaringThePropertyAfterTheIndexDoesNotRestoreTheTextOrder() {
    graph.getDatabase().getSchema().getType("C").createProperty("id", Type.INTEGER);
    assertThat(ids(graph.traversal().V().hasLabel("C").has("id", P.gt(7)))).containsExactlyInAnyOrder(12, 30);
    assertThat(ids(graph.traversal().V().hasLabel("C").has("id", P.lt(25)))).containsExactlyInAnyOrder(1, 7, 12);
  }

  private static List<Integer> ids(final GraphTraversal<?, ?> traversal) {
    return traversal.values("id").toList().stream().map(v -> ((Number) v).intValue()).toList();
  }
}
