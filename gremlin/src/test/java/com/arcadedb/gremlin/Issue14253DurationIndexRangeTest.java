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

import com.arcadedb.query.opencypher.temporal.CypherDuration;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.structure.T;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * https://github.com/ArcadeData/arcadedb/issues/14253
 * <p>
 * An index on a DURATION property orders its keys by component (months, days, seconds, nanoseconds), while durations are ordered
 * by average length ({@code PT24H} before {@code P1D}, {@code P31D} before {@code P1M}). A range {@code has()} served from that
 * index answered other vertices than the same traversal over an unindexed property: the range now falls back to the type scan,
 * equality keeps the index.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue14253DurationIndexRangeTest {
  private static final String[] VALUES = { "PT1H", "P1D", "P1M", "P30D", "P1DT-1H", "PT24H", "P31D", "PT25H", "PT-1H", "PT0S", "P1Y",
      "PT720H" };

  private ArcadeGraph graph;

  @BeforeEach
  void setup() {
    graph = ArcadeGraph.open("./target/test-issue14253");
    for (final String ddl : new String[] { "CREATE VERTEX TYPE P", "CREATE PROPERTY P.d DURATION", "CREATE INDEX ON P (d) NOTUNIQUE",
        "CREATE VERTEX TYPE Q", "CREATE PROPERTY Q.d DURATION" })
      graph.getDatabase().command("sql", ddl).close();
    for (int i = 0; i < VALUES.length; i++) {
      graph.addVertex(T.label, "P", "id", i, "d", CypherDuration.parse(VALUES[i]));
      graph.addVertex(T.label, "Q", "id", i, "d", CypherDuration.parse(VALUES[i]));
    }
    graph.tx().commit();
  }

  @AfterEach
  void teardown() {
    graph.drop();
  }

  private List<Object> run(final String type, final P<Object> predicate) {
    return graph.traversal().V().hasLabel(type).has("d", predicate).values("id").order().toList();
  }

  @Test
  void rangeOnADurationIndexAnswersLikeTheUnindexedOne() {
    for (final String bound : VALUES) {
      final Object value = CypherDuration.parse(bound);
      for (final P<Object> predicate : List.of(P.gte(value), P.gt(value), P.lt(value), P.lte(value)))
        assertThat(run("P", predicate)).as(predicate.toString()).isEqualTo(run("Q", predicate));
    }
  }

  @Test
  void equalityStillUsesTheDurationIndex() {
    final Object value = CypherDuration.parse("PT1H");
    assertThat(run("P", P.eq(value))).containsExactly(0);
    assertThat(graph.traversal().V().hasLabel("P").has("d", value).explain().toString()).contains("ArcadeFilterByIndexStep");
  }
}
