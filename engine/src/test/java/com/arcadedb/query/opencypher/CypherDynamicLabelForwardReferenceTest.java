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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A dynamic label of a MATCH pattern is a filter over the bound pattern, so its expression may read a variable the same MATCH
 * binds later, or the node's own variable. The scan of the node evaluated it against its input row to pick the labels to scan,
 * where such a variable is not bound yet, and failed with a NullPointerException (issue #14099).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherDynamicLabelForwardReferenceTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("P");
    database.getSchema().createVertexType("Q");
    database.getSchema().createEdgeType("R");
    database.transaction(() -> database.command("opencypher",
        "CREATE (:P {x: 1, name: 'P'}), (:Q {x: 2, name: 'Q'})-[:R]->(:P {x: 3, name: 'P'}), (:Q {x: 4, name: 'P'})-[:R]->(:P {x: 5, name: 'P'})"));
  }

  @Test
  void aLabelReadingANodeBoundLaterInTheSameMatch() {
    assertThat(pairs("MATCH (b:$(a.name)), (a:Q) RETURN a.x AS l, b.x AS r ORDER BY l, r"))
        .containsExactly(List.of(2L, 2L), List.of(2L, 4L), List.of(4L, 1L), List.of(4L, 3L), List.of(4L, 5L));
    assertThat(longs("MATCH (b:$(a.name))<-[:R]-(a:Q) RETURN b.x AS v")).containsExactly(5L);
    assertThat(longs("MATCH (b:$(a.name))-[:R]->(a) RETURN count(*) AS v")).containsExactly(0L);
  }

  @Test
  void aLabelReadingTheNodeItself() {
    assertThat(pairs("MATCH (n:$(n.name))-[:R]->(m) RETURN n.x AS l, m.x AS r")).containsExactly(List.of(2L, 3L));
    assertThat(longs("MATCH (n:$(n.name)) RETURN n.x AS v ORDER BY v")).containsExactly(1L, 2L, 3L, 5L);
    assertThat(longs("MATCH (n:Q:$(n.name)) RETURN n.x AS v")).containsExactly(2L);
    assertThat(longs("MATCH (n:P|$(n.name)) RETURN n.x AS v ORDER BY v")).containsExactly(1L, 2L, 3L, 5L);
    assertThat(longs("MATCH (n:$(n.name))-[:R*1..2]->(m) RETURN m.x AS v")).containsExactly(3L);
    // the same filter as the predicate form
    assertThat(longs("MATCH (n) WHERE n:$(n.name) RETURN n.x AS v ORDER BY v")).containsExactly(1L, 2L, 3L, 5L);
  }

  @Test
  void anOptionalMatchReadingALaterNode() {
    assertThat(pairs("MATCH (z:Q {x: 4}) OPTIONAL MATCH (b:$(a.name))<-[:R]-(a) RETURN z.x AS l, b.x AS r"))
        .containsExactly(List.of(4L, 5L));
  }

  @Test
  void aLabelReadingAVariableBoundBeforeStillNarrows() {
    assertThat(pairs("MATCH (a:Q), (b:$(a.name)) RETURN a.x AS l, b.x AS r ORDER BY l, r"))
        .containsExactly(List.of(2L, 2L), List.of(2L, 4L), List.of(4L, 1L), List.of(4L, 3L), List.of(4L, 5L));
    assertThat(longs("UNWIND ['Q'] AS l MATCH (n:$(l)) RETURN n.x AS v ORDER BY v")).containsExactly(2L, 4L);
  }

  private List<Long> longs(final String query) {
    final List<Long> values = new ArrayList<>();
    for (final Result row : rows(query))
      values.add(row.<Number>getProperty("v").longValue());
    return values;
  }

  private List<List<Long>> pairs(final String query) {
    final List<List<Long>> pairs = new ArrayList<>();
    for (final Result row : rows(query))
      pairs.add(List.of(row.<Number>getProperty("l").longValue(), row.<Number>getProperty("r").longValue()));
    return pairs;
  }

  private List<Result> rows(final String query) {
    final List<Result> result = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        result.add(rs.next());
    }
    return result;
  }
}
