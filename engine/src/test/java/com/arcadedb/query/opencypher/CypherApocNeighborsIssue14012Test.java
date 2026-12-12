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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14012: {@code apoc.neighbors.tohop / athop / byhop} and their {@code .count} forms. Every expected value was read from a live Neo4j 5.26.33 with APOC 5.26.33,
 * on the graph {@code a-R->b-R->c-R->d, a-S->c, a-R->e, e-R->a, d-T->a}.
 */
class CypherApocNeighborsIssue14012Test extends TestHelper {
  private static final String START = "MATCH (a:NB {n:'a'}) ";

  @BeforeEach
  void graph() {
    database.command("opencypher",
        "CREATE (a:NB {n:'a'})-[:R]->(b:NB {n:'b'})-[:R]->(c:NB {n:'c'})-[:R]->(d:NB {n:'d'}), (a)-[:S]->(c), (a)-[:R]->(e:NB {n:'e'}), (e)-[:R]->(a), (d)-[:T]->(a)").close();
  }

  @Test
  void tohopReportsEveryNodeWithinTheDistanceOnceAndNeverTheStart() {
    assertThat(values("CALL apoc.neighbors.tohop(a, 'R>', 2) YIELD node RETURN node.n AS v ORDER BY v")).containsExactly("b", "c", "e");
    assertThat(values("CALL apoc.neighbors.tohop(a, 'R>', 1) YIELD node RETURN node.n AS v ORDER BY v")).containsExactly("b", "e");
    assertThat(values("CALL apoc.neighbors.tohop(a, 'R>|S>', 2) YIELD node RETURN node.n AS v ORDER BY v")).containsExactly("b", "c", "d", "e");
    assertThat(values("CALL apoc.neighbors.tohop(a, 'R', 3) YIELD node RETURN node.n AS v ORDER BY v")).containsExactly("b", "c", "d", "e");
    assertThat(values("CALL apoc.neighbors.tohop.count(a, 'R>', 3) YIELD value RETURN value AS v")).containsExactly(4L);
  }

  @Test
  void theArrowsPickTheDirection() {
    assertThat(values("CALL apoc.neighbors.tohop(a, 'R', 1) YIELD node RETURN node.n AS v ORDER BY v")).containsExactly("b", "e");
    assertThat(values("CALL apoc.neighbors.tohop(a, '<R', 1) YIELD node RETURN node.n AS v ORDER BY v")).containsExactly("e");
  }

  @Test
  void athopReportsTheNodesFirstReachedAtExactlyThatDistance() {
    assertThat(values("CALL apoc.neighbors.athop(a, 'R>', 2) YIELD node RETURN node.n AS v ORDER BY v")).containsExactly("c");
    // c is first reached at hop 1, through S, so only d is at hop 2
    assertThat(values("CALL apoc.neighbors.athop(a, 'R>|S>', 2) YIELD node RETURN node.n AS v ORDER BY v")).containsExactly("d");
    assertThat(values("CALL apoc.neighbors.athop.count(a, 'R>', 2) YIELD value RETURN value AS v")).containsExactly(1L);
    assertThat(values("CALL apoc.neighbors.athop(a, 'R>', 9) YIELD node RETURN node.n AS v")).isEmpty();
  }

  @Test
  void byhopAnswersOneRowPerHopUpToTheDistance() {
    assertThat(values("CALL apoc.neighbors.byhop(a, 'R>', 3) YIELD nodes RETURN apoc.coll.sort([x IN nodes | x.n]) AS v ORDER BY size(v) DESC, v[0]")).containsExactly(List.of("b", "e"), List.of("c"), List.of("d"));
    assertThat(values("CALL apoc.neighbors.byhop(a, 'R>', 5) YIELD nodes RETURN size(nodes) AS v")).containsExactlyInAnyOrder(2L, 1L, 1L, 0L, 0L);
    assertThat(values("CALL apoc.neighbors.byhop.count(a, 'R>', 3) YIELD value RETURN value AS v")).containsExactly(List.of(2L, 1L, 1L));
    assertThat(values("CALL apoc.neighbors.byhop.count(a, 'R>', 5) YIELD value RETURN value AS v")).containsExactly(List.of(2L, 1L, 1L, 0L, 0L));
  }

  @Test
  void anEmptyFilterZeroOrNegativeDistanceReachNothing() {
    assertThat(values("CALL apoc.neighbors.tohop(a, '', 2) YIELD node RETURN node.n AS v")).isEmpty();
    assertThat(values("CALL apoc.neighbors.tohop(a, 'R>', 0) YIELD node RETURN node.n AS v")).isEmpty();
    assertThat(values("CALL apoc.neighbors.tohop(a, 'R>', -1) YIELD node RETURN node.n AS v")).isEmpty();
    assertThat(values("CALL apoc.neighbors.tohop.count(a, 'R>', 0) YIELD value RETURN value AS v")).containsExactly(0L);
  }

  @Test
  void aHugeDistanceStopsWhenNothingIsLeftToReach() {
    assertThat(values("CALL apoc.neighbors.tohop.count(a, 'R>', 1000000) YIELD value RETURN value AS v")).containsExactly(4L);
    assertThat(values("CALL apoc.neighbors.athop.count(a, 'R>', 1000000) YIELD value RETURN value AS v")).containsExactly(0L);
  }

  @Test
  void anEmptyListFilterFollowsNothingLikeAnEmptyString() {
    assertThat(values("CALL apoc.neighbors.tohop(a, [], 2) YIELD node RETURN node.n AS v")).isEmpty();
  }

  @Test
  void aNullNodeIsAnError() {
    assertThatThrownBy(() -> values("CALL apoc.neighbors.tohop(null, 'R>', 1) YIELD node RETURN node AS v")).isInstanceOf(RuntimeException.class);
  }

  /** The column v of the statement, started from node a, integers widened to Long. */
  private List<Object> values(final String statement) {
    try (final ResultSet rs = database.command("opencypher", statement.startsWith("CALL apoc.neighbors.tohop(null") ? statement : START + statement, Map.of())) {
      return rs.stream().map(row -> {
        final Object v = row.getProperty("v");
        return v instanceof Integer i ? (Object) i.longValue() : v;
      }).toList();
    }
  }
}
