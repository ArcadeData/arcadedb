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
 * Regression tests for #14096: a MERGE whose pattern has several relationships matched ONE relationship for two of them. Cypher binds
 * a relationship once per pattern, MATCH honours it, and so does Neo4j 5.26 for MERGE: a path that needs two distinct edges is not
 * found through one, MERGE creates it, and a row is one assignment of distinct relationships. The answers below were taken from
 * Neo4j 5.26.34.
 */
class CypherMergePatternRelationshipUniquenessIssue14096Test extends TestHelper {

  private void run(final String cypher) {
    database.transaction(() -> database.command("opencypher", cypher).close());
  }

  private List<String> rows(final String cypher, final String... columns) {
    final List<String> out = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final StringBuilder sb = new StringBuilder();
          for (final String column : columns)
            sb.append(sb.isEmpty() ? "" : ",").append((Object) row.getProperty(column));
          out.add(sb.toString());
        }
      }
    });
    return out;
  }

  private long count(final String cypher) {
    final long[] value = new long[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        value[0] = ((Number) rs.next().getProperty("v")).longValue();
      }
    });
    return value[0];
  }

  private long relationships() {
    return count("MATCH ()-[r:T]->() RETURN count(r) AS v");
  }

  @Test
  void parallelRelationshipsAnswerOnlyAssignmentsOfDistinctOnes() {
    run("CREATE (a:X {id: 1})-[:T {i: 1}]->(b:Y {id: 2}), (a)-[:T {i: 2}]->(b)");
    assertThat(rows("MATCH (a:X), (b:Y) MERGE (a)-[r0:T]->(b)<-[r1:T]-(a) RETURN r0.i AS i, r1.i AS j", "i", "j"))
        .containsExactlyInAnyOrder("1,2", "2,1");
    assertThat(relationships()).isEqualTo(2L);
  }

  @Test
  void anUndirectedCycleOfTwoRelationshipsAnswersEachOrderOnce() {
    run("CREATE (x:X {id: 1})-[:T]->(y:Y {id: 2}), (y)-[:T]->(x)");
    assertThat(rows("MATCH (x:X), (y:Y) MERGE (x)-[:T]-(y)-[:T]-(x) RETURN count(*) AS c", "c")).containsExactly("2");
    assertThat(relationships()).isEqualTo(2L);
  }

  @Test
  void aCycleOfDistinctRelationshipsStillMatches() {
    run("CREATE (x:X {id: 1})-[:T]->(y:Y {id: 2}), (y)-[:T]->(x)");
    assertThat(rows("MATCH (x:X), (y:Y) MERGE (x)-[:T]->(y)-[:T]->(x) RETURN count(*) AS c", "c")).containsExactly("1");
    assertThat(relationships()).isEqualTo(2L);
  }

  @Test
  void oneRelationshipIsNotBothHopsSoThePatternIsCreated() {
    run("CREATE (x:X {id: 1})-[:T {i: 1}]->(y:Y {id: 2})");
    assertThat(rows("MATCH (x:X), (y:Y) MERGE (x)-[r0:T]-(y)-[r1:T]-(x) RETURN count(*) AS c", "c")).containsExactly("1");
    assertThat(relationships()).isEqualTo(3L);
  }

  @Test
  void oneSelfLoopIsNotBothHopsSoThePatternIsCreated() {
    run("CREATE (a:X {id: 1})-[:T]->(a)");
    assertThat(rows("MATCH (a:X) MERGE (a)-[:T]->(a)-[:T]->(a) RETURN count(*) AS c", "c")).containsExactly("1");
    assertThat(relationships()).isEqualTo(3L);
  }

  @Test
  void aBoundMiddleNodeWithOneRelationshipCreatesTheTwoOtherEnds() {
    run("CREATE (x:X {id: 1})-[:T]->(y:Y {id: 2})");
    assertThat(rows("MATCH (b:Y) MERGE (a:X)-[r0:T]-(b)-[r1:T]-(c:X) RETURN count(*) AS c", "c")).containsExactly("1");
    assertThat(count("MATCH (n:X) RETURN count(n) AS v")).isEqualTo(3L);
  }

  @Test
  void aBoundLastNodeWithOneRelationshipCreatesTheFirstEnd() {
    run("CREATE (x:X {id: 1})-[:T]->(y:Y {id: 2})");
    assertThat(rows("MATCH (c:X) MERGE (a:X)-[r0:T]-(b:Y)-[r1:T]-(c) RETURN count(*) AS c", "c")).containsExactly("1");
    assertThat(count("MATCH (n:X) RETURN count(n) AS v")).isEqualTo(2L);
  }

  @Test
  void aNamedPathOverOneRelationshipUsedTwiceIsCreated() {
    run("CREATE (x:X {id: 1})-[:T {i: 1}]->(y:Y {id: 2})");
    assertThat(rows("MERGE p = (x:X)-[r0:T]-(y:Y)-[r1:T]-(x) RETURN length(p) AS len", "len")).containsExactly("2");
    assertThat(relationships()).isEqualTo(3L);
  }
}
