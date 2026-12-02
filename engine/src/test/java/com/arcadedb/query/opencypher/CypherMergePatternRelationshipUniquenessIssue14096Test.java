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
 * found through one, MERGE creates it, and a row is one assignment of distinct relationships. The answers of the first eight tests
 * were taken from Neo4j 5.26.34. The others apply the same rule to a third hop, to lightweight edges and to relationships of different
 * types or of a sub type: they were not run against Neo4j, which has no edge type hierarchy.
 *
 * @author lvca (l.garulli@arcadedata.com)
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

  @Test
  void aRelationshipTakenByTheFirstHopIsNotTakenByTheThirdEither() {
    // the third hop is not next to the first one in the pattern, but it is the same pattern: two edges cannot make three hops
    run("CREATE (x:X {id: 1})-[:T]->(y:Y {id: 2}), (y)-[:T]->(x)");
    assertThat(rows("MATCH (x:X), (y:Y) MERGE (x)-[:T]-(y)-[:T]-(x)-[:T]-(y) RETURN count(*) AS c", "c")).containsExactly("1");
    assertThat(relationships()).isEqualTo(5L);
  }

  @Test
  void parallelLightweightRelationshipsAreTwoRelationshipsNotOne() {
    // lightweight twins share their identity triple, and a pattern that needs two relationships between the nodes has two to take
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    run("CREATE (a:X {id: 1})-[:L]->(b:Y {id: 2}), (a)-[:L]->(b)");
    assertThat(rows("MATCH (a:X), (b:Y) MERGE (a)-[:L]->(b)<-[:L]-(a) RETURN count(*) AS c", "c")).containsExactly("2");
    assertThat(count("MATCH (:X)-[r:L]->(:Y) RETURN count(r) AS v")).isEqualTo(2L);
  }

  @Test
  void oneLightweightRelationshipIsNotBothHopsSoThePatternIsCreated() {
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    run("CREATE (a:X {id: 1})-[:L]->(b:Y {id: 2})");
    assertThat(rows("MATCH (a:X), (b:Y) MERGE (a)-[:L]->(b)<-[:L]-(a) RETURN count(*) AS c", "c")).containsExactly("1");
    assertThat(count("MATCH (:X)-[r:L]->(:Y) RETURN count(r) AS v")).isEqualTo(3L);
  }

  @Test
  void relationshipsOfDifferentTypesAreNeverTheSameRelationship() {
    run("CREATE (a:X {id: 1})-[:T]->(b:Y {id: 2}), (a)-[:U]->(b)");
    assertThat(rows("MATCH (a:X), (b:Y) MERGE (a)-[:T]->(b)<-[:U]-(a) RETURN count(*) AS c", "c")).containsExactly("1");
    assertThat(relationships()).isEqualTo(1L);
    assertThat(count("MATCH ()-[r:U]->() RETURN count(r) AS v")).isEqualTo(1L);
  }

  @Test
  void aRelationshipOfASubTypeIsOneRelationshipWhicheverTypeNamesIt() {
    // an edge answers to its own type and to the types above it, and it is still one edge: the child hop and the parent hop cannot both
    // take it, so the pattern is created, as MATCH answers no row for it
    database.command("sql", "CREATE EDGE TYPE P");
    database.command("sql", "CREATE EDGE TYPE C EXTENDS P");
    run("CREATE (a:X {id: 1})-[:C]->(b:Y {id: 2})");
    assertThat(rows("MATCH (a:X), (b:Y) MATCH (a)-[r0:P]->(b)<-[r1:C]-(a) RETURN count(*) AS c", "c")).containsExactly("0");
    assertThat(rows("MATCH (a:X), (b:Y) MERGE (a)-[:P]->(b)<-[:C]-(a) RETURN count(*) AS c", "c")).containsExactly("1");
    assertThat(count("MATCH (:X)-[r:P]->(:Y) RETURN count(r) AS v")).isEqualTo(3L);
  }
}
