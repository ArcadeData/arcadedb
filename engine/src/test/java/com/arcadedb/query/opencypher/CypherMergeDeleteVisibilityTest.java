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
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What a MERGE sees of the clauses before it and what a DELETE leaves to the clauses after it, within one statement. Cypher runs
 * a clause for all its rows before the next clause starts, and the pull model streams the rows in batches of 100, so a clause
 * that reads what an earlier one wrote (or deleted) answers by how many rows the statement carries unless the planner puts the
 * eager barrier between them.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name carries. The answers are those of Neo4j 5.26.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherMergeDeleteVisibilityTest {
  /**
   * Issue #14502: a MERGE directly followed by a DELETE let the MERGE of a later row see the DELETE of an earlier one, and a MATCH
   * after a DELETE of more than 200 rows still read the nodes the first rows had not deleted yet.
   */
  @Nested
  class Issue14502MergeThenDelete extends TestHelper {
    @Test
    void mergeThenDeleteOfTheRelationshipMergesEveryRowFirst() {
      final String statement = "UNWIND [1, 2, 3] AS i MERGE (a:A {k: 1})-[r:R]->(b:B {k: 2}) DELETE r RETURN count(*) AS c";

      assertThat(single(statement)).isEqualTo(3L);
      assertThat(single("MATCH (n) RETURN count(n) AS c")).as("the A and the B node stay, the relationship goes").isEqualTo(2L);
    }

    @Test
    void mergeThenDetachDeleteMergesEveryRowFirst() {
      final String statement = "UNWIND [1, 2, 3] AS i MERGE (n1)-[:R]-(n2:B) DETACH DELETE n1 RETURN count(*) AS c";

      assertThat(single(statement)).isEqualTo(3L);
      assertThat(single("MATCH (n) RETURN count(n) AS c")).as("only the B node is left").isEqualTo(1L);
    }

    @Test
    void twoRowsBindingTheSameNodeMergeBeforeTheNodeIsDeleted() {
      drain("CREATE (:A {id: 1}), (:A {id: 2})");

      drain("UNWIND [2, 2] AS i MATCH (x {id: i}) MERGE (x)-[:S]->(c:C) DETACH DELETE x");

      assertThat(single("MATCH (n) RETURN count(n) AS c")).as("A {id: 1} and the one C").isEqualTo(2L);
      assertThat(single("MATCH ()-[r]->() RETURN count(r) AS c")).isZero();
      assertThat(single("MATCH (c:C) RETURN count(c) AS c")).as("both rows bound the same C").isEqualTo(1L);
    }

    @Test
    void twoRowsBindingTheSameNodeAfterASubqueryMergeBeforeTheNodeIsDeleted() {
      drain("CREATE (:A {id: 1}), (:A {id: 2})");

      assertThat(single("UNWIND [2, 2] AS i MATCH (x {id: i}) CALL (x) { CREATE (c:C) RETURN c } MERGE (x)-[:S]->(:C) DETACH DELETE x "
          + "RETURN count(*) AS c")).isEqualTo(2L);
      assertThat(single("MATCH (n) RETURN count(n) AS c")).as("A {id: 1}, the two C of the subquery and the one the MERGE created")
          .isEqualTo(4L);
    }

    @Test
    void mergeAfterAMatchThenDeleteMergesEveryRowFirst() {
      drain("UNWIND range(1, 3) AS i CREATE (:Seed {i: i})");

      final String statement = "MATCH (s:Seed) MERGE (x:X {k: 1})-[r:R]->(y:Y {k: 2}) DELETE r RETURN count(*) AS c";

      assertThat(single(statement)).isEqualTo(3L);
      assertThat(single("MATCH (n) RETURN count(n) AS c")).as("3 seeds, the X and the Y").isEqualTo(5L);
    }

    @Test
    void theBarrierIsPlannedBetweenTheMergeAndTheDelete() {
      assertThat(explain("UNWIND [1, 2, 3] AS i MERGE (a:A {k: 1})-[r:R]->(b:B {k: 2}) DELETE r RETURN count(*) AS c")).contains(EAGER);
    }

    @Test
    void aDeleteWithNoMergeBeforeItKeepsStreaming() {
      assertThat(explain("MATCH (a:A) WHERE a.k = 1 DELETE a RETURN count(*) AS c")).doesNotContain(EAGER);
      assertThat(explain("UNWIND [1, 2, 3] AS i MATCH (a:A {k: i}) DETACH DELETE a RETURN count(*) AS c")).doesNotContain(EAGER);
    }

    @Test
    void aMergeThatEndsTheStatementKeepsStreaming() {
      assertThat(explain("UNWIND range(1, 300) AS i MERGE (a:A {k: i})")).doesNotContain(EAGER);
    }

    @Test
    void matchAfterADeleteOfMoreThanTwoPullBatchesReadsWhatIsLeft() {
      drain("UNWIND range(1, 250) AS i CREATE (:A {p: i})");

      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a MATCH (b:A) RETURN count(*) AS c")).isZero();
      assertThat(single("MATCH (n) RETURN count(n) AS c")).isZero();
    }

    @Test
    void optionalMatchAfterADeleteReadsWhatIsLeft() {
      drain("UNWIND range(1, 250) AS i CREATE (:A {p: i})");

      assertThat(single("MATCH (a:A) DETACH DELETE a WITH a OPTIONAL MATCH (b:A) RETURN count(b) AS c")).isZero();
    }

    @Test
    void theBarrierIsPlannedBetweenTheDeleteAndTheMatch() {
      assertThat(explain("MATCH (a:A) DETACH DELETE a WITH a MATCH (b:A) RETURN count(*) AS c")).contains(EAGER);
    }

    @Test
    void anAggregatingWithAfterTheDeleteNeedsNoBarrierBeforeTheMatch() {
      assertThat(explain("MATCH (a:A) DETACH DELETE a WITH count(*) AS deleted MATCH (b:A) RETURN deleted, count(b) AS c")).doesNotContain(EAGER);
    }

    @Test
    void aMatchOfNothingButBoundNodesAfterADeleteNeedsNoBarrier() {
      assertThat(explain("MATCH (a:A) DELETE a WITH a MATCH (a) RETURN count(*) AS c")).doesNotContain(EAGER);
    }

    private long single(final String cypher) {
      return inTransaction(cypher, true);
    }

    private void drain(final String cypher) {
      inTransaction(cypher, false);
    }

    private long inTransaction(final String cypher, final boolean readCount) {
      final long[] value = { -1L };
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", cypher)) {
          while (rs.hasNext()) {
            final Object c = rs.next().getProperty("c");
            if (readCount && c instanceof Number number)
              value[0] = number.longValue();
          }
        }
      });
      return value[0];
    }

    private String explain(final String cypher) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + cypher)) {
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }

  private static final String EAGER = "+ EAGER (read/write barrier)";
}
