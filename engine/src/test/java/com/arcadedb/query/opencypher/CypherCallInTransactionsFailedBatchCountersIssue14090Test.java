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
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for #14090: under {@code ON ERROR CONTINUE} and {@code ON ERROR BREAK} a failed batch of
 * {@code CALL { ... } IN TRANSACTIONS} is rolled back, but the write counters of the statement still counted what the batch
 * had written before it failed. Neo4j 5.26 reports no write for a batch that did not commit.
 */
class CypherCallInTransactionsFailedBatchCountersIssue14090Test extends TestHelper {

  private QueryStatistics statsOf(final String cypher) {
    final ResultSet rs = database.command("opencypher", cypher);
    while (rs.hasNext())
      rs.next();
    final Optional<QueryStatistics> stats = rs.getStatistics();
    assertThat(stats).isPresent();
    return stats.get();
  }

  private long count(final String type) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:" + type + ") RETURN count(n) AS c")) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  @Test
  void continueDoesNotCountTheWritesOfAFailedBatch() {
    // rows 1 and 2 create a node, row 3 divides by zero: the one batch of 100 rows is rolled back
    final QueryStatistics stats = statsOf(
        "UNWIND range(1, 6) AS i CALL { WITH i CREATE (:D {id: 100 / (i - 3)}) } IN TRANSACTIONS OF 100 ROWS ON ERROR CONTINUE RETURN count(*) AS c");
    assertThat(count("D")).isZero();
    assertThat(stats.getNodesCreated()).isZero();
    assertThat(stats.getPropertiesSet()).isZero();
    assertThat(stats.getLabelsAdded()).isZero();
    assertThat(stats.containsUpdates()).isFalse();
  }

  @Test
  void breakDoesNotCountTheWritesOfAFailedBatch() {
    final QueryStatistics stats = statsOf(
        "UNWIND range(1, 6) AS i CALL { WITH i CREATE (:D {id: 100 / (i - 3)}) } IN TRANSACTIONS OF 100 ROWS ON ERROR BREAK RETURN count(*) AS c");
    assertThat(count("D")).isZero();
    assertThat(stats.getNodesCreated()).isZero();
    assertThat(stats.getPropertiesSet()).isZero();
    assertThat(stats.getLabelsAdded()).isZero();
    assertThat(stats.containsUpdates()).isFalse();
  }

  @Test
  void continueCountsTheCommittedBatchesOnly() {
    // batches (1,2) and (5,6) commit, batch (3,4) fails on row 4 after row 3 wrote its node and relationship
    final QueryStatistics stats = statsOf(
        "UNWIND range(1, 6) AS i CALL { WITH i CREATE (:D {id: i})-[:R {w: 1}]->(:E {id: 10 / (i - 4)}) } IN TRANSACTIONS OF 2 ROWS ON ERROR CONTINUE RETURN count(*) AS c");
    assertThat(count("D")).isEqualTo(4L);
    assertThat(count("E")).isEqualTo(4L);
    assertThat(stats.getNodesCreated()).isEqualTo(8);
    assertThat(stats.getRelationshipsCreated()).isEqualTo(4);
    assertThat(stats.getPropertiesSet()).isEqualTo(12);
    assertThat(stats.getLabelsAdded()).isEqualTo(8);
  }

  @Test
  void breakCountsTheCommittedBatchesOnly() {
    // batch (1,2) commits, batch (3,4) fails on row 4 after row 3 wrote, and no later batch runs
    final QueryStatistics stats = statsOf(
        "UNWIND range(1, 6) AS i CALL { WITH i CREATE (:D {id: i})-[:R {w: 1}]->(:E {id: 10 / (i - 4)}) } IN TRANSACTIONS OF 2 ROWS ON ERROR BREAK RETURN count(*) AS c");
    assertThat(count("D")).isEqualTo(2L);
    assertThat(count("E")).isEqualTo(2L);
    assertThat(stats.getNodesCreated()).isEqualTo(4);
    assertThat(stats.getRelationshipsCreated()).isEqualTo(2);
    assertThat(stats.getPropertiesSet()).isEqualTo(6);
    assertThat(stats.getLabelsAdded()).isEqualTo(4);
  }

  @Test
  void aFailedBatchOfUpdatesAndDeletesIsNotCountedEither() {
    database.transaction(() -> database.command("opencypher",
        "UNWIND range(1, 6) AS i CREATE (a:P {id: i})-[:R]->(:Q {id: i})"));
    // row 3 is the last of its batch to fail, after rows 1 and 2 had set a property and deleted a relationship and a node
    final QueryStatistics stats = statsOf(
        "UNWIND range(1, 3) AS i CALL { WITH i MATCH (a:P {id: i})-[r:R]->(q:Q) SET a.touched = 1 DELETE r, q SET a.bad = 1 / (i - 3) } "
            + "IN TRANSACTIONS OF 100 ROWS ON ERROR CONTINUE RETURN count(*) AS c");
    assertThat(count("Q")).isEqualTo(6L);
    assertThat(stats.getPropertiesSet()).isZero();
    assertThat(stats.getNodesDeleted()).isZero();
    assertThat(stats.getRelationshipsDeleted()).isZero();
    assertThat(stats.containsUpdates()).isFalse();
  }
}
