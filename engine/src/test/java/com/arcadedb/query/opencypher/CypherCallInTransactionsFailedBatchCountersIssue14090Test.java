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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14090: {@code CALL { } IN TRANSACTIONS ... ON ERROR CONTINUE/BREAK} rolls a failed batch back, and the write counters
 * of the statement no longer count what that batch wrote before it failed, as Neo4j does: they count only the batches that
 * committed.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherCallInTransactionsFailedBatchCountersIssue14090Test extends TestHelper {

  /**
   * Rows 1..6 create a node each, row 3 divides by zero. The expected node count is both the counter and what the graph holds:
   * the batch holding row 3 is rolled back with the nodes its earlier rows created.
   */
  @ParameterizedTest
  @CsvSource({
      "1, CONTINUE, 5",
      "1, BREAK, 2",
      "2, CONTINUE, 4",
      "2, BREAK, 2",
      "3, CONTINUE, 3",
      "3, BREAK, 0",
      "100, CONTINUE, 0",
      "100, BREAK, 0" })
  void countersCountOnlyTheCommittedBatches(final int batchSize, final String mode, final int expectedNodes) {
    final QueryStatistics stats;
    try (final ResultSet rs = database.command("opencypher", "UNWIND range(1, 6) AS i CALL { WITH i CREATE (:D {id: 100 / (i - 3)}) } "
        + "IN TRANSACTIONS OF " + batchSize + " ROWS ON ERROR " + mode + " RETURN count(*) AS c")) {
      assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(6L);
      stats = rs.getStatistics().orElseThrow();
    }

    assertThat(countNodes()).isEqualTo(expectedNodes);
    assertThat(stats.getNodesCreated()).isEqualTo(expectedNodes);
    assertThat(stats.getPropertiesSet()).isEqualTo(expectedNodes);
    assertThat(stats.getLabelsAdded()).isEqualTo(expectedNodes);
  }

  private long countNodes() {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:D) RETURN count(n) AS c")) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }
}
