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
 * Issue #14803: a MATCH that does not use the outer row, after {@code CALL { ... } IN TRANSACTIONS OF n ROWS}, replayed the
 * candidates it scanned for the first outer row to every later one (the snapshot of issue #6602). The rows of a later batch
 * reach the MATCH after that batch committed, so they saw only the first batch's records, with their values as they were then.
 * Each row now sees what has been committed when it runs.
 */
class Issue14803CallInTransactionsThenMatchTest extends TestHelper {

  @Test
  void aMatchAfterEachBatchSeesTheRecordsTheBatchesCommitted() {
    final List<Result> rows = run(
        "UNWIND [1,2,3] AS i CALL (i) { CREATE (:X {id: i}) } IN TRANSACTIONS OF 1 ROW MATCH (x:X) RETURN i, collect(x.id) AS seen");

    assertThat(rows).hasSize(3);
    for (final Result row : rows) {
      final long i = row.<Number>getProperty("i").longValue();
      final List<Long> seen = new ArrayList<>();
      for (final Object id : row.<List<?>>getProperty("seen"))
        seen.add(((Number) id).longValue());
      seen.sort(null);
      final List<Long> expected = new ArrayList<>();
      for (long id = 1; id <= i; id++)
        expected.add(id);
      assertThat(seen).as("row %s", i).isEqualTo(expected);
    }

    assertThat(run("UNWIND [1,2,3] AS i CALL (i) { CREATE (:Y {id: i}) } IN TRANSACTIONS OF 1 ROW MATCH (y:Y) RETURN count(*) AS c")
        .getFirst().<Number>getProperty("c").longValue()).isEqualTo(6L);
  }

  @Test
  void aMatchAfterEachBatchReadsTheValueTheBatchCommitted() {
    run("CREATE (:P {v: 0})");

    final List<Result> rows = run(
        "UNWIND [1,2,3] AS i CALL (i) { MATCH (p:P) SET p.v = i } IN TRANSACTIONS OF 1 ROW MATCH (p:P) RETURN i, p.v AS v");

    assertThat(rows).hasSize(3);
    for (final Result row : rows)
      assertThat(row.<Number>getProperty("v").longValue()).isEqualTo(row.<Number>getProperty("i").longValue());
  }

  /** Within one batch the snapshot still holds: a write after the MATCH does not grow what the next row of the batch matches. */
  @Test
  void theRowsOfOneBatchStillDoNotSeeTheWritesMadeAfterTheMatch() {
    run("UNWIND [1,2] AS i CALL (i) { CREATE (:X {id: i}) } IN TRANSACTIONS OF 2 ROWS MATCH (x:X) CREATE (:X {id: 10 + i})");

    // Each of the two rows matched the two X the batch created, so four were created after the MATCH
    assertThat(run("MATCH (x:X) RETURN count(x) AS c").getFirst().<Number>getProperty("c").longValue()).isEqualTo(6L);
  }

  private List<Result> run(final String cypher) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }
}
