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
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A MERGE that looks up a label an earlier MERGE (or CREATE) of the same statement adds to reads the nodes of every row of that
 * clause, as Cypher runs a clause for all its rows before the next one starts (Neo4j 5.26 answers 15626 rows for the first
 * statement below). Streamed, the lookup of a row found only what the rows before it had created, and the answer drifted from
 * the 201st row on, where the pull batches of 100 rows carry the write two batches ahead of the lookup.
 */
class CypherMergeReadsWhatAnEarlierMergeCreatedTest extends TestHelper {

  private static final int ROWS = 250;

  @Test
  void aMergeLookupSeesTheNodesOfEveryRowOfAnEarlierMerge() {
    assertThat(count("UNWIND range(1, " + ROWS + ") AS i MERGE (:C {id: i, g: i % 4}) WITH i MERGE (c:C {g: i % 4}) RETURN count(*) AS c"))
        .isEqualTo(expected());
  }

  @Test
  void aMergeWithActionsSeesTheNodesOfEveryRowOfAnEarlierMerge() {
    assertThat(count("UNWIND range(1, " + ROWS + ") AS i MERGE (:C {id: i, g: i % 4}) WITH i MERGE (c:C {g: i % 4}) ON MATCH SET c.n = 1 RETURN count(*) AS c"))
        .isEqualTo(expected());
  }

  @Test
  void aMergeLookupSeesTheNodesOfEveryRowOfAnEarlierMergeThroughADistinct() {
    assertThat(count("UNWIND range(1, " + ROWS + ") AS i MERGE (:C {id: i, g: i % 4}) WITH DISTINCT i MERGE (c:C {g: i % 4}) RETURN count(*) AS c"))
        .isEqualTo(expected());
  }

  @Test
  void aMergeOfAnotherLabelStillMergesOncePerKey() {
    assertThat(count("UNWIND range(1, " + ROWS + ") AS i MERGE (:C {id: i, g: i % 4}) WITH i MERGE (d:D {g: i % 4}) RETURN count(*) AS c"))
        .isEqualTo(ROWS);
    assertThat(count("MATCH (d:D) RETURN count(d) AS c")).isEqualTo(4L);
  }

  private static long expected() {
    final long[] perGroup = new long[4];
    for (int i = 1; i <= ROWS; i++)
      perGroup[i % 4]++;
    long total = 0;
    for (int i = 1; i <= ROWS; i++)
      total += perGroup[i % 4];
    return total;
  }

  private long count(final String query) {
    database.begin();
    try (final ResultSet rs = database.command("opencypher", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    } finally {
      database.commit();
    }
  }
}
