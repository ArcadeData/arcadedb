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
 * A DELETE runs after the MERGE of every row, and a MATCH after a DELETE reads what the deletions of every row left, as Cypher
 * runs a clause for all its rows before the next one starts. Streamed, the MERGE of row 2 no longer found what the DELETE of row 1
 * removed and created it again ({@code UNWIND [1, 2, 3] AS i MERGE (a:A {k: 1})-[r:R]->(b:B {k: 2}) DELETE r} left 6 nodes where
 * Neo4j 5.26 leaves 2), and a MATCH of the deleted label after 200 rows still read the nodes the first rows had not deleted yet
 * ({@code MATCH (a:A) DETACH DELETE a WITH a MATCH (b:A)} over 250 nodes counted 12500 pairs where Neo4j counts 0).
 */
class CypherDeleteBarrierAroundMergeAndMatchTest extends TestHelper {

  @Test
  void aMergeBeforeADeleteRunsForEveryRowFirst() {
    assertThat(count("UNWIND [1, 2, 3] AS i MERGE (a:A {k: 1})-[r:R]->(b:B {k: 2}) DELETE r RETURN count(*) AS c")).isEqualTo(3L);
    assertThat(count("MATCH (n) RETURN count(n) AS c")).as("one pair of nodes, merged by the first row").isEqualTo(2L);
    assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(0L);
  }

  @Test
  void aMergeOfAPathBeforeADetachDeleteRunsForEveryRowFirst() {
    assertThat(count("UNWIND [1, 2, 3] AS i MERGE (n1)-[:R]-(n2:B) DETACH DELETE n1 RETURN count(*) AS c")).isEqualTo(3L);
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(1L);
  }

  @Test
  void aMatchAfterADeleteReadsTheGraphEveryDeletionLeft() {
    database.command("opencypher", "UNWIND range(1, 250) AS i CREATE (:A {p: i})").close();
    assertThat(count("MATCH (a:A) DETACH DELETE a WITH a MATCH (b:A) RETURN count(*) AS c")).isEqualTo(0L);
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(0L);
  }

  @Test
  void aMergeThatMatchesWhatTheDeleteBeforeItLeftStillWorksPerRow() {
    database.command("opencypher", "UNWIND range(1, 250) AS i CREATE (:A {p: i})").close();
    assertThat(count("MATCH (a:A) WITH a, a.p AS p DETACH DELETE a WITH p MERGE (b:B {p: p}) RETURN count(*) AS c")).isEqualTo(250L);
    assertThat(count("MATCH (b:B) RETURN count(b) AS c")).isEqualTo(250L);
  }

  private long count(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
