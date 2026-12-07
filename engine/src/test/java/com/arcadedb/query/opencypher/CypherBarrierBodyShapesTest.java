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
 * The barriers in front of a MATCH or a MERGE that follows a clause which created or deleted entities, for the shapes the
 * footprint of those writes has to follow: the names a {@code WITH} inside a subquery body drops, and a DELETE inside a subquery
 * body. Each statement is answered as Cypher answers it, a clause running for all its rows before the next one starts.
 */
class CypherBarrierBodyShapesTest extends TestHelper {

  private static final int ROWS = 300;

  @Test
  void aNameAWithInsideTheBodyDropsIsANewVariableWhenItIsCreatedAgain() {
    assertThat(count("UNWIND range(1, " + ROWS + ") AS i CALL (i) { CREATE (n:A {id: i}) WITH i CREATE (n:B {id: i}) } "
        + "MATCH (b:B) RETURN count(b) AS c")).as("every row meets the %d nodes the rows created", ROWS).isEqualTo((long) ROWS * ROWS);
  }

  @Test
  void aMatchAfterASubqueryThatDeletesReadsWhatEveryRowLeft() {
    database.command("opencypher", "UNWIND range(1, " + ROWS + ") AS i CREATE (:A {id: i})").close();
    assertThat(count("UNWIND range(1, " + ROWS + ") AS i CALL (i) { MATCH (a:A {id: i}) DETACH DELETE a } "
        + "MATCH (b:A) RETURN count(b) AS c")).isZero();
  }

  @Test
  void aMergeBeforeADeleteInsideASubqueryBodyRunsForEveryRowFirst() {
    assertThat(count("UNWIND range(1, " + ROWS + ") AS i MERGE (a:A {k: 1})-[r:R]->(b:B {k: 2}) CALL (r) { DELETE r } "
        + "RETURN count(*) AS c")).isEqualTo((long) ROWS);
    assertThat(count("MATCH (n) RETURN count(n) AS c")).as("one pair of nodes, merged by the first row").isEqualTo(2L);
  }

  @Test
  void aMergeBeforeADeleteInsideAForeachRunsForEveryRowFirst() {
    assertThat(count("UNWIND [1, 2, 3] AS i MERGE (a:A {k: 1})-[r:R]->(b:B {k: 2}) FOREACH (x IN [r] | DELETE x) "
        + "RETURN count(*) AS c")).isEqualTo(3L);
    assertThat(count("MATCH (n) RETURN count(n) AS c")).as("one pair of nodes, merged by the first row").isEqualTo(2L);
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
