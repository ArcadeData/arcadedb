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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A MERGE directly followed by a FOREACH whose body deletes or creates: a clause runs for all its rows before the next one
 * starts, so the MERGE of a later row must not see what the FOREACH of an earlier row deleted or created. Expected values
 * are the answers of Neo4j 5.26 for the same statements on an empty database.
 */
class CypherMergeThenForeachWriteBarrierTest extends TestHelper {

  @ParameterizedTest
  @ValueSource(strings = { "DELETE n", "DETACH DELETE n" })
  void aDeleteInTheBodyRemovesTheNodeEveryRowMerged(final String delete) {
    assertThat(rows("UNWIND [true, false] AS del MERGE (n:T {k: 'c'}) "
        + "FOREACH (_ IN CASE WHEN del THEN [1] ELSE [] END | " + delete + ") RETURN del")).isEqualTo(2L);
    assertThat(count("MATCH (n:T) RETURN count(n) AS c")).as("both rows merged the node the first row deleted").isZero();
  }

  @Test
  void aDeleteInANestedForeachRemovesTheNodeEveryRowMerged() {
    assertThat(rows("UNWIND [true, false] AS del MERGE (n:T {k: 'c'}) "
        + "FOREACH (x IN [1] | FOREACH (_ IN CASE WHEN del THEN [1] ELSE [] END | DETACH DELETE n)) RETURN del")).isEqualTo(2L);
    assertThat(count("MATCH (n:T) RETURN count(n) AS c")).isZero();
  }

  @Test
  void aRelationshipDeleteInTheBodyRemovesTheRelationshipEveryRowMerged() {
    assertThat(rows("CREATE (s:S) WITH s UNWIND [true, false] AS del MERGE (s)-[r:R {k: 'c'}]->(s) "
        + "FOREACH (_ IN CASE WHEN del THEN [1] ELSE [] END | DELETE r) RETURN del")).isEqualTo(2L);
    assertThat(count("MATCH ()-[r:R]->() RETURN count(r) AS c")).isZero();
  }

  @Test
  void aCreateInTheBodyIsNotMatchedByTheMergeOfALaterRow() {
    assertThat(rows("UNWIND [{k: 'c'}, {k: 'c'}] AS row MERGE (n:T {k: row.k}) "
        + "FOREACH (_ IN [1] | CREATE (:T {k: row.k})) RETURN row.k AS k")).as("one MERGE row per input row").isEqualTo(2L);
    assertThat(count("MATCH (n:T) RETURN count(n) AS c")).as("the merged node and one created per row").isEqualTo(3L);
  }

  @Test
  void aWithBetweenTheMergeAndTheForeachAnswersTheSame() {
    assertThat(rows("UNWIND [true, false] AS del MERGE (n:T {k: 'c'}) WITH n, del "
        + "FOREACH (_ IN CASE WHEN del THEN [1] ELSE [] END | DELETE n) RETURN del")).isEqualTo(2L);
    assertThat(count("MATCH (n:T) RETURN count(n) AS c")).isZero();
  }

  private long rows(final String cypher) {
    final long[] count = new long[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext()) {
          rs.next();
          ++count[0];
        }
      }
    });
    return count[0];
  }

  private long count(final String cypher) {
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }
}
