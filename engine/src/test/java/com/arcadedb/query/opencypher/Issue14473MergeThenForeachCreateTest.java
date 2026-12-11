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
 * Regression test for issue #14473: a MERGE directly followed by a FOREACH whose body creates what the MERGE matches streamed
 * its rows, so the MERGE of a later row matched the node the FOREACH of an earlier row had created and handed its row on once
 * more. Clause by clause (and in Neo4j 5.26) every MERGE runs before the first FOREACH: 2 rows and 3 nodes. The DELETE forms of
 * the issue were fixed with #14502 and are pinned here too.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14473MergeThenForeachCreateTest extends TestHelper {
  private static final String T_NODES = "MATCH (n:T) RETURN count(n) AS n";

  @Test
  void aForeachCreateDoesNotReachTheMergeOfALaterRow() {
    assertOutcome("UNWIND [{k: 'c'}, {k: 'c'}] AS row MERGE (n:T {k: row.k}) FOREACH (_ IN [1] | CREATE (:T {k: row.k})) "
        + "RETURN count(*) AS c", 2, T_NODES, 3);
  }

  @Test
  void aNestedForeachCreateDoesNotReachTheMergeOfALaterRow() {
    assertOutcome("UNWIND [{k: 'c'}, {k: 'c'}] AS row MERGE (n:T {k: row.k}) "
        + "FOREACH (_ IN [1] | FOREACH (__ IN [1] | CREATE (:T {k: row.k}))) RETURN count(*) AS c", 2, T_NODES, 3);
  }

  @Test
  void aForeachCreateDoesNotReachTheMergeOfAnUnlabelledNode() {
    // the MERGE reads no label and no key: it matches every node, the ones a body of an earlier row created too
    assertOutcome("UNWIND [1, 2] AS i MERGE (n) FOREACH (_ IN [1] | CREATE (:T)) RETURN count(*) AS c", 2,
        "MATCH (n) RETURN count(n) AS n", 3);
  }

  @Test
  void aForeachCreateOfARelationshipDoesNotReachTheMergeOfALaterRow() {
    assertOutcome("CREATE (s:S) WITH s UNWIND [1, 2] AS i MERGE (s)-[r:R]->(s) FOREACH (_ IN [1] | CREATE (s)-[:R]->(s)) "
        + "RETURN count(*) AS c", 2, "MATCH ()-[r:R]->() RETURN count(r) AS n", 3);
  }

  @Test
  void aForeachCreateOfAnotherLabelKeepsTheRowsRunning() {
    // control: the body creates nothing the MERGE can match
    assertOutcome("UNWIND [{k: 'c'}, {k: 'c'}] AS row MERGE (n:T {k: row.k}) FOREACH (_ IN [1] | CREATE (:U {k: row.k})) "
        + "RETURN count(*) AS c", 2, T_NODES, 1);
  }

  @Test
  void aForeachDeleteDoesNotReachTheMergeOfALaterRow() {
    assertOutcome("UNWIND [true, false] AS del MERGE (n:T {k: 'c'}) FOREACH (_ IN CASE WHEN del THEN [1] ELSE [] END | DELETE n) "
        + "RETURN count(*) AS c", 2, T_NODES, 0);
    assertOutcome("UNWIND [true, false] AS del MERGE (n:T {k: 'c'}) "
        + "FOREACH (x IN [1] | FOREACH (_ IN CASE WHEN del THEN [1] ELSE [] END | DETACH DELETE n)) RETURN count(*) AS c", 2, T_NODES, 0);
  }

  @Test
  void aWithBetweenTheMergeAndTheForeachAnswersTheSame() {
    assertOutcome("UNWIND [{k: 'c'}, {k: 'c'}] AS row MERGE (n:T {k: row.k}) WITH n, row FOREACH (_ IN [1] | CREATE (:T {k: row.k})) "
        + "RETURN count(*) AS c", 2, T_NODES, 3);
  }

  private void assertOutcome(final String statement, final long expectedRows, final String check, final long expectedLeft) {
    try {
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", statement)) {
          assertThat(rs.next().<Number>getProperty("c").longValue()).as(statement).isEqualTo(expectedRows);
        }
      });
      try (final ResultSet rs = database.query("opencypher", check)) {
        assertThat(rs.next().<Number>getProperty("n").longValue()).as(statement).isEqualTo(expectedLeft);
      }
    } finally {
      database.transaction(() -> database.command("opencypher", "MATCH (n) DETACH DELETE n"));
    }
  }
}
