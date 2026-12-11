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

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14476: a FOREACH write followed by a second FOREACH write of the same property ran the first FOREACH
 * for every row before the second one started, so the second FOREACH of an earlier row overtook the first FOREACH of a later row.
 * No clause reads the property, so the rows run in order, as in Neo4j and as a SET followed by a FOREACH does since #13120.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14476ForeachAfterForeachRowOrderTest extends TestHelper {
  private static final String FIRST_ON_ROW_2  = "FOREACH (_ IN CASE WHEN i = 2 THEN [1] ELSE [] END | SET n.v = 'first')";
  private static final String SECOND_ON_ROW_1 = "FOREACH (_ IN CASE WHEN i = 1 THEN [1] ELSE [] END | SET n.v = 'second')";

  @Test
  void twoForeachSetsRunTheRowsInOrder() {
    assertThat(valueAfter("MATCH (n:T) UNWIND [1, 2] AS i " + FIRST_ON_ROW_2 + " " + SECOND_ON_ROW_1)).isEqualTo("first");
  }

  @Test
  void aForeachRemoveAfterAForeachSetRunsTheRowsInOrder() {
    assertThat(valueAfter("MATCH (n:T) UNWIND [1, 2] AS i " + FIRST_ON_ROW_2
        + " FOREACH (_ IN CASE WHEN i = 1 THEN [1] ELSE [] END | REMOVE n.v)")).isEqualTo("first");
  }

  @Test
  void twoForeachSetsAfterAMergeRunTheRowsInOrder() {
    assertThat(valueAfter("UNWIND [1, 2] AS i MERGE (n:T {k: 'c'}) " + FIRST_ON_ROW_2 + " " + SECOND_ON_ROW_1)).isEqualTo("first");
  }

  @Test
  void twoForeachSetsKeepTheRowOrderAcrossPullBatches() {
    // 250 rows span three pull batches of 100: the second FOREACH of row 1 still runs before the first FOREACH of row 250
    assertThat(valueAfter("MATCH (n:T) UNWIND range(1, 250) AS i "
        + "FOREACH (_ IN CASE WHEN i = 250 THEN [1] ELSE [] END | SET n.v = 'first') "
        + "FOREACH (_ IN CASE WHEN i = 1 THEN [1] ELSE [] END | SET n.v = 'second')")).isEqualTo("first");
  }

  @Test
  void aWithBetweenTheTwoForeachClausesKeepsTheRowOrder() {
    assertThat(valueAfter("MATCH (n:T) UNWIND [1, 2] AS i " + FIRST_ON_ROW_2 + " WITH n, i " + SECOND_ON_ROW_1)).isEqualTo("first");
  }

  @Test
  void anUnwindBetweenTheTwoForeachClausesKeepsTheRowOrder() {
    assertThat(valueAfter("MATCH (n:T) UNWIND [1, 2] AS i " + FIRST_ON_ROW_2 + " UNWIND [1] AS j " + SECOND_ON_ROW_1))
        .isEqualTo("first");
  }

  @Test
  void anUnwindAndAWithBetweenTheTwoForeachClausesKeepTheRowOrder() {
    // the WITH asks the UNWIND before it whether it has another row once it holds the current one, which pulled the next row
    // through the first FOREACH before the second FOREACH had seen the current row
    assertThat(valueAfter("MATCH (n:T) UNWIND [1, 2] AS i " + FIRST_ON_ROW_2 + " UNWIND [1] AS j WITH n, i, j " + SECOND_ON_ROW_1))
        .isEqualTo("first");
  }

  @Test
  void twoWithClausesBetweenTheTwoForeachClausesKeepTheRowOrder() {
    assertThat(valueAfter("MATCH (n:T) UNWIND [1, 2] AS i " + FIRST_ON_ROW_2 + " WITH n, i WITH n, i " + SECOND_ON_ROW_1))
        .isEqualTo("first");
  }

  @Test
  void aSetThenAnUnwindAndAWithThenAForeachKeepTheRowOrder() {
    // the shape of #13120: the SET reads nothing, so the rows run in order whatever stands between it and the FOREACH
    assertThat(valueAfter("MATCH (n:T) UNWIND [1, 2] AS i SET n.v = CASE WHEN i = 2 THEN 'first' ELSE 'x' END "
        + "UNWIND [1] AS j WITH n, i, j " + SECOND_ON_ROW_1)).isEqualTo("first");
  }

  @Test
  void aSetBeforeTheTwoForeachClausesKeepsTheRowOrder() {
    assertThat(valueAfter("MATCH (n:T) UNWIND [1, 2] AS i SET n.z = i " + FIRST_ON_ROW_2 + " " + SECOND_ON_ROW_1)).isEqualTo("first");
  }

  @Test
  void aNestedForeachBodyOfPropertyWritesKeepsTheRowOrder() {
    assertThat(valueAfter("MATCH (n:T) UNWIND [1, 2] AS i "
        + "FOREACH (_ IN CASE WHEN i = 2 THEN [1] ELSE [] END | FOREACH (__ IN [1] | SET n.v = 'first')) "
        + "FOREACH (_ IN CASE WHEN i = 1 THEN [1] ELSE [] END | FOREACH (__ IN [1] | REMOVE n.v))")).isEqualTo("first");
  }

  @Test
  void aSetThatTheForeachReadsStillRunsForEveryRowFirst() {
    // the control of the issue, the shape of #13120: the SET reads n.v, so every SET runs before the first FOREACH
    assertThat(valueAfter("MATCH (n:T) UNWIND [1, 2] AS i SET n.v = CASE WHEN i = 2 THEN 'first' ELSE n.v END "
        + "FOREACH (_ IN CASE WHEN i = 1 THEN [1] ELSE [] END | SET n.v = 'second')")).isEqualTo("second");
  }

  @Test
  void aForeachThatTheNextForeachReadsStillRunsForEveryRowFirst() {
    // the second FOREACH reads n.c, which the first one writes: the first runs for every row before the second reads, so each
    // row records the final counter (a first FOREACH that streamed would record 1, 2 and 3)
    final String statement = "MATCH (n:T) UNWIND range(1, 3) AS i FOREACH (_ IN [1] | SET n.c = coalesce(n.c, 0) + 1) "
        + "FOREACH (_ IN [1] | SET n.d = coalesce(n.d, []) + [n.c])";
    database.transaction(() -> database.command("opencypher", "CREATE (:T {k: 'c'})"));
    try {
      database.transaction(() -> database.command("opencypher", statement));
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:T) RETURN n.c AS c, n.d AS d")) {
        final var row = rs.next();
        assertThat(row.<Number>getProperty("c").longValue()).isEqualTo(3L);
        assertThat(row.<List<Number>>getProperty("d").stream().map(Number::longValue)).containsExactly(3L, 3L, 3L);
      }
    } finally {
      database.transaction(() -> database.command("opencypher", "MATCH (n:T) DELETE n"));
    }
  }

  @Test
  void aGroupingAfterTheForeachStillReadsTheWritesOfEveryRow() {
    // both rows bind the same node: the sum after the grouping by n reads the write of the second row for both of them
    database.transaction(() -> database.command("opencypher", "CREATE (:T {k: 'c'})"));
    try {
      database.transaction(() -> database.command("opencypher",
          "MATCH (n:T) UNWIND [1, 2] AS i FOREACH (_ IN [1] | SET n.v = i) WITH n, sum(n.v) AS s SET n.total = s"));
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:T) RETURN n.total AS t")) {
        assertThat(rs.next().<Number>getProperty("t").longValue()).isEqualTo(4L);
      }
    } finally {
      database.transaction(() -> database.command("opencypher", "MATCH (n:T) DELETE n"));
    }
  }

  @Test
  void aForeachThatEndsTheStatementIsUnchanged() {
    assertThat(valueAfter("MATCH (n:T) UNWIND [1, 2] AS i " + FIRST_ON_ROW_2)).isEqualTo("first");
  }

  /** The value of {@code n.v} after the statement ran on a database holding one {@code (:T {k: 'c'})}. */
  private Object valueAfter(final String statement) {
    database.transaction(() -> database.command("opencypher", "CREATE (:T {k: 'c'})"));
    try {
      database.transaction(() -> database.command("opencypher", statement));
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:T) RETURN n.v AS v")) {
        return rs.next().getProperty("v");
      }
    } finally {
      database.transaction(() -> database.command("opencypher", "MATCH (n:T) DELETE n"));
    }
  }
}
