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
import com.arcadedb.database.Identifiable;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.Function;
import com.arcadedb.function.FunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.graph.Edge;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the rows of a write statement see of each other: a clause runs for every row before the next clause reads what it wrote,
 * the rows run in order where no clause reads the write, and a write clause reads what the earlier rows of it left.
 * <ul>
 * <li>#14473: a MERGE directly followed by a FOREACH whose body creates what the MERGE matches streamed its rows, so the MERGE of
 * a later row matched the node the FOREACH of an earlier row had created. Every MERGE runs before the first FOREACH (as in Neo4j
 * 5.26); the DELETE forms were fixed with #14502 and are pinned too.</li>
 * <li>#14476: two FOREACH writes of one property ran the first one for every row before the second started, so the second FOREACH
 * of an earlier row overtook the first one of a later row.</li>
 * <li>#16131: the body of a CALL ran for a whole pull batch before the write after it ran for the first row.</li>
 * <li>#15218: a SET that a later grouping reads streamed its rows when the grouping key was the variable it writes through. The
 * grouping makes that variable unique per row after it, not where the SET runs.</li>
 * <li>#14943: a SET after a CREATE or MERGE whose value reads the graph sees every node the clause before it wrote.</li>
 * <li>#15274: a procedure or function handed an entity reads it before the writes of a later clause.</li>
 * </ul>
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherWriteRowOrderTest {
  // Regression: #14473
  @Nested
  class MergeThenForeachCreate extends TestHelper {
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

  // Regression: #14476
  @Nested
  class ForeachAfterForeach extends TestHelper {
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

  // Regression: #16131
  /**
   * The body of a {@code CALL { }} wrote for a whole pull batch before the clause after it wrote for the first row, so the write of
   * an earlier row replaced the one of a later row. Each statement runs with 2 rows and with 250, more than two pull batches: the
   * body writes on the last row, the clause after it on the first one.
   */
  @Nested
  class WriteAfterCallBody extends TestHelper {
    private static final String ROWS   = "UNWIND range(1, $n) AS k MATCH (n:T) ";
    private static final String FIRST  = "FOREACH (_ IN CASE WHEN k = $n THEN [1] ELSE [] END | SET n.v = 'first')";
    private static final String SECOND = "FOREACH (_ IN CASE WHEN k = 1 THEN [1] ELSE [] END | SET n.v = 'second')";
    private static final String CALL   = "CALL (n, k) { " + FIRST + " } ";

    @ParameterizedTest
    @ValueSource(strings = {
        // the write of the body
        CALL + SECOND,
        "CALL (n, k) { SET n.v = CASE WHEN k = $n THEN 'first' ELSE 'x' END } " + SECOND,
        "CALL (k) { FOREACH (_ IN CASE WHEN k = $n THEN [1] ELSE [] END | MERGE (x:T {k: 'c'}) ON MATCH SET x.v = 'first') } " + SECOND,
        "CALL { WITH n, k " + FIRST + " } " + SECOND,
        "OPTIONAL CALL (n, k) { " + FIRST + " RETURN k AS z } " + SECOND,
        "CALL (n, k) { " + FIRST + " RETURN k AS z } " + SECOND,
        "CALL (n, k) { " + FIRST + " WITH k UNWIND [1, 2, 3] AS z RETURN z } " + SECOND,
        "CALL (n, k) { CALL (n, k) { " + FIRST + " } } " + SECOND,
        // the write after it
        CALL + "FOREACH (_ IN CASE WHEN k = 1 THEN [1] ELSE [] END | REMOVE n.v)",
        CALL + "CALL (n, k) { " + SECOND + " }",
        CALL + "CALL (n, k) { " + SECOND + " RETURN k AS z } FOREACH (_ IN CASE WHEN k = 1 THEN [1] ELSE [] END | REMOVE n.v)",
        FIRST + " CALL (n, k) { " + SECOND + " }",
        // what stands between the two
        CALL + "WITH n, k " + SECOND,
        CALL + "UNWIND [1] AS j " + SECOND,
        CALL + "UNWIND [1] AS j WITH n, k, j " + SECOND,
        "CALL (n, k) { " + FIRST + " RETURN k AS z } WITH n, k, z UNWIND [1] AS j " + SECOND,
        CALL + "SET n.z = k " + SECOND,
        CALL + "CREATE (:L) " + SECOND,
        "CALL (n, k) { " + FIRST + " RETURN k AS z } CREATE (:L) " + SECOND,
        "CALL (n, k) { " + FIRST + " RETURN k AS z } CREATE (x:L) SET x.k = k WITH n, k " + SECOND,
        CALL + "CALL (k) { CREATE (:L) } " + SECOND,
        CALL + "CALL (k) { RETURN k * 2 AS x } " + SECOND,
        // the same without a CALL
        FIRST + " CREATE (:L) " + SECOND,
        FIRST + " CALL (k) { CREATE (:L) } " + SECOND,
        FIRST + " CALL (k) { RETURN k * 2 AS x } " + SECOND })
    void theRowsRunInOrder(final String clauses) {
      for (final int n : new int[] { 2, 250 })
        assertThat(valueAfter(ROWS + clauses, n)).as("%d rows", n).isEqualTo("first");
    }

    /** From its second execution on, the literals of a statement are parameters: the rows run in the same order. */
    @ParameterizedTest
    @ValueSource(strings = {
        "UNWIND [1, 2] AS k MATCH (n:T) CALL (n, k) { FOREACH (_ IN CASE WHEN k = 2 THEN [1] ELSE [] END | SET n.v = 'first') } ",
        "UNWIND range(1, 2) AS k MATCH (n:T) FOREACH (_ IN CASE WHEN k = 2 THEN [1] ELSE [] END | SET n.v = 'first') ",
        "UNWIND [1, 2] AS i MATCH (n:T) WITH n, i, 2 AS last WITH n, i AS k, last "
            + "FOREACH (_ IN CASE WHEN k = last THEN [1] ELSE [] END | SET n.v = 'first') " })
    void theSameStatementRunAgainAnswersTheSame(final String first) {
      for (int run = 1; run <= 4; run++)
        assertThat(valueAfter(first + SECOND, 2)).as("run %d", run).isEqualTo("first");
    }

    @Test
    void aRemoveInTheBodyRunsInOrder() {
      for (final int n : new int[] { 2, 250 })
        assertThat(valueAfter(ROWS + "CALL (n, k) { FOREACH (_ IN CASE WHEN k = $n THEN [1] ELSE [] END | REMOVE n.v) } " + SECOND, n))
            .as("%d rows", n).isNull();
    }

    /** A DELETE reads whole what it deletes: every write before it runs first, with a CALL as without one. */
    @Test
    void aDeleteBetweenTheTwoWritesRunsAfterTheFirstOfEveryRow() {
      for (final int n : new int[] { 2, 250 })
        for (final String write : new String[] { FIRST, CALL, "CALL (n, k) { " + FIRST + " RETURN k AS z }" }) {
          database.transaction(() -> database.command("opencypher", "UNWIND range(1, $n) AS k CREATE (:D {k: k})", Map.of("n", n)).close());
          final String statement = "MATCH (d:D) WITH d, d.k AS k ORDER BY k MATCH (n:T) " + write + " WITH n, k, d DELETE d " + SECOND;
          assertThat(valueAfter(statement, n)).as("%s, %d rows", statement, n).isEqualTo("second");
        }
    }

    /** What the body reads must not see what the clause after it writes for an earlier row. */
    @ParameterizedTest
    @ValueSource(strings = {
        "CALL (k) { MATCH (m:T) SET m.x = 1 RETURN count(m) AS c } CREATE (:T {k: 'c'}) RETURN max(c) AS r",
        "CALL (k) { MATCH (m:T) SET m.x = 1 RETURN count(m) AS c } FOREACH (_ IN [1] | CREATE (:T {k: 'c'})) RETURN max(c) AS r",
        "CALL (k) { MATCH (m:T) SET m.x = 1 RETURN count(m) AS c } CALL (k) { CREATE (:T {k: 'c'}) } RETURN max(c) AS r",
        "CALL (n) { SET n.x = 1 RETURN coalesce(n.w, 1) AS c } SET n.w = k + 1 RETURN max(c) AS r",
        "CALL (n) { SET n.x = 1 RETURN coalesce(n.w, 1) AS c } CALL (n, k) { SET n.w = k + 1 } RETURN max(c) AS r",
        "CALL (n) { MATCH (m:T {k: 'c'}) SET m.x = 1 RETURN count(m) AS c } SET n.k = 'd' RETURN min(c) AS r",
        "CALL (n) { MATCH (m:T) WHERE NOT m:U SET n.x = 1 RETURN count(m) AS c } SET n:U RETURN min(c) AS r" })
    void theBodyDoesNotReadALaterWriteOfAnEarlierRow(final String clauses) {
      for (final int n : new int[] { 2, 250 })
        assertThat(resultOf(ROWS + clauses, n)).as("%d rows", n).isEqualTo(1L);
    }

    /** What a later CALL reads of the first body's writes, it reads after every row was written. */
    @ParameterizedTest
    @ValueSource(strings = {
        "CALL (n, k) { SET n.c = k } CALL (n) { RETURN n.c AS c } RETURN min(c) AS r",
        "CALL (n, k) { SET n.c = k } CALL (n) { SET n.d = n.c RETURN n.d AS c } RETURN min(c) AS r",
        "CALL (n, k) { SET n.c = k } CALL (n) { MATCH (m:T) SET m.d = 1 RETURN m.c AS c } RETURN min(c) AS r",
        "CALL (n, k) { SET n.c = k } CALL (n) { UNWIND [1] AS u RETURN u ORDER BY n.c } WITH n, k RETURN $n AS r",
        "SET n.c = k WITH n, k CALL (n) { RETURN n.c AS c } RETURN min(c) AS r" })
    void aLaterCallReadsTheWritesOfEveryRow(final String clauses) {
      for (final int n : new int[] { 2, 250 })
        assertThat(resultOf(ROWS + clauses, n)).as("%d rows", n).isEqualTo((long) n);
    }

    /** The node the body links to is deleted by the clause after it: every row is linked before the first one deletes it. */
    @ParameterizedTest
    @ValueSource(strings = { "DETACH DELETE b", "FOREACH (_ IN [1] | DETACH DELETE b)", "CALL (b) { DETACH DELETE b }" })
    void aDeleteOfANodeTheBodyWritesRunsLast(final String delete) {
      for (final int n : new int[] { 2, 250 }) {
        database.transaction(() -> database.command("opencypher", "CREATE (:B)").close());
        valueAfter(ROWS + "MATCH (b:B) CALL (n, k, b) { SET n.x = k CREATE (n)-[:R]->(b) } " + delete, n);
        try (final ResultSet rs = database.query("opencypher", "MATCH (b:B) RETURN count(b) AS c")) {
          assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
        }
      }
    }

    private Object valueAfter(final String statement, final int n) {
      return onOneNode(statement, n, "MATCH (n:T) RETURN n.v AS r");
    }

    private Object resultOf(final String statement, final int n) {
      return onOneNode(statement, n, null);
    }

    /** Runs the statement on a database holding one {@code (:T {k: 'c'})}, and answers its first row or the one of {@code check}. */
    private Object onOneNode(final String statement, final int n, final String check) {
      database.transaction(() -> database.command("opencypher", "CREATE (:T {k: 'c'})").close());
      try {
        final List<Object> answer = new ArrayList<>();
        database.transaction(() -> {
          try (final ResultSet rs = database.command("opencypher", statement, Map.of("n", n))) {
            while (rs.hasNext())
              answer.add(rs.next().getProperty("r"));
          }
        });
        if (check != null)
          try (final ResultSet rs = database.query("opencypher", check)) {
            return rs.next().getProperty("r");
          }
        return answer.getFirst() instanceof Number number ? number.longValue() : answer.getFirst();
      } finally {
        database.transaction(() -> database.command("opencypher", "MATCH (n) DETACH DELETE n").close());
      }
    }
  }

  // Regression: #15218
  @Nested
  class WriteReadByLaterGrouping extends TestHelper {
    @Test
    void aGroupingAfterASetReadsTheWritesOfEveryRow() {
      assertThat(totalAfter("MATCH (n:T) UNWIND [1, 2] AS i SET n.v = i WITH n, sum(n.v) AS s SET n.total = s")).isEqualTo(4L);
    }

    @Test
    void aGroupingAfterAMapSetReadsTheWritesOfEveryRow() {
      assertThat(totalAfter("MATCH (n:T) UNWIND [1, 2] AS i SET n += {v: i} WITH n, sum(n.v) AS s SET n.total = s")).isEqualTo(4L);
    }

    @Test
    void aGroupingAfterAMergeActionReadsTheWritesOfEveryRow() {
      assertThat(totalAfter("MATCH (t:T) UNWIND [1, 2] AS i MERGE (n:T {k: 'c'}) ON MATCH SET n.v = i WITH n, sum(n.v) AS s "
          + "SET n.total = s")).isEqualTo(4L);
    }

    @Test
    void aGroupingByAVariableUniqueAtTheSetStillAnswersEachRowsOwnWrite() {
      // control: every row binds its own node where the SET runs, so each one reads its own write whether the rows stream or not
      database.transaction(() -> database.command("opencypher", "CREATE (:U {i: 1}), (:U {i: 2})"));
      database.transaction(() -> database.command("opencypher", "MATCH (n:U) SET n.v = n.i * 10 WITH n, sum(n.v) AS s SET n.total = s"));
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:U) RETURN n.total AS t ORDER BY t")) {
        assertThat(rs.stream().map(r -> r.<Number>getProperty("t").longValue()).toList()).isEqualTo(List.of(10L, 20L));
      }
    }

    /** The value of {@code n.total} after the statement ran on a database holding one {@code (:T {k: 'c'})}. */
    private long totalAfter(final String statement) {
      database.transaction(() -> database.command("opencypher", "CREATE (:T {k: 'c'})"));
      try {
        database.transaction(() -> database.command("opencypher", statement));
        try (final ResultSet rs = database.query("opencypher", "MATCH (n:T) RETURN n.total AS t")) {
          return rs.next().<Number>getProperty("t").longValue();
        }
      } finally {
        database.transaction(() -> database.command("opencypher", "MATCH (n) DETACH DELETE n"));
      }
    }
  }

  // Regression: #14500
  /**
   * A write clause reads a node it does not write as the earlier rows of the same clause left it, as Neo4j does: on the chain
   * 1 -> 2 -> 3 with every balance at 1, adding {@code a.bal} into {@code b.bal} in the order of {@code a.id} stores 1, 2, 3.
   * It stored 1, 2, 2: row 2 read node 2 as it was before row 1 wrote it.
   */
  @Nested
  class SetReadsEarlierRowWrite extends TestHelper {
    private static final String CHAIN = "MATCH (a:Acct)-[:NEXT]->(b:Acct) WITH a, b ORDER BY a.id ";

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:Acct {id: 1, bal: 1})-[:NEXT]->(:Acct {id: 2, bal: 1})-[:NEXT]->(:Acct {id: 3, bal: 1})").close());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "SET b.bal = b.bal + a.bal",
        "SET b += {bal: b.bal + a.bal}",
        "SET b = {id: b.id, bal: b.bal + a.bal}",
        "FOREACH (ignored IN [1] | SET b.bal = b.bal + a.bal)",
        "MERGE (b)-[:X]->(:Log {id: b.id}) ON CREATE SET b.bal = b.bal + a.bal",
        "CALL { WITH a, b SET b.bal = b.bal + a.bal }" })
    void aWriteReadsWhatTheEarlierRowsWrote(final String write) {
      command(CHAIN + write);
      assertThat(balances()).containsExactly(1L, 2L, 3L);
    }

    @Test
    void mergeOnMatchSetReadsWhatTheEarlierRowsWrote() {
      command("MATCH (x:Acct) CREATE (x)-[:X]->(:Log {id: x.id})");
      command(CHAIN + "MERGE (b)-[:X]->(:Log {id: b.id}) ON MATCH SET b.bal = b.bal + a.bal");
      assertThat(balances()).containsExactly(1L, 2L, 3L);
    }

    /** The pattern of a MERGE reads a bound node as the earlier rows left it: row 2 merges a Log of 2, not of 1. */
    @Test
    void mergePatternPropertiesReadWhatTheEarlierRowsWrote() {
      command(CHAIN + "MERGE (b)-[:LOG]->(l:Log {v: a.bal}) ON CREATE SET b.bal = b.bal + a.bal");
      assertThat(balances()).containsExactly(1L, 2L, 3L);
      assertThat(logs("l.v")).containsExactly(1L, 2L);
    }

    /** A node the MERGE pattern reads through a map the row holds is read as the earlier rows left it, as the alias is. */
    @Test
    void mergePatternReadsAHeldMapAsTheEarlierRowsLeftIt() {
      command(CHAIN.replace("WITH a, b ", "WITH a, b, {n: a} AS held ")
          + "MERGE (b)-[:LOG]->(:Log {v: a.bal, nested: held.n.bal}) ON CREATE SET b.bal = b.bal + a.bal");
      assertThat(balances()).containsExactly(1L, 2L, 3L);
      assertThat(logs("l.v")).containsExactly(1L, 2L);
      assertThat(logs("l.nested")).containsExactly(1L, 2L);
    }

    /** A node an earlier row's ON CREATE moved to another type (a label write, #13655) and wrote is read with that write. */
    @Test
    void mergePatternReadsANodeAnEarlierRowRelabelledAndWrote() {
      command(CHAIN + "MERGE (b)-[:LOG]->(:Log {v: a.bal}) ON CREATE SET b.bal = b.bal + a.bal, b:Seen");
      assertThat(balances()).containsExactly(1L, 2L, 3L);
      assertThat(logs("l.v")).containsExactly(1L, 2L);
    }

    @Test
    void aNodeReadThroughAPathReadsWhatTheEarlierRowsWrote() {
      command("MATCH p = (a:Acct)-[:NEXT]->(b:Acct) WITH p, b ORDER BY nodes(p)[0].id SET b.bal = b.bal + nodes(p)[0].bal");
      assertThat(balances()).containsExactly(1L, 2L, 3L);
    }

    /** The row reads one value: what the SET of row 2 computed with is what row 2 returns. */
    @Test
    void theSetAndTheReturnOfARowReadTheSameValue() {
      final List<Long> readBySet = new ArrayList<>();
      final List<Long> returned = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            CHAIN + "SET b.bal = b.bal + a.bal, b.seen = a.bal RETURN a.bal AS returned, b.seen AS readBySet")) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            readBySet.add(row.<Number>getProperty("readBySet").longValue());
            returned.add(row.<Number>getProperty("returned").longValue());
          }
        }
      });
      assertThat(readBySet).containsExactly(1L, 2L);
      assertThat(returned).containsExactly(1L, 2L);
    }

    /** Two nodes, each set from the other: the second row reads the first row's write (Neo4j stores 12 and 22). */
    @Test
    void twoNodesSetFromEachOther() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Pair {k: 1, v: 1}), (:Pair {k: 2, v: 2})").close());
      command("MATCH (a:Pair), (b:Pair) WHERE a <> b WITH a, b ORDER BY a.k SET a.v = b.v + 10");
      final List<Long> stored = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (x:Pair) RETURN x.v AS v ORDER BY x.k")) {
        while (rs.hasNext())
          stored.add(rs.next().<Number>getProperty("v").longValue());
      }
      assertThat(stored).containsExactly(12L, 22L);
    }

    /** The same two nodes in the other order: row 1 writes the second node, and row 2 reads that write, never the other way. */
    @Test
    void aRowReadsTheWritesOfTheRowsBeforeItNeverOfTheRowsAfterIt() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Pair {k: 1, v: 1}), (:Pair {k: 2, v: 2})").close());
      command("MATCH (a:Pair), (b:Pair) WHERE a <> b WITH a, b ORDER BY a.k DESC SET a.v = b.v + 10");
      final List<Long> stored = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (x:Pair) RETURN x.v AS v ORDER BY x.k")) {
        while (rs.hasNext())
          stored.add(rs.next().<Number>getProperty("v").longValue());
      }
      assertThat(stored).containsExactly(21L, 11L);
    }

    /** A node the row binds twice is one record: the alias the clause only reads is lined up as the one it writes. */
    @Test
    void aNodeBoundTwiceInARowReadsWhatTheEarlierRowsWrote() {
      command("MATCH (a:Acct)-[:NEXT]->(b:Acct) WITH a, b, b AS c ORDER BY a.id SET b.bal = c.bal + a.bal");
      assertThat(balances()).containsExactly(1L, 2L, 3L);
    }

    /** A MERGE that writes no property leaves the nodes it binds as they are and still creates what its pattern asks for. */
    @Test
    void aPlainMergeCreatesWhatItsPatternAsksFor() {
      command(CHAIN + "MERGE (b)-[:LOG]->(:Log {v: a.bal})");
      assertThat(balances()).containsExactly(1L, 1L, 1L);
      assertThat(logs("l.v")).containsExactly(1L, 1L);
    }

    /** A MERGE that writes, over rows that each carry their own map (the bulk-import shape), keeps every row's own map. */
    @Test
    void rowMapsOfAMergeThatWritesStayTheOnesOfTheirRows() {
      command("UNWIND [{id: 10, v: 1}, {id: 11, v: 2}, {id: 12, v: 3}] AS row MERGE (n:Item {id: row.id}) ON CREATE SET n.v = row.v");
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:Item) RETURN n.v AS v ORDER BY n.id")) {
        while (rs.hasNext())
          values.add(rs.next().<Number>getProperty("v").longValue());
      }
      assertThat(values).containsExactly(1L, 2L, 3L);
    }

    private void command(final String cypher) {
      database.transaction(() -> database.command("opencypher", cypher).close());
    }

    private List<Long> logs(final String expression) {
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (l:Log) RETURN " + expression + " AS v ORDER BY v")) {
        while (rs.hasNext())
          values.add(rs.next().<Number>getProperty("v").longValue());
      }
      return values;
    }

    private List<Long> balances() {
      final List<Long> balances = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "MATCH (x:Acct) RETURN x.bal AS bal ORDER BY x.id")) {
        while (rs.hasNext())
          balances.add(rs.next().<Number>getProperty("bal").longValue());
      }
      return balances;
    }
  }

  // Regression: #14747
  /**
   * A label write rewrites the vertex under a new RID, and with a write clause after the grouping the write hands its rows out
   * one at a time, so a grouping received one node under its old RID and under its new one and split it into several groups.
   * Neo4j 5.26 answers one group per node.
   */
  @Nested
  class GroupingAfterRelabel extends TestHelper {
    @BeforeEach
    void createGraph() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:Person {name:'a'}), (b:Person {name:'b'}), (c:Person {name:'c'}),
                 (a)-[:KNOWS]->(b), (b)-[:KNOWS]->(c), (c)-[:KNOWS]->(b)"""));
    }

    @Test
    void countPerNodeThenSetIsOneGroupPerNode() {
      final Map<String, Object> byName = byName(
          "MATCH (p:Person)-[:KNOWS]->(f) SET p:Active WITH f, count(*) AS c SET f.followers = c RETURN f.name AS name, c", "c");
      assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));

      final Map<String, Object> stored = byName("MATCH (n:Person) WHERE n.followers IS NOT NULL RETURN n.name AS name, n.followers AS v", "v");
      assertThat(stored).isEqualTo(Map.of("b", 2L, "c", 1L));
      assertThat(count("MATCH (n:Active) RETURN count(n) AS c")).isEqualTo(3L);
    }

    @Test
    void collectPerNodeThenSetIsOneGroupPerNode() {
      final Map<String, Object> byName = byName(
          "MATCH (p:Person)-[:KNOWS]->(f) SET p:Active WITH f, collect(p.name) AS ps SET f.n = size(ps) RETURN f.name AS name, size(ps) AS s",
          "s");
      assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));

      final Map<String, Object> stored = byName("MATCH (n:Person) WHERE n.n IS NOT NULL RETURN n.name AS name, n.n AS v", "v");
      assertThat(stored).isEqualTo(Map.of("b", 2L, "c", 1L));
    }

    @Test
    void multiKeyGroupThenSetIsOneGroupPerNode() {
      final Map<String, Object> byName = byName(
          "MATCH (p:Person)-[:KNOWS]->(f) SET p:Active WITH f.name AS name, f, count(*) AS c SET f.followers = c RETURN name, c", "c");
      assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));

      final Map<String, Object> stored = byName("MATCH (n:Person) WHERE n.followers IS NOT NULL RETURN n.name AS name, n.followers AS v", "v");
      assertThat(stored).isEqualTo(Map.of("b", 2L, "c", 1L));
    }

    @Test
    void removeLabelThenGroupThenSetIsOneGroupPerNode() {
      final Map<String, Object> byName = byName(
          "MATCH (p:Person)-[:KNOWS]->(f) REMOVE p:Person WITH f, count(*) AS c SET f.followers = c RETURN f.name AS name, c", "c");
      assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));

      final Map<String, Object> stored = byName("MATCH (n) WHERE n.followers IS NOT NULL RETURN n.name AS name, n.followers AS v", "v");
      assertThat(stored).isEqualTo(Map.of("b", 2L, "c", 1L));
    }

    @Test
    void groupThenCreateCreatesOnePerNode() {
      final Map<String, Object> byName = byName(
          "MATCH (p:Person)-[:KNOWS]->(f) SET p:Active WITH f, count(*) AS c CREATE (:Log {name: f.name, c: c}) RETURN f.name AS name, c",
          "c");
      assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));

      assertThat(count("MATCH (l:Log) RETURN count(l) AS c")).isEqualTo(2L);
      final Map<String, Object> stored = byName("MATCH (l:Log) RETURN l.name AS name, l.c AS v", "v");
      assertThat(stored).isEqualTo(Map.of("b", 2L, "c", 1L));
    }

    @Test
    void minMaxAvgPerNodeThenSetIsOneGroupPerNode() {
      final Map<String, Object> byName = byName("""
          MATCH (p:Person)-[:KNOWS]->(f) SET p:Active
          WITH f, min(p.name) AS lo, max(p.name) AS hi, avg(size(p.name)) AS av
          SET f.range = lo + '-' + hi
          RETURN f.name AS name, lo + '-' + hi + '-' + av AS v""", "v");
      assertThat(byName).isEqualTo(Map.of("b", "a-c-1.0", "c", "b-b-1.0"));

      final Map<String, Object> stored = byName("MATCH (n:Person) WHERE n.range IS NOT NULL RETURN n.name AS name, n.range AS v", "v");
      assertThat(stored).isEqualTo(Map.of("b", "a-c", "c", "b-b"));
    }

    /** The second reproduction of the issue: a cross product ordered before the label write, grouped and created after it. */
    @Test
    void crossProductGroupThenCreateCreatesOnePerNode() {
      database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 1}), (:N {id: 2}), (:N {id: 3})"));

      final Map<Object, Object> byId = new HashMap<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", """
            MATCH (x:N), (y:N) WITH x, y ORDER BY x.id, y.id SET x:C
            WITH y, count(*) AS c ORDER BY y.id CREATE (:L {id: y.id, c: c})
            RETURN y.id AS id, c""")) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            final Object previous = byId.put(((Number) row.getProperty("id")).longValue(), ((Number) row.getProperty("c")).longValue());
            assertThat(previous).as("id answered twice: " + row.getProperty("id")).isNull();
          }
        }
      });
      assertThat(byId).isEqualTo(Map.of(1L, 3L, 2L, 3L, 3L, 3L));
      assertThat(count("MATCH (l:L) RETURN count(l) AS c")).isEqualTo(3L);
      assertThat(count("MATCH (l:L) WHERE l.c = 3 RETURN count(l) AS c")).isEqualTo(3L);
    }

    /** Control: without the trailing write the grouping drained its input before any later clause ran, and was right already. */
    @Test
    void withoutTheTrailingWriteTheGroupingWasAlreadyRight() {
      final Map<String, Object> byName = byName("MATCH (p:Person)-[:KNOWS]->(f) SET p:Active WITH f, count(*) AS c RETURN f.name AS name, c",
          "c");
      assertThat(byName).isEqualTo(Map.of("b", 2L, "c", 1L));
    }

    /** Every row as name to value; a name answered twice fails, since that is the split this issue is about. */
    private Map<String, Object> byName(final String query, final String valueColumn) {
      final Map<String, Object> byName = new HashMap<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            final Object value = row.getProperty(valueColumn);
            final Object previous = byName.put(row.getProperty("name"), value instanceof Number n ? (Object) n.longValue() : value);
            assertThat(previous).as("name answered twice: " + row.getProperty("name")).isNull();
          }
        }
      });
      return byName;
    }

    private long count(final String query) {
      final List<Result> rows = database.query("opencypher", query).stream().toList();
      return ((Number) rows.getFirst().getProperty("c")).longValue();
    }
  }

  // Regression: #14943
  /**
   * Issue #14943: a SET right after a CREATE or a MERGE whose value reads the graph (a COUNT / COLLECT / EXISTS subquery) sees
   * every node the clause before it wrote, as openCypher runs a clause for all its rows before the next one. Folded into the
   * CREATE or MERGE (#8735) the value saw only the nodes of the earlier rows (0, 1, 2 instead of 3, 3, 3), and the SET streaming
   * behind a MERGE saw only the first pull batches (200..300 instead of 300). A value that does not read the graph is still folded.
   * <p>
   * The UNWIND statements are planned clause by clause, the MATCH-led ones by the optimizer path.
   */
  @Nested
  class SetSubqueryAfterWrite extends TestHelper {
    private static final Pattern SET_STEP = Pattern.compile("(?m)^\\s*\\+ SET\\b");
    private static final int     ROWS     = 300;

    @Test
    void createSetCountSeesEveryCreatedNode() {
      write("UNWIND range(1, $n) AS i CREATE (c:C14943 {i: i}) SET c.b = COUNT { MATCH (x:C14943) }");
      assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
    }

    @Test
    void createSetCollectSeesEveryCreatedNode() {
      write("UNWIND range(1, $n) AS i CREATE (c:C14943 {i: i}) SET c.b = COLLECT { MATCH (x:C14943) RETURN x.i }");
      assertStored("min(size(c.b))", "max(size(c.b))", ROWS, ROWS);
    }

    @Test
    void createSetExistsSeesTheNodeOfTheLastRow() {
      write("UNWIND range(1, $n) AS i CREATE (c:C14943 {i: i}) SET c.b = EXISTS { MATCH (x:C14943 {i: $n}) }");
      try (final ResultSet rs = database.query("opencypher", "MATCH (c:C14943) WHERE c.b = true RETURN count(c) AS n")) {
        assertThat(((Number) rs.next().getProperty("n")).intValue()).isEqualTo(ROWS);
      }
    }

    @Test
    void createSetMergeMapSeesEveryCreatedNode() {
      write("UNWIND range(1, $n) AS i CREATE (c:C14943 {i: i}) SET c += {b: COUNT { MATCH (x:C14943) }}");
      assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
    }

    @Test
    void createSetPatternComprehensionSeesEveryCreatedNode() {
      write("CREATE (:A14943 {i: 0})");
      write("MATCH (a:A14943) UNWIND range(1, $n) AS i CREATE (a)-[:R14943]->(c:C14943 {i: i}) "
          + "SET c.b = size([(a)-[:R14943]->(x) | x.i])");
      assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
    }

    @Test
    void mergeSetCountSeesEveryMergedNode() {
      write("UNWIND range(1, $n) AS i MERGE (c:C14943 {i: i}) SET c.b = COUNT { MATCH (x:C14943) }");
      assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
    }

    @Test
    void mergeWithSetCountSeesEveryMergedNode() {
      write("UNWIND range(1, $n) AS i MERGE (c:C14943 {i: i}) WITH c SET c.b = COUNT { MATCH (x:C14943) }");
      assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
    }

    @Test
    void matchCreateSetCountSeesEveryCreatedNode() {
      write("UNWIND range(1, $n) AS i CREATE (:A14943 {i: i})");
      write("MATCH (a:A14943) CREATE (c:C14943 {i: a.i}) SET c.b = COUNT { MATCH (x:C14943) }");
      assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
    }

    @Test
    void matchMergeSetCountSeesEveryMergedNode() {
      write("UNWIND range(1, $n) AS i CREATE (:A14943 {i: i})");
      write("MATCH (a:A14943) MERGE (c:C14943 {i: a.i}) SET c.b = COUNT { MATCH (x:C14943) }");
      assertStored("min(c.b)", "max(c.b)", ROWS, ROWS);
    }

    /**
     * ON CREATE SET belongs to the MERGE of its own row and runs once that row's node exists, so the subquery sees the node of
     * the row and of every row before it (1..n), never only the earlier ones (0..n-1) as when it was folded into the first save.
     */
    @Test
    void mergeOnCreateSetCountSeesTheNodeOfItsOwnRow() {
      write("UNWIND range(1, $n) AS i MERGE (c:C14943 {i: i}) ON CREATE SET c.b = COUNT { MATCH (x:C14943) }");
      assertStored("min(c.b)", "max(c.b)", 1, ROWS);
      try (final ResultSet rs = database.query("opencypher", "MATCH (c:C14943) WHERE c.b <> c.i RETURN count(c) AS n")) {
        assertThat(((Number) rs.next().getProperty("n")).intValue()).isZero();
      }
    }

    @Test
    void mergeOnCreateSetExistsSeesTheNodeOfItsOwnRow() {
      write("UNWIND range(1, $n) AS i MERGE (c:C14943 {i: i}) ON CREATE SET c.b = EXISTS { MATCH (x:C14943 {i: i}) }");
      try (final ResultSet rs = database.query("opencypher", "MATCH (c:C14943) WHERE c.b = true RETURN count(c) AS n")) {
        assertThat(((Number) rs.next().getProperty("n")).intValue()).isEqualTo(ROWS);
      }
    }

    /** The body of a FOREACH runs element by element: the SET of each element sees the node that element created. */
    @Test
    void foreachCreateSetCountSeesTheNodeOfItsOwnElement() {
      write("FOREACH (i IN range(1, $n) | CREATE (c:C14943 {i: i}) SET c.b = COUNT { MATCH (x:C14943) })");
      assertStored("min(c.b)", "max(c.b)", 1, ROWS);
    }

    @Test
    void setThatReadsTheGraphIsNotFoldedAndGetsTheBarrier() {
      for (final String query : new String[] {
          "UNWIND range(1, 3) AS i CREATE (c:C14943 {i: i}) SET c.b = COUNT { MATCH (x:C14943) }",
          "UNWIND range(1, 3) AS i MERGE (c:C14943 {i: i}) SET c.b = EXISTS { MATCH (x:C14943 {i: 3}) }",
          "MATCH (a:A14943) CREATE (c:C14943 {i: a.i}) SET c += {b: COLLECT { MATCH (x:C14943) RETURN x.i }}" }) {
        final String plan = explain(query);
        assertThat(plan).as(plan).contains("EAGER");
        assertThat(SET_STEP.matcher(plan).find()).as(plan).isTrue();
      }
    }

    @Test
    void setThatDoesNotReadTheGraphIsStillFolded() {
      for (final String query : new String[] {
          "UNWIND range(1, 3) AS i CREATE (c:C14943 {i: i}) SET c.b = i * 2",
          "UNWIND range(1, 3) AS i MERGE (c:C14943 {i: i}) SET c += {b: i}" }) {
        final String plan = explain(query);
        assertThat(plan).as(plan).doesNotContain("EAGER");
        assertThat(SET_STEP.matcher(plan).find()).as(plan).isFalse();
      }
    }

    private void write(final String query) {
      database.transaction(() -> database.command("opencypher", query, Map.of("n", ROWS)).close());
    }

    private void assertStored(final String min, final String max, final int expectedMin, final int expectedMax) {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (c:C14943) RETURN count(c) AS n, " + min + " AS lo, " + max + " AS hi")) {
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("n")).intValue()).isEqualTo(ROWS);
        assertThat(((Number) row.getProperty("lo")).intValue()).isEqualTo(expectedMin);
        assertThat(((Number) row.getProperty("hi")).intValue()).isEqualTo(expectedMax);
      }
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }

  // Regression: #15274
  /**
   * Issue #15274: a Java procedure reads the properties of the relationships of a matched path (or of a relationship it is handed),
   * and a later {@code CALL { ... SET r.k5 = true }} writes them. Cypher runs a clause for every row before the next clause starts,
   * so the procedure of every row reads {@code false}, whatever the later clause writes. Streamed, the paths of the MATCH share
   * their relationships: the {@code SET} of the first rows had already written {@code true} when the procedure of a later row read
   * a relationship they share (LEFT: 6 rows of {@code [true, true]} and one of {@code [false, true]} out of 108), while the same
   * query with a pass-through {@code WITH *} in front of the clauses answered {@code [false, false]} everywhere (RIGHT).
   * <p>
   * The planner could not see the read: the property reads of a clause are the ones its expressions name, and a procedure reads
   * through the entity it is handed whatever key it asks for, so the {@code SET} of the next clause met no read to conflict with.
   * The {@code WITH *} happened to be the barrier the query was missing, as the empty {@code FOREACH} of issue #7171 was.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ProcedureReadBeforeSubqueryWrite extends TestHelper {
    private static final String PROBE = "probe15274.k5";

    private static final String SETUP = """
        CREATE (a:Probe {id: 0}), (b:Probe {id: 1}), (c:Probe {id: 2})
        WITH a, b, c
        UNWIND range(0, 2) AS slot
        CREATE (a)-[:LINK {slot: slot, k5: false}]->(b)
        CREATE (a)-[:LINK {slot: slot, k5: false}]->(c)
        CREATE (b)-[:LINK {slot: slot, k5: false}]->(a)
        CREATE (b)-[:LINK {slot: slot, k5: false}]->(c)
        CREATE (c)-[:LINK {slot: slot, k5: false}]->(a)
        CREATE (c)-[:LINK {slot: slot, k5: false}]->(b)""";

    private static final String LEFT = """
        MATCH p = TRAIL (a:Probe) -[:LINK*2]-> (c:Probe)
        CALL (p) {
          CALL probe15274.k5(p) YIELD rids, values
          RETURN rids AS beforeRids, values AS beforeK5
        }
        CALL (p) {
          UNWIND relationships(p) AS r
          SET r.k5 = true
          RETURN count(*) AS writes
        }
        CALL (p) {
          CALL probe15274.k5(p) YIELD rids, values
          RETURN rids AS afterRids, values AS afterK5
        }
        RETURN a, p, c, beforeRids, beforeK5, writes, afterRids, afterK5""";

    private static final String RIGHT = LEFT.replace("-[:LINK*2]-> (c:Probe)\n", "-[:LINK*2]-> (c:Probe)\nWITH *\n");

    /** Reads the {@code k5} of every relationship of the path (or of the relationship) it is handed, as the reporter's plugin does. */
    private static final class K5Probe implements CypherProcedure {
      private final String name;

      private K5Probe(final String name) {
        this.name = name;
      }

      @Override
      public String getName() {
        return name;
      }

      @Override
      public int getMinArgs() {
        return 1;
      }

      @Override
      public int getMaxArgs() {
        return 1;
      }

      @Override
      public String getDescription() {
        return "Returns the k5 values read from the relationships of a path or of a relationship";
      }

      @Override
      public List<String> getYieldFields() {
        return List.of("rids", "values");
      }

      @Override
      public Stream<Result> execute(final Object[] args, final Result input, final CommandContext context) {
        final List<Edge> edges = new ArrayList<>();
        if (args[0] instanceof TraversalPath path)
          edges.addAll(path.getEdges());
        else if (args[0] instanceof Identifiable identifiable && identifiable.asDocument() instanceof Edge edge)
          edges.add(edge);
        final List<String> rids = new ArrayList<>(edges.size());
        final List<Object> values = new ArrayList<>(edges.size());
        for (final Edge edge : edges) {
          rids.add(edge.getIdentity().toString());
          values.add(edge.get("k5"));
        }
        return Stream.of(new ResultInternal().setProperty("rids", rids).setProperty("values", values));
      }
    }

    @BeforeEach
    void registerProbe() {
      CypherProcedureRegistry.registerOrReplace(new K5Probe(PROBE));
      database.command("opencypher", SETUP).close();
    }

    @AfterEach
    void unregisterProbe() {
      CypherProcedureRegistry.unregister(PROBE);
    }

    @Test
    void theProcedureOfEveryRowReadsTheValuesBeforeTheSetOfTheNextClause() {
      final Map<String, Object> before = beforeValuesByPath(LEFT);
      assertThat(before).hasSize(108);
      assertThat(before.values()).as("every row read the relationships before any SET ran").allSatisfy(
          values -> assertThat(values).isEqualTo(List.of(false, false)));
    }

    @Test
    void aPassThroughWithStarDoesNotChangeWhatTheProcedureReads() {
      final Map<String, Object> left = beforeValuesByPath(LEFT);
      clearAndSeed();
      final Map<String, Object> right = beforeValuesByPath(RIGHT);
      assertThat(right).hasSize(108);
      assertThat(right).isEqualTo(left);
      assertThat(right.values()).allSatisfy(values -> assertThat(values).isEqualTo(List.of(false, false)));
    }

    @Test
    void theProcedureReadsTheValuesTheSetWroteAfterIt() {
      try (final ResultSet resultSet = database.command("opencypher", LEFT)) {
        int rows = 0;
        while (resultSet.hasNext()) {
          final Result row = resultSet.next();
          assertThat((List<?>) row.getProperty("afterK5")).isEqualTo(List.of(true, true));
          ++rows;
        }
        assertThat(rows).isEqualTo(108);
      }
    }

    @Test
    void aProcedureHandedARelationshipSharedByManyRowsReadsItBeforeTheSet() {
      // each relationship is the second hop of several rows: the SET of the first row of a relationship must not reach the read of the next
      final String query = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          CALL (r) {
            CALL probe15274.k5(r) YIELD rids, values
            RETURN rids AS beforeRids, values AS beforeK5
          }
          CALL (r) {
            SET r.k5 = true
            RETURN 1 AS wrote
          }
          RETURN beforeRids, beforeK5""";
      int rows = 0;
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          assertThat((List<?>) resultSet.next().getProperty("beforeK5")).isEqualTo(List.of(false));
          ++rows;
        }
      }
      assertThat(rows).isGreaterThan(18);
    }

    @Test
    void aProcedureCalledDirectlyInTheOuterQueryReadsTheValuesBeforeTheSetOfTheNextClause() {
      final String query = """
          MATCH p = TRAIL (a:Probe) -[:LINK*2]-> (c:Probe)
          CALL probe15274.k5(p) YIELD rids, values
          CALL (p) {
            UNWIND relationships(p) AS r
            SET r.k5 = true
            RETURN count(*) AS writes
          }
          RETURN values AS beforeK5""";
      int rows = 0;
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          assertThat((List<?>) resultSet.next().getProperty("beforeK5")).isEqualTo(List.of(false, false));
          ++rows;
        }
      }
      assertThat(rows).isEqualTo(108);
    }

    @Test
    void aProcedureThatFollowsTheSetInAPlainClauseStillSeesTheWrite() {
      // the order of the clauses is kept: a read AFTER the SET reads the new value, only a read BEFORE it is protected
      final String query = """
          MATCH (a:Probe)-[r:LINK]->(b:Probe)
          SET r.k5 = true
          WITH r
          CALL probe15274.k5(r) YIELD values
          RETURN values AS afterK5""";
      int rows = 0;
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          assertThat((List<?>) resultSet.next().getProperty("afterK5")).isEqualTo(List.of(true));
          ++rows;
        }
      }
      assertThat(rows).isEqualTo(18);
    }

    @Test
    void aProcedureOfAnOuterClauseHandedASharedRelationshipReadsItBeforeTheSetOfTheNextClause() {
      final String query = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          CALL probe15274.k5(r) YIELD values
          SET r.k5 = true
          RETURN values AS beforeK5""";
      int rows = 0;
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          assertThat((List<?>) resultSet.next().getProperty("beforeK5")).isEqualTo(List.of(false));
          ++rows;
        }
      }
      assertThat(rows).isGreaterThan(18);
    }

    @Test
    void aProcedureOfAnOuterClauseHandedAPathReadsTheValuesBeforeTheSetOfAnUnwoundRelationship() {
      final String query = """
          MATCH p = TRAIL (a:Probe) -[:LINK*2]-> (c:Probe)
          CALL probe15274.k5(p) YIELD values
          UNWIND relationships(p) AS r
          SET r.k5 = true
          RETURN values AS beforeK5""";
      int rows = 0;
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          assertThat((List<?>) resultSet.next().getProperty("beforeK5")).isEqualTo(List.of(false, false));
          ++rows;
        }
      }
      assertThat(rows).isEqualTo(216);
    }

    @Test
    void theReadsStayBeforeTheWritesOnABiggerGraph() {
      seedBiggerGraph();
      final Map<String, Object> before = beforeValuesByPath(LEFT);
      assertThat(before).hasSize(2400);
      assertThat(before.values()).allSatisfy(values -> assertThat(values).isEqualTo(List.of(false, false)));
    }

    @Test
    void aProcedureHandedAnEntityPutsTheBarrierInFrontOfTheWrite() {
      assertThat(explain(LEFT)).contains("EAGER");
    }

    @Test
    void aProcedureHandedOnlyPlainValuesKeepsTheWriteStreaming() {
      // nothing of the graph is handed over: the property write has no read to wait for
      final String query = """
          MATCH (n:Probe)
          CALL probe15274.k5(1) YIELD values
          SET n.seen = true
          RETURN count(*) AS c""";
      assertThat(explain(query)).doesNotContain("EAGER");
      final String listQuery = """
          UNWIND [1, 2, 3] AS i
          CALL probe15274.k5(i) YIELD values
          MATCH (n:Probe {id: 0})
          SET n.seen = i
          RETURN count(*) AS c""";
      assertThat(explain(listQuery)).doesNotContain("EAGER");
    }

    @Test
    void aProcedureOfAnOuterClauseFedByAnUnwindReadsBeforeTheWriteAcrossTheBatchesItPulls() {
      // an UNWIND hands its rows over 100 at a time (the 108 paths are two batches): the CALL runs for the first batch before the
      // SET of its rows, and for the second one after it, unless the SET waits for every read
      final String query = """
          MATCH p = TRAIL (a:Probe) -[:LINK*2]-> (c:Probe)
          WITH collect(p) AS ps
          UNWIND ps AS p
          CALL probe15274.k5(p) YIELD values
          UNWIND relationships(p) AS r
          SET r.k5 = true
          RETURN values AS beforeK5""";
      int rows = 0;
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          assertThat((List<?>) resultSet.next().getProperty("beforeK5")).isEqualTo(List.of(false, false));
          ++rows;
        }
      }
      assertThat(rows).isEqualTo(216);
      assertThat(explain(query)).contains("EAGER");
    }

    @Test
    void aFunctionHandedAWholeRelationshipReadsItBeforeTheSetOfTheNextClause() {
      // the same hazard as the procedure, through a function that reads every property of the entity it is handed
      final String query = """
          MATCH p = TRAIL (a:Probe) -[:LINK*2]-> (c:Probe)
          CALL (p) {
            UNWIND relationships(p) AS r
            RETURN collect(apoc.convert.toJson(r)) AS js
          }
          CALL (p) {
            UNWIND relationships(p) AS r
            SET r.k5 = true
            RETURN count(*) AS w
          }
          RETURN js""";
      int rows = 0;
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          assertThat(String.valueOf(resultSet.next().<Object>getProperty("js"))).doesNotContain("\"k5\":true");
          ++rows;
        }
      }
      assertThat(rows).isEqualTo(108);
    }

    @Test
    void aFunctionThatReadsNoContentOfTheEntityKeepsTheWriteStreaming() {
      // the relationship is shared by several rows, so the write would wait for a read of its properties, but id() and type() read none
      final String streaming = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          WITH r, type(r) AS t, id(r) AS i
          SET r.seen = t
          RETURN count(*) AS c""";
      assertThat(explain(streaming)).doesNotContain("EAGER");
      assertThat(explain(streaming.replace("id(r) AS i", "apoc.convert.toJson(r) AS i"))).contains("EAGER");
    }

    @Test
    void aProcedureHandedTheAnswerOfAScalarFunctionHoldsNoEntityAndKeepsTheWriteStreaming() {
      final String query = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          CALL probe15274.k5(%s) YIELD values
          SET r.seen = true
          RETURN count(*) AS c""";
      assertThat(explain(query.formatted("id(r)"))).doesNotContain("EAGER");
      assertThat(explain(query.formatted("size([r])"))).doesNotContain("EAGER");
      // the entity itself, or one a function hands on, is read by the procedure
      assertThat(explain(query.formatted("r"))).contains("EAGER");
      assertThat(explain(query.formatted("head([r])"))).contains("EAGER");
      assertThat(explain(query.formatted("coalesce(r, null)"))).contains("EAGER");
    }

    @Test
    void aFunctionInsideTheArgumentOfAScalarFunctionStillReadsTheEntity() {
      final String query = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          CALL probe15274.k5(%s) YIELD values
          SET r.seen = true
          RETURN count(*) AS c""";
      // toJson reads every key of r, whatever size() makes of its answer
      assertThat(explain(query.formatted("size(apoc.convert.toJson(head([r])))"))).contains("EAGER");
      assertThat(explain(query.formatted("size(apoc.convert.toJson(r))"))).contains("EAGER");
      // the entity handed as it is, alone or in a list literal, is only counted or identified
      assertThat(explain(query.formatted("size([r, r])"))).doesNotContain("EAGER");
    }

    @Test
    void aScalarFunctionOverFunctionsThatOnlyPassTheEntityOnKeepsTheWriteStreaming() {
      final String query = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          CALL probe15274.k5(%s) YIELD values
          SET r.seen = true
          RETURN count(*) AS c""";
      assertThat(explain(query.formatted("size(coalesce([r], []))"))).doesNotContain("EAGER");
      assertThat(explain(query.formatted("size(tail([r, r]))"))).doesNotContain("EAGER");
    }

    @Test
    void aFunctionTheAnalyzerDoesNotKnowAboveAScalarFunctionSparesNothing() {
      // a user-defined function can turn the number id(r) back into the record r, which the procedure then reads: toString is no
      // function the analyzer knows to answer a scalar, so it stands for any of them
      final String query = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          CALL probe15274.k5(%s) YIELD values
          SET r.k5 = true
          RETURN count(*) AS c""";
      assertThat(explain(query.formatted("toString(id(r))"))).contains("EAGER");
      final String projected = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          WITH r, toString(id(r)) AS x
          CALL probe15274.k5(x) YIELD values
          SET r.k5 = true
          RETURN count(*) AS c""";
      assertThat(explain(projected)).contains("EAGER");
    }

    @Test
    void aFunctionBoundToTheNameOfAScalarBuiltInIsNotTakenForTheBuiltIn() {
      final String query = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          WITH r, id(r) AS x
          WITH r, properties(x) AS before
          SET r.k5 = true
          RETURN before""";
      // the built-in id() answers a number, so x holds no record and properties(x) reads nothing of r
      assertThat(explain(query)).doesNotContain("EAGER");
      final StatelessFunction originalCypher = CypherFunctionRegistry.get("id");
      final Function originalUnified = FunctionRegistry.get("id");
      CypherFunctionRegistry.registerOrReplace(new StatelessFunction() {
        @Override
        public String getName() {
          return "id";
        }

        @Override
        public Object execute(final Object[] args, final CommandContext context) {
          return args[0];
        }
      });
      try {
        // an application replaced id() by a function that hands the entity back: x is the relationship, and properties(x) reads it
        assertThat(explain(query)).contains("EAGER");
      } finally {
        if (originalCypher != null)
          CypherFunctionRegistry.registerOrReplace(originalCypher);
        else
          CypherFunctionRegistry.unregister("id");
        if (originalUnified != null)
          FunctionRegistry.registerOrReplace(originalUnified);
        else
          FunctionRegistry.unregister("id");
      }
      assertThat(explain(query)).doesNotContain("EAGER");
    }

    @Test
    void aYieldCannotBindTheNameAgain() {
      final String query = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          WITH r, id(r) AS i
          CALL probe15274.k5(i) YIELD values AS i
          CALL probe15274.k5(i) YIELD values AS w
          SET r.k5 = true
          RETURN count(*) AS c""";
      // a yielded column declares a new name: one already bound is refused, as in Neo4j (#13889)
      assertThatThrownBy(() -> explain(query)).hasMessageContaining("VariableAlreadyBound");
      // the same name kept as a scalar, with the second call yielding another name, streams
      assertThat(explain(query.replace("YIELD values AS i", "YIELD values AS j"))).doesNotContain("EAGER");
    }

    @Test
    void aFunctionHandedTheEntityThroughAListOrAPassThroughFunctionReadsIt() {
      // toJson(head([r])) reads every key of r, so the SET of one of them has to wait for it, with or without a scalar around it
      final String projected = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          WITH r, size(apoc.convert.toJson(head([r]))) AS i
          CALL probe15274.k5(i) YIELD values
          SET r.k5 = true
          RETURN count(*) AS c""";
      assertThat(explain(projected)).contains("EAGER");
      assertThat(explain(projected.replace("size(apoc.convert.toJson(head([r])))", "id(r)"))).doesNotContain("EAGER");
    }

    @Test
    void theAliasOfAScalarFunctionAnswerHoldsNoEntityAndKeepsTheWriteStreaming() {
      final String query = """
          MATCH (a:Probe)-[:LINK]->(b:Probe)-[r:LINK]->(c:Probe)
          WITH r, %s AS i
          CALL probe15274.k5(i) YIELD values
          SET r.seen = true
          RETURN count(*) AS c""";
      assertThat(explain(query.formatted("id(r)"))).doesNotContain("EAGER");
      assertThat(explain(query.formatted("size([r])"))).doesNotContain("EAGER");
      // an alias of the entity itself is the entity
      assertThat(explain(query.formatted("r"))).contains("EAGER");
    }

    @Test
    void aFunctionOfAScalarImportedByASubqueryBodyKeepsTheWriteStreaming() {
      final String query = """
          UNWIND [1, 2, 3] AS i
          CALL (i) {
            RETURN toString(i) AS s
          }
          MATCH (n:Probe {id: 0})
          SET n.seen = i
          RETURN count(*) AS c""";
      assertThat(explain(query)).doesNotContain("EAGER");
      // the body binds i to a relationship before the function is handed it
      final String rebound = """
          UNWIND [1, 2, 3] AS i
          CALL (i) {
            MATCH (:Probe)-[r:LINK]->(:Probe)
            WITH r AS i
            RETURN toString(i) AS s
          }
          MATCH (n:Probe {id: 0})
          SET n.seen = true
          RETURN count(*) AS c""";
      assertThat(explain(rebound)).contains("EAGER");
    }

    @Test
    void aScalarImportedByASubqueryBodyKeepsTheWriteStreaming() {
      // a batch of plain values handed through CALL (row) { CALL proc(row) } holds no record: no barrier before the write
      final String query = """
          UNWIND [1, 2, 3] AS i
          CALL (i) {
            CALL probe15274.k5(i) YIELD values
            RETURN values AS v
          }
          MATCH (n:Probe {id: 0})
          SET n.seen = i
          RETURN count(*) AS c""";
      assertThat(explain(query)).doesNotContain("EAGER");
      assertThat(explain(query.replace("CALL (i) {", "CALL {\n  WITH i"))).doesNotContain("EAGER");
    }

    @Test
    void aSubqueryBodyThatBindsTheNameAgainStillReadsTheEntityItBinds() {
      // the body rebinds i to a relationship before the call: it is not the scalar the outer query holds
      final String query = """
          UNWIND [1, 2, 3] AS i
          CALL (i) {
            MATCH (:Probe)-[r:LINK]->(:Probe)
            WITH r AS i
            CALL probe15274.k5(i) YIELD values
            RETURN values AS v
          }
          MATCH (n:Probe {id: 0})
          SET n.seen = true
          RETURN count(*) AS c""";
      assertThat(explain(query)).contains("EAGER");
    }

    private String explain(final String query) {
      try (final ResultSet resultSet = database.command("opencypher", "EXPLAIN " + query)) {
        return resultSet.next().getProperty("executionPlanAsString");
      }
    }

    /** 6 nodes and 120 relationships: 2400 paths of two relationships, past every batch size a step pulls its input in. */
    private void seedBiggerGraph() {
      database.command("opencypher", "MATCH (n:Probe) DETACH DELETE n").close();
      database.command("opencypher", "UNWIND range(0, 5) AS i CREATE (:Probe {id: i})").close();
      database.command("opencypher", """
          MATCH (a:Probe), (b:Probe) WHERE a.id <> b.id
          UNWIND range(0, 3) AS slot
          CREATE (a)-[:LINK {slot: slot, k5: false}]->(b)""").close();
    }

    private void clearAndSeed() {
      database.command("opencypher", "MATCH (n:Probe) DETACH DELETE n").close();
      database.command("opencypher", SETUP).close();
    }

    /** The {@code beforeK5} of every row keyed by its {@code beforeRids}, asserting that a path is answered with one value only. */
    private Map<String, Object> beforeValuesByPath(final String query) {
      final Map<String, Object> byPath = new HashMap<>();
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        while (resultSet.hasNext()) {
          final Result row = resultSet.next();
          final String key = String.valueOf(row.<Object>getProperty("beforeRids"));
          final Object previous = byPath.put(key, row.getProperty("beforeK5"));
          assertThat(previous).as("a path is matched once: " + key).isNull();
        }
      }
      return byPath;
    }
  }
}
