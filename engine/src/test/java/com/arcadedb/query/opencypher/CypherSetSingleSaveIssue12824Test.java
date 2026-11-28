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
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for GitHub issue #12824: an openCypher {@code SET n.a = 2, n.b = 2, n.c = 2} saved the record once per
 * item, so a BEFORE/AFTER UPDATE trigger fired once per item and saw half-applied records. The items of one SET clause
 * are now applied together and every record the clause touches is saved once, as SQL {@code UPDATE} with several
 * assignments and Cypher {@code SET n += {...}} already did.
 * <p>
 * A labelled {@code MATCH} runs on the optimizer path and an unlabelled one on the legacy step chain: both build the same
 * SET step, and both are exercised.
 */
class CypherSetSingleSaveIssue12824Test extends TestHelper {

  @BeforeEach
  void setUpSchema() {
    database.command("sql", "CREATE VERTEX TYPE T");
    database.command("sql", "CREATE DOCUMENT TYPE Audit BUCKETS 1");
    database.command("sql",
        "CREATE TRIGGER bu BEFORE UPDATE ON TYPE T EXECUTE SQL 'INSERT INTO Audit SET phase = \"before\", k = $record.k, a = $record.a, b = $record.b, c = $record.c'");
    database.command("sql",
        "CREATE TRIGGER au AFTER UPDATE ON TYPE T EXECUTE SQL 'INSERT INTO Audit SET phase = \"after\", k = $record.k, a = $record.a, b = $record.b, c = $record.c'");
    insert("INSERT INTO T SET k = 1, a = 0, b = 0, c = 0");
  }

  @Test
  void multiItemSetFiresUpdateTriggersOnceWithFinalStateOnOptimizerPath() {
    database.command("opencypher", "MATCH (n:T) SET n.a = 2, n.b = 2, n.c = 2").close();

    assertThat(audit()).containsExactly("before k=1 a=2 b=2 c=2", "after k=1 a=2 b=2 c=2");
  }

  @Test
  void multiItemSetFiresUpdateTriggersOnceWithFinalStateOnLegacyPath() {
    database.command("opencypher", "MATCH (n) WHERE n.k = 1 SET n.a = 2, n.b = 2, n.c = 2").close();

    assertThat(audit()).containsExactly("before k=1 a=2 b=2 c=2", "after k=1 a=2 b=2 c=2");
  }

  @Test
  void multiItemSetInsideAnExplicitTransactionFiresOnce() {
    database.transaction(() -> database.command("opencypher", "MATCH (n:T) SET n.a = 2, n.b = 2, n.c = 2").close());

    assertThat(audit()).containsExactly("before k=1 a=2 b=2 c=2", "after k=1 a=2 b=2 c=2");
  }

  @Test
  void mixedItemShapesFireOnce() {
    database.command("opencypher", "MATCH (n:T) SET n['a'] = 3, n.b = null, n += {c: 3}").close();

    assertThat(audit()).containsExactly("before k=1 a=3 b=null c=3", "after k=1 a=3 b=null c=3");
  }

  @Test
  void clauseWritingTwoRecordsSavesEachOnce() {
    insert("INSERT INTO T SET k = 2, a = 0, b = 0, c = 0");

    database.command("opencypher", "MATCH (x:T {k: 1}), (y:T {k: 2}) SET x.a = 1, y.a = 2, x.b = 3").close();

    assertThat(audit()).containsExactlyInAnyOrder("before k=1 a=1 b=3 c=0", "after k=1 a=1 b=3 c=0", "before k=2 a=2 b=0 c=0",
        "after k=2 a=2 b=0 c=0");
  }

  @Test
  void mergeOnMatchSetFiresOnce() {
    database.command("opencypher", "MERGE (n:T {k: 1}) ON MATCH SET n.a = 5, n.b = 5, n.c = 5").close();

    assertThat(audit()).containsExactly("before k=1 a=5 b=5 c=5", "after k=1 a=5 b=5 c=5");
  }

  @Test
  void mergeFollowedBySetClauseFiresOnce() {
    database.command("opencypher", "MERGE (n:T {k: 1}) SET n.a = 6, n.b = 6, n.c = 6").close();

    assertThat(audit()).containsExactly("before k=1 a=6 b=6 c=6", "after k=1 a=6 b=6 c=6");
  }

  @Test
  void foreachSetFiresOnce() {
    database.command("opencypher", "MATCH (n:T) FOREACH (i IN [7] | SET n.a = i, n.b = i, n.c = i)").close();

    assertThat(audit()).containsExactly("before k=1 a=7 b=7 c=7", "after k=1 a=7 b=7 c=7");
  }

  @Test
  void rowFanoutStillSavesOncePerRowAndAccumulates() {
    database.command("opencypher", "MATCH (n:T) UNWIND [1, 2] AS i SET n.a = n.a + i, n.b = i").close();

    assertThat(audit()).containsExactly("before k=1 a=1 b=1 c=0", "after k=1 a=1 b=1 c=0", "before k=1 a=3 b=2 c=0",
        "after k=1 a=3 b=2 c=0");
  }

  @Test
  void laterClausesReadTheFinalValues() {
    try (final ResultSet rs = database.command("opencypher",
        "MATCH (n:T) SET n.a = 8, n.b = 9, n.c = 8 WITH n MATCH (m:T) WHERE m.a = 8 RETURN n.a AS a, n.b AS b, m.c AS c")) {
      final Result row = rs.next();
      assertThat(intOf(row, "a")).isEqualTo(8);
      assertThat(intOf(row, "b")).isEqualTo(9);
      assertThat(intOf(row, "c")).isEqualTo(8);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void labelWriteInTheSameClauseKeepsEveryItem() {
    try (final ResultSet rs = database.command("opencypher", "MATCH (n:T) SET n.a = 9, n:Extra, n.b = 9 RETURN n")) {
      final Vertex v = rs.next().<Vertex>getProperty("n");
      assertThat(v.getType().instanceOf("T")).isTrue();
      assertThat(v.getType().instanceOf("Extra")).isTrue();
      assertThat(v.getLong("a")).isEqualTo(9L);
      assertThat(v.getLong("b")).isEqualTo(9L);
    }
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Extra) RETURN n.a AS a, n.b AS b, n.c AS c")) {
      final Result row = rs.next();
      assertThat(intOf(row, "a")).isEqualTo(9);
      assertThat(intOf(row, "b")).isEqualTo(9);
      assertThat(intOf(row, "c")).isEqualTo(0);
    }
  }

  @Test
  void labelWriteOnAnotherRecordDoesNotSaveTheFirstOneTwice() {
    insert("INSERT INTO T SET k = 2, a = 0, b = 0, c = 0");

    database.command("opencypher", "MATCH (x:T {k: 1}), (y:T {k: 2}) SET x.a = 1, y:Extra, x.b = 3").close();

    assertThat(audit()).containsExactly("before k=1 a=1 b=3 c=0", "after k=1 a=1 b=3 c=0");
  }

  @Test
  void labelItemThatAddsNoLabelDoesNotSaveTwice() {
    database.command("opencypher", "MATCH (n:T) SET n.a = 1, n:T, n.b = 3").close();

    assertThat(audit()).containsExactly("before k=1 a=1 b=3 c=0", "after k=1 a=1 b=3 c=0");
  }

  @Test
  void labelWriteOnTheWrittenVertexFiresNoUpdateOnAHalfAppliedRecord() {
    database.command("opencypher", "MATCH (n:T) SET n.a = 9, n:Extra, n.b = 9").close();

    // The vertex the label write moves is deleted, so it is never saved half-applied (a=9 with b still 0)
    assertThat(audit()).doesNotContain("before k=1 a=9 b=0 c=0", "after k=1 a=9 b=0 c=0");
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Extra) RETURN n.a AS a, n.b AS b")) {
      final Result row = rs.next();
      assertThat(intOf(row, "a")).isEqualTo(9);
      assertThat(intOf(row, "b")).isEqualTo(9);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  @Test
  void labelWriteOnANeighbourKeepsTheWrittenVertexAndItsEdge() {
    insert("INSERT INTO T SET k = 2, a = 0, b = 0, c = 0");
    database.command("sql", "CREATE EDGE TYPE E");
    database.transaction(() -> database.command("opencypher", "MATCH (x:T {k: 1}), (y:T {k: 2}) CREATE (x)-[:E {w: 0}]->(y)").close());

    // The move of y re-creates the edge from x, so x and the edge carry what the clause wrote before the move
    database.command("opencypher", "MATCH (x:T {k: 1})-[r:E]->(y:T {k: 2}) SET x.a = 1, r.w = 5, y:Extra, x.b = 3").close();

    try (final ResultSet rs = database.query("opencypher",
        "MATCH (x:T {k: 1})-[r:E]->(y:Extra) RETURN x.a AS a, x.b AS b, r.w AS w, y.k AS k")) {
      final Result row = rs.next();
      assertThat(intOf(row, "a")).isEqualTo(1);
      assertThat(intOf(row, "b")).isEqualTo(3);
      assertThat(intOf(row, "w")).isEqualTo(5);
      assertThat(intOf(row, "k")).isEqualTo(2);
      assertThat(rs.hasNext()).isFalse();
    }
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS n FROM E")) {
      assertThat(intOf(rs.next(), "n")).isEqualTo(1);
    }
    // The move rewrites the edge list of x, which is a save of x of its own: x cannot be saved only once here, but the last
    // UPDATE its triggers see is the final state of the clause
    final List<String> audit = audit();
    assertThat(audit).isNotEmpty();
    assertThat(audit.get(audit.size() - 2)).isEqualTo("before k=1 a=1 b=3 c=0");
    assertThat(audit.get(audit.size() - 1)).isEqualTo("after k=1 a=1 b=3 c=0");
  }

  @Test
  void expressionTargetWritesOnTheUnsavedCopyOfAnEarlierItem() {
    insert("INSERT INTO T SET k = 2, a = 0, b = 0, c = 0");
    database.command("sql", "CREATE EDGE TYPE E");
    database.transaction(() -> database.command("opencypher", "MATCH (x:T {k: 1}), (y:T {k: 2}) CREATE (x)-[:E]->(y)").close());

    // startNode(r) loads its own instance of n: the write lands on the copy n.a = 1 left unsaved, so neither item is lost
    database.command("opencypher", "MATCH (n:T {k: 1})-[r:E]->() SET n.a = 1, (CASE WHEN true THEN startNode(r) END).b = 2").close();

    assertThat(audit()).containsExactly("before k=1 a=1 b=2 c=0", "after k=1 a=1 b=2 c=0");
    try (final ResultSet rs = database.query("sql", "SELECT a, b FROM T WHERE k = 1")) {
      final Result row = rs.next();
      assertThat(intOf(row, "a")).isEqualTo(1);
      assertThat(intOf(row, "b")).isEqualTo(2);
    }
  }

  /**
   * Issue #13722: a map item starts a new group of the clause (#12832) that reads what the earlier group wrote, and the record
   * is still saved once, after the last group.
   */
  @Test
  void laterGroupReadsTheUnsavedWriteOfAnEarlierGroupAndSavesOnce() {
    database.command("opencypher", "MATCH (n:T) SET n.a = 5, n += {b: n.a}, n.c = n.b").close();

    assertThat(audit()).containsExactly("before k=1 a=5 b=5 c=5", "after k=1 a=5 b=5 c=5");
  }

  /** Issue #13722: items on two variables interleave into four groups, each record is saved once with its final state. */
  @Test
  void interleavedVariablesReadEachOtherAndSaveEachOnce() {
    insert("INSERT INTO T SET k = 2, a = 0, b = 0, c = 0");

    database.command("opencypher", "MATCH (x:T {k: 1}), (y:T {k: 2}) SET x.a = 4, y.a = x.a, x.b = y.a + 1, y.c = x.b").close();

    assertThat(audit()).containsExactlyInAnyOrder("before k=1 a=4 b=5 c=0", "after k=1 a=4 b=5 c=0", "before k=2 a=4 b=0 c=5",
        "after k=2 a=4 b=0 c=5");
  }

  /** Issue #13722: a property item after a label item lands on the moved vertex and reads the write before the move. */
  @Test
  void propertyAfterLabelMoveReadsTheEarlierWrite() {
    database.command("opencypher", "MATCH (n:T) SET n.b = 7, n:Extra, n.c = n.b").close();

    // The moved vertex is a T too: its one UPDATE is the final state, never the half-applied b=7 c=0
    assertThat(audit()).containsExactly("before k=1 a=0 b=7 c=7", "after k=1 a=0 b=7 c=7");
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Extra) RETURN n.a AS a, n.b AS b, n.c AS c")) {
      final Result row = rs.next();
      assertThat(intOf(row, "a")).isEqualTo(0);
      assertThat(intOf(row, "b")).isEqualTo(7);
      assertThat(intOf(row, "c")).isEqualTo(7);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /**
   * Issue #13722: a later group refused after an earlier group wrote leaves nothing saved and nothing queued: the statement
   * fails, and the next statement saves only its own write.
   */
  @Test
  void refusedLaterGroupSavesNothing() {
    assertThatThrownBy(() -> database.command("opencypher", "MATCH (n:T) SET n.a = 1, n += {b: {nested: 1}}").close())
        .isInstanceOf(RuntimeException.class);

    assertThat(audit()).isEmpty();
    database.command("opencypher", "MATCH (n:T) SET n.c = 2").close();
    assertThat(audit()).containsExactly("before k=1 a=0 b=0 c=2", "after k=1 a=0 b=0 c=2");
  }

  @Test
  void maxConstraintStillRefusesTheClause() {
    database.command("sql", "CREATE VERTEX TYPE M");
    database.command("sql", "CREATE PROPERTY M.a INTEGER (max 100)");
    insert("INSERT INTO M SET a = 1, b = 1");

    assertThatThrownBy(() -> database.command("opencypher", "MATCH (n:M) SET n.b = 2, n.a = 1000").close())
        .hasRootCauseInstanceOf(ValidationException.class);

    try (final ResultSet rs = database.query("sql", "SELECT a, b FROM M")) {
      final Result row = rs.next();
      assertThat(intOf(row, "a")).isEqualTo(1);
      assertThat(intOf(row, "b")).isEqualTo(1);
    }
  }

  @Test
  void readonlyPropertyStillRefusesTheClause() {
    database.command("sql", "CREATE VERTEX TYPE R");
    database.command("sql", "CREATE PROPERTY R.code STRING (readonly true)");
    insert("INSERT INTO R SET code = 'A', x = 0");

    assertThatThrownBy(() -> database.command("opencypher", "MATCH (n:R) SET n.x = 1, n.code = 'B'").close())
        .hasRootCauseInstanceOf(ValidationException.class);

    try (final ResultSet rs = database.query("sql", "SELECT code, x FROM R")) {
      final Result row = rs.next();
      assertThat(row.<String>getProperty("code")).isEqualTo("A");
      assertThat(intOf(row, "x")).isEqualTo(0);
    }
  }

  private static int intOf(final Result row, final String property) {
    return ((Number) row.getProperty(property)).intValue();
  }

  private void insert(final String sql) {
    database.transaction(() -> database.command("sql", sql).close());
  }

  private List<String> audit() {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT FROM Audit ORDER BY @rid")) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        rows.add(r.getProperty("phase") + " k=" + r.getProperty("k") + " a=" + r.getProperty("a") + " b=" + r.getProperty("b")
            + " c=" + r.getProperty("c"));
      }
    }
    return rows;
  }
}
