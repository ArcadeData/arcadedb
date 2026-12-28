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
import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.function.java.JavaClassFunctionLibraryDefinition;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16158: a write whose WHERE reads a second record failed with a conflict that named a concurrent transaction, when only an
 * earlier row of the same statement had written that second record. What the statement writes never unselects a row it matched,
 * and what a concurrent transaction commits still does.
 * <p>
 * Every statement starts from {@code n3}, the second node, and expands to {@code n1}, which is the second node itself first, so the
 * first row writes the record the predicate of the second row reads, and the target of the second row was never loaded.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
@Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
class CypherOwnWritesKeepRowsSelectedTest extends TestHelper {
  private static final String MATCH = "MATCH (n1:A|B)-[r2:T]->(n3:A) WHERE id(n1) = id(n1) AND n3.id > 1 OR n3.v = 1 ";

  // Reads both records in one condition, the second node's row first, and lets a concurrent commit in once the first node was read
  private static final String BARRIER   = "WITH n1, n3 ORDER BY n1.id DESC ";
  private static final String CONTENDED =
      "MATCH (n1:A)-[:T]->(n3:A) WHERE n1.id * 0 + n3.v = 1 AND race16158.interleave(n1) " + BARRIER;

  @Override
  protected void beginTest() {
    database.command("sqlscript", "CREATE VERTEX TYPE A; CREATE VERTEX TYPE B; CREATE EDGE TYPE T; CREATE VERTEX TYPE X;"
        + "CREATE VERTEX TYPE O; CREATE PROPERTY X.id INTEGER; CREATE INDEX ON X (id) UNIQUE").close();
    database.transaction(() -> {
      final MutableVertex first = database.newVertex("A").set("id", 0, "v", 0).save();
      database.newVertex("B").set("id", 0, "v", 0).save();
      final MutableVertex second = database.newVertex("A").set("id", 1, "v", 1).save();
      first.newEdge("T", second).save();
      second.newEdge("T", second).save();
    });
    try {
      database.getSchema().registerFunctionLibrary(new JavaClassFunctionLibraryDefinition("race16158", Race.class));
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  protected void endTest() {
    Race.PENDING.set(null);
    database.getSchema().unregisterFunctionLibrary("race16158");
  }

  // ---------------------------------------------------------------- the statement's own writes

  @Test
  void setOfTheReportedStatementWritesBothRows() {
    assertThat(rowsOf(MATCH + "SET n1.v = 7 RETURN count(*) AS n")).isEqualTo(2);
    assertValues(7, 7);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "SET n1 += {v: 7}",
      "SET n1 = {id: n1.id, v: 7}",
      "SET n1.v = 5, n1.w = 1, n1.v = 7",
      "SET n1.v = 5 SET n1.v = 7",
      "FOREACH (x IN [7] | SET n1.v = x)",
      "FOREACH (n IN [n1] | SET n.v = 7)",
      "CALL (n1) { SET n1.v = 7 }",
      "CALL (n1, n3) { SET n1.v = 7 }",
      "WITH n1 AS t, n3 AS o SET t.v = 7",
      "MERGE (m:M {id: 1}) ON CREATE SET n1.v = 7 ON MATCH SET n1.v = 7" })
  void everyShapeOfASetWritesBothRows(final String write) {
    assertThat(rowsOf(MATCH + write + " RETURN count(*) AS n")).isEqualTo(2);
    assertValues(7, 7);
  }

  @Test
  void aNestedWriteThatDoesNotSeeThePredicateDoesNotUnselectARow() {
    // The body writes n3, and the predicate it does not import is evaluated again by the SET after it
    assertThat(rowsOf(MATCH + "CALL (n3) { SET n3.v = 9 } SET n1.w = 7 RETURN count(*) AS n")).isEqualTo(2);
    assertThat(cypherValue("MATCH (n:A {w: 7}) RETURN count(n) AS value")).isEqualTo(2L);
  }

  /** The row was matched on what an earlier clause of the statement left in the second record. */
  @Test
  void theWriteOfAnEarlierClauseDoesNotUnselectARow() {
    assertThat(rowsOf("MATCH (n3:A {id: 1}) SET n3.v = 3 WITH n3 MATCH (n1:A)-[:T]->(n3) WHERE id(n1) = id(n1) AND n3.v = 3 "
        + "SET n1.v = 7 RETURN count(*) AS n")).isEqualTo(2);
    assertValues(7, 7);
  }

  @Test
  void setOfALabelAfterAPropertyWritesBothRows() {
    assertThat(rowsOf(MATCH + "SET n1.v = 7, n1:L RETURN count(*) AS n")).isEqualTo(2);
    assertThat(cypherValue("MATCH (n:A:L {v: 7}) RETURN count(n) AS value")).isEqualTo(2L);
  }

  @Test
  void setOfAPropertyAfterALabelWritesBothRows() {
    assertThat(rowsOf(MATCH + "SET n1:L, n1.v = 7 RETURN count(*) AS n")).isEqualTo(2);
    assertThat(cypherValue("MATCH (n:A:L {v: 7}) RETURN count(n) AS value")).isEqualTo(2L);
  }

  // ---------------------------------------------------------------- the same, with an unrelated concurrent commit on the target

  /**
   * The target of the second row was read, and another transaction commits a property no predicate reads to it before the write: the
   * predicates are evaluated again, on a second record the first row wrote.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      CONTENDED + "SET n1.v = 7",
      CONTENDED + "REMOVE n1.v",
      CONTENDED + "SET n1.v = 7, n1:L",
      CONTENDED + "SET n1:L, n1.v = 7",
      CONTENDED + "SET n1.v = 7 REMOVE n1.w",
      CONTENDED + "FOREACH (n IN [n1] | REMOVE n.v)",
      CONTENDED + "MERGE (m:A {id: n1.id}) ON MATCH SET m.v = 7",
      CONTENDED + "CALL (n1, n3) { SET n1.v = 7 }",
      CONTENDED + "CALL (n1) { SET n1.v = 7 } IN TRANSACTIONS OF 2 ROWS",
      "MATCH (n1:A) MATCH (n1)-[:T]->(n3:A {v: n1.id * 0 + 1}) WHERE race16158.interleave(n1) " + BARRIER + "SET n1.v = 7",
      "MATCH p = (n1:A)-[:T]->(n3:A) WITH n1, n3, p WHERE n1.id * 0 + last(nodes(p)).v = 1 AND race16158.interleave(n1) "
          + "WITH n1, n3, p ORDER BY n1.id DESC SET n1.v = 7",
      "MATCH (n1:A)-[:T]->(n3:A) WITH n1, n3, [n3] AS ns WHERE n1.id * 0 + head(ns).v = 1 AND race16158.interleave(n1) "
          + "WITH n1, n3, ns ORDER BY n1.id DESC SET n1.v = 7",
      "MATCH (n1:A)-[:T]->(n3:A) WITH n1, n3, [null, n3] AS ns WHERE n1.id * 0 + ns[1].v = 1 AND race16158.interleave(n1) "
          + "WITH n1, n3, ns ORDER BY n1.id DESC SET n1.v = 7",
      "MATCH (n1:A)-[:T]->(n3:A) WITH n1, n3, {o: n3} AS m WHERE n1.id * 0 + m.o.v = 1 AND race16158.interleave(n1) "
          + "WITH n1, n3, m ORDER BY n1.id DESC SET n1.v = 7" })
  void aRowWhoseTargetAConcurrentCommitChangedElsewhereStaysSelected(final String statement) {
    assertUnrelatedCommitIsBuiltUpon(statement);
    assertThat(cypherValue("MATCH (n:A) WHERE n.v = 1 OR n.v = 0 RETURN count(n) AS value")).isEqualTo(0L);
  }

  @Test
  void aRemovedLabelThePredicateReadsKeepsTheRow() {
    database.transaction(() -> database.command("opencypher", "MATCH (n:A) SET n:L").close());
    assertUnrelatedCommitIsBuiltUpon("MATCH (n1:A)-[:T]->(n3:A) WHERE n1.id = 0 AND n3:L OR n1.id = 1 AND n3:L WITH n1, n3 "
        + "WHERE race16158.interleave(n1) " + BARRIER + "REMOVE n1:L");
    assertThat(cypherValue("MATCH (n:L) RETURN count(n) AS value")).isEqualTo(0L);
  }

  @Test
  void aRelationshipTheStatementWroteKeepsTheRow() {
    database.transaction(() -> database.command("opencypher", "MATCH (:A {id: 1})-[r:T]->() SET r.v = 1").close());
    assertUnrelatedCommitIsBuiltUpon("MATCH (n1:A)-[:T]->(n3:A) MATCH (n3)-[r:T]->(n3) WHERE n1.id * 0 + r.v = 1 AND race16158.interleave(n1) "
        + "WITH n1, r ORDER BY n1.id DESC SET n1.v = 7, r.v = 7");
    assertValues(7, 7);
  }

  /** The predicate is the pattern of a MERGE, whose own actions, or the clauses after it, write the record it reads. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (o:O) MERGE (x:X {id: 0, n: o.max}) ON MATCH SET o.max = 0, o.z = race16158.interleave(x), x.claimed = true",
      "MATCH (o:O) MERGE (x:X {id: 0, n: o.max}) SET o.max = 0, o.z = race16158.interleave(x) SET x.claimed = true",
      "MATCH (o:O) FOREACH (i IN [1] | MERGE (x:X {id: 0, n: o.max}) SET o.max = 0, o.z = race16158.interleave(x) SET x.claimed = true)",
      "MATCH (o:O) CALL (o) { MERGE (x:X {id: 0, n: o.max}) SET o.max = 0, o.z = race16158.interleave(x) SET x.claimed = true }" })
  void aRowAMergeMatchedStaysSelected(final String statement) {
    database.transaction(() -> database.command("opencypher", "CREATE (:X {id: 0, n: 10}), (:O {max: 10})").close());
    assertThat(runWithConcurrentCommit("UPDATE X SET note = 'kept' WHERE id = 0", statement)).isTrue();
    assertThat(cypherValue("MATCH (x:X {claimed: true, note: 'kept'}) RETURN count(x) AS value")).isEqualTo(1L);
  }

  /** Every run of the body matches on what the run before it wrote, and writes it again: each one still selects its row. */
  @Test
  void aBodyThatRunsAgainMatchesOnWhatItsEarlierRunsWrote() {
    createGuarded();
    database.transaction(() -> database.command("opencypher", "MATCH (o:O) UNWIND range(1, 200) AS i "
        + "CALL (o) { MATCH (x:X {id: 0}) WHERE x.n < o.max SET o.max = o.max + 1, x.n = x.n + 1 }").close());
    assertThat(cypherValue("MATCH (o:O) RETURN o.max AS value")).isEqualTo(210L);
    assertThat(cypherValue("MATCH (x:X {id: 0}) RETURN x.n AS value")).isEqualTo(201L);
  }

  /** The label write gives the relationship a new identity, after the statement wrote it. */
  @Test
  void aRelationshipALabelWriteCreatedAgainKeepsTheRow() {
    database.transaction(
        () -> database.command("opencypher", "CREATE (:X {id: 0}), (:X {id: 1}), (o:O)-[:T {v: 1}]->(o)").close());
    assertThat(runWithConcurrentCommit("UPDATE X SET note = 'kept' WHERE id = 0",
        "MATCH (o:O)-[r:T]->(o), (x:X) WHERE x.id * 0 + r.v = 1 AND race16158.interleave(x) WITH o, r, x ORDER BY x.id DESC "
            + "SET r.v = 7, o:L, x.claimed = true")).isTrue();
    assertThat(cypherValue("MATCH (x:X {claimed: true}) RETURN count(x) AS value")).isEqualTo(2L);
  }

  @Test
  void anExternalValueTheStatementWroteKeepsTheRow() {
    database.command("sqlscript", "CREATE VERTEX TYPE E1; CREATE PROPERTY E1.big STRING (EXTERNAL true)").close();
    database.transaction(() -> database.command("opencypher", "CREATE (:X {id: 0}), (:X {id: 1}), (:E1 {big: 'before'})").close());
    arm("UPDATE X SET note = 'kept' WHERE id = 0");
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    try {
      database.command("opencypher", "MATCH (o:E1) SET o.big = 'matched'").close();
      assertThat(isRefused("MATCH (o:E1), (x:X) WHERE x.id * 0 + size(o.big) = 7 AND race16158.interleave(x) WITH o, x ORDER BY x.id DESC "
          + "SET o.big = 'after the write', x.claimed = true")).isFalse();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(cypherValue("MATCH (x:X {claimed: true}) RETURN count(x) AS value")).isEqualTo(2L);
  }

  /** What an earlier statement of the transaction left in the second record is what the row was matched on, and not what was read. */
  @ParameterizedTest
  @ValueSource(strings = { "MATCH (n:A {id: 1}) SET n.v = 1", "MATCH (n:A {id: 1}) DETACH DELETE n "
      + "WITH count(*) AS c MATCH (f:A {id: 0}) CREATE (f)-[:T]->(b:A {id: 1, v: 1})-[:T]->(b)" })
  void whatTheTransactionWroteBeforeKeepsTheRow(final String earlier) {
    database.transaction(() -> database.command("sql", "UPDATE A SET v = 3 WHERE id = 1").close());
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    try {
      database.command("opencypher", earlier).close();
      assertThat(isRefused(MATCH + "SET n1.v = 7")).isFalse();
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertValues(7, 7);
  }

  // ---------------------------------------------------------------- the commits of other transactions

  /** The predicate reads two records, and none of them was written by the statement: the concurrent claim refuses the write. */
  @Test
  void aConcurrentClaimUnderAPredicateThatReadsTwoRecordsIsRefused() {
    createGuarded();
    assertThat(runWithConcurrentCommit("UPDATE X SET n = 50 WHERE id = 0",
        "MATCH (o:O), (x:X {id: 0}) WHERE x.n < o.max AND race16158.interleave(x) SET x.claimed = true")).isFalse();
    assertThat(cypherValue("MATCH (x:X {id: 0}) RETURN x.claimed AS value")).isNull();
  }

  /**
   * An earlier row raised the limit the predicate reads: the record another transaction changed is measured against the limit as it
   * was matched, or is refused as the current one refuses it.
   */
  @Test
  void aConcurrentClaimAfterTheStatementWroteTheOtherRecordIsRefused() {
    createGuarded();
    assertThat(runWithConcurrentCommit("UPDATE X SET n = 50 WHERE id = 1",
        "MATCH (o:O), (x:X) WHERE x.n < o.max WITH collect(x) AS xs, o, race16158.interleave(o) AS i UNWIND xs AS x "
            + "WITH o, x WHERE x.n < o.max SET o.max = 9, x.claimed = true")).isFalse();
    assertThat(cypherValue("MATCH (x:X {claimed: true}) RETURN count(x) AS value")).isEqualTo(0L);
  }

  /** The same after an earlier statement of the transaction wrote the other record. */
  @Test
  void aConcurrentClaimAfterAnEarlierStatementWroteTheOtherRecordIsRefused() {
    createGuarded();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    try {
      database.command("opencypher", "MATCH (o:O) SET o.max = 5").close();
      // 8 is under the limit the record was read with, and over the one the earlier statement of the transaction set
      arm("UPDATE X SET n = 8 WHERE id = 0");
      assertThat(isRefused("MATCH (o:O), (x:X {id: 0}) WHERE x.n < o.max AND race16158.interleave(x) SET x.claimed = true")).isTrue();
    } finally {
      database.rollback();
    }
  }

  /** The other record is held in a map only. */
  @Test
  void aConcurrentClaimAgainstALimitHeldInAMapIsRefused() {
    createGuarded();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    try {
      database.command("opencypher", "MATCH (o:O) SET o.max = 5").close();
      arm("UPDATE X SET n = 8 WHERE id = 0");
      assertThat(isRefused("MATCH (o:O), (x:X {id: 0}) WITH x, {o: o} AS m WHERE x.n < m.o.max AND race16158.interleave(x) "
          + "SET x.claimed = true")).isTrue();
    } finally {
      database.rollback();
    }
  }

  /**
   * A MATCH after a write of the statement selects its rows on that write: a commit that unselects them there is refused, although the
   * record held another value when the statement began.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:O), (b:O) WHERE a.max = b.max SET a.max = 5 WITH a MATCH (x:X {id: 0}) "
          + "WHERE x.n < a.max AND race16158.interleave(x) SET x.claimed = true",
      "MATCH (a:O), (b:O) WHERE a.max = b.max SET a.max = 5 WITH a CALL (a) { MATCH (x:X {id: 0}) "
          + "WHERE x.n < a.max AND race16158.interleave(x) SET x.claimed = true }",
      "UNWIND [1, 0] AS i MATCH (o:O) CALL (o, i) { MATCH (x:X {id: i}) WHERE x.n < o.max AND race16158.interleave(x) "
          + "SET o.max = 5, (CASE WHEN i = 0 THEN x END).claimed = true }" })
  void aConcurrentClaimAgainstWhatTheStatementWroteBeforeTheMatchIsRefused(final String statement) {
    createGuarded();
    assertThat(runWithConcurrentCommit("UPDATE X SET n = 8 WHERE id = 0", statement)).isFalse();
    assertThat(cypherValue("MATCH (x:X {claimed: true}) RETURN count(x) AS value")).isEqualTo(0L);
  }

  /** Each row of a MERGE is matched on what its actions wrote for the rows before, which is not what a later row was matched on. */
  @Test
  void aConcurrentClaimOfARowAMergeMatchedBeforeItsActionsWroteIsRefused() {
    database.transaction(() -> database.command("opencypher", "CREATE (:X {id: 0, n: 10}), (:X {id: 1, n: 20}), (:O {max: 10})").close());
    assertThat(runWithConcurrentCommit("UPDATE X SET n = 20 WHERE id = 0",
        "MATCH (o:O) UNWIND [0, 1] AS i MERGE (x:X {id: i, n: o.max}) ON MATCH SET o.max = 20 "
            + "WITH o, x, race16158.interleave(x) AS raced ORDER BY x.id SET o.max = 99 SET x.claimed = true")).isFalse();
    assertThat(cypherValue("MATCH (x:X) RETURN count(x) AS value")).isEqualTo(2L);
    assertThat(cypherValue("MATCH (x:X {claimed: true}) RETURN count(x) AS value")).isEqualTo(0L);
  }

  /** The second MATCH selects its rows on the first SET, and the second SET writes the record both read again. */
  @Test
  void aRowMatchedAfterAWriteOfTheStatementIsKeptThroughTheNextWrite() {
    // The target of the second row is on a page the first SET did not write, so the concurrent commit reaches it
    database.transaction(() -> database.command("opencypher", "MATCH (f:B), (s:A {id: 1}) CREATE (f)-[:T]->(s)").close());
    assertThat(runWithConcurrentCommit("UPDATE B SET note = 'kept'",
        "MATCH (a:A)-[:T]->(b:A {id: 1}) WHERE a.id * 0 + b.v = 1 WITH DISTINCT b SET b.v = 3 WITH b MATCH (n1:A|B)-[:T]->(b) "
            + "WHERE (n1:B OR n1.id = 1) AND n1.id * 0 + b.v = 3 AND race16158.interleave(n1) WITH n1, b ORDER BY n1.id DESC "
            + "SET n1.v = 7")).isTrue();
    assertThat(cypherValue("MATCH (n:A|B {v: 7}) RETURN count(n) AS value")).isEqualTo(2L);
    assertThat(cypherValue("MATCH (n:B) RETURN n.note AS value")).isEqualTo("kept");
  }

  /** A target found through its index and never loaded is still checked: the predicate on it alone decides. */
  @Test
  void aConcurrentClaimOfATargetFoundThroughItsIndexIsRefused() {
    createGuarded();
    assertThat(runWithConcurrentCommit("UPDATE X SET claimed = false WHERE id = 0",
        "MATCH (x:X {id: 0}), (o:O) WHERE x.claimed IS NULL AND race16158.interleave(x) SET o.max = 1, x.claimed = true")).isFalse();
    assertThat(cypherValue("MATCH (x:X {id: 0}) RETURN x.claimed AS value")).isEqualTo(false);
  }

  /** A commit that leaves the predicate true against what was matched is built upon, whatever the statement wrote meanwhile. */
  @Test
  void anUnrelatedConcurrentCommitIsBuiltUpon() {
    createGuarded();
    assertThat(runWithConcurrentCommit("UPDATE X SET note = 'kept'",
        "MATCH (o:O), (x:X) WHERE x.n < o.max AND race16158.interleave(x) WITH o, x ORDER BY x.id SET o.max = 0, x.claimed = true")).isTrue();
    assertThat(cypherValue("MATCH (x:X {claimed: true, note: 'kept'}) RETURN count(x) AS value")).isEqualTo(2L);
  }

  // ---------------------------------------------------------------- helpers

  /** Called while the statement matches its rows: runs the armed concurrent commit, once, for the node with id 0, and answers true. */
  public static class Race {
    static final AtomicReference<Runnable> PENDING = new AtomicReference<>();

    public static boolean interleave(final Object row) {
      if (row instanceof Document node && node.get("id") instanceof Number id && id.intValue() != 0)
        return true;
      final Runnable commit = PENDING.getAndSet(null);
      if (commit != null)
        commit.run();
      return true;
    }
  }

  private void createGuarded() {
    database.transaction(() -> database.command("opencypher", "CREATE (:X {id: 0, n: 1}), (:X {id: 1, n: 1}), (:O {max: 10})").close());
  }

  private void assertUnrelatedCommitIsBuiltUpon(final String statement) {
    final String commit = "UPDATE A SET note = 'kept' WHERE id = 0";
    if (statement.contains("IN TRANSACTIONS")) {
      arm(commit);
      assertThat(isRefused(statement)).isFalse();
    } else
      // in a transaction of the caller: a statement that runs in its own is retried, and the retry meets no concurrent commit
      assertThat(runWithConcurrentCommit(commit, statement)).isTrue();
    assertThat(cypherValue("MATCH (n:A {id: 0}) RETURN n.note AS value")).isEqualTo("kept");
  }

  private long rowsOf(final String statement) {
    final long[] rows = new long[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", statement, Map.of())) {
        rows[0] = rs.next().<Number>getProperty("n").longValue();
      }
    });
    return rows[0];
  }

  private void assertValues(final int first, final int second) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:A) RETURN n.id AS id, n.v AS v ORDER BY id")) {
      assertThat(rs.stream().map((final Result row) -> row.<Number>getProperty("v").intValue()).toList()).containsExactly(first, second);
    }
  }

  private Object cypherValue(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().getProperty("value");
    }
  }

  private void arm(final String concurrentCommand) {
    Race.PENDING.set(() -> {
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread concurrent = new Thread(() -> {
        try {
          database.transaction(() -> database.command("sql", concurrentCommand).close());
        } catch (final Throwable t) {
          failure.set(t);
        }
      });
      concurrent.start();
      try {
        concurrent.join();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      if (failure.get() != null)
        throw new AssertionError("the concurrent commit failed", failure.get());
    });
  }

  private boolean isRefused(final String statement) {
    try {
      database.command("opencypher", statement).close();
      return false;
    } catch (final RuntimeException e) {
      for (Throwable t = e; t != null; t = t.getCause())
        if (t instanceof ConcurrentModificationException)
          return true;
      throw e;
    } finally {
      assertThat(Race.PENDING.get()).as("the concurrent commit must have been interleaved").isNull();
    }
  }

  /** @return whether the statement was accepted; false when it was refused with a retryable conflict */
  private boolean runWithConcurrentCommit(final String concurrentCommand, final String statement) {
    arm(concurrentCommand);
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    boolean accepted = false;
    try {
      accepted = !isRefused(statement);
    } finally {
      if (accepted)
        database.commit();
      else
        database.rollback();
    }
    return accepted;
  }
}
