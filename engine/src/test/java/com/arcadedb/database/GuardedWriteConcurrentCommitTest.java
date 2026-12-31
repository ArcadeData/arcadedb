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
package com.arcadedb.database;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.function.java.JavaClassFunctionLibraryDefinition;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for a guarded write (a conditional UPDATE or DELETE, a SET, a REMOVE or a label write whose target a WHERE
 * or a MATCH selected) that a concurrent commit lands under between the read that selected the record and the write: the
 * predicates that selected it are evaluated again on the content the commit left, one claim wins and the other is refused
 * with a retryable conflict. Each nested class registers its own race function library.
 */
class GuardedWriteConcurrentCommitTest {
  /**
   * Issue #11818: a conditional update was not atomic. When another transaction committed a change to a record after the statement
   * evaluated its WHERE on it and before the statement wrote it, the statement wrote it anyway: {@code modify()} reloads the latest
   * committed content (and pins the page the commit is checked against), SQL UPDATE, openCypher SET and REMOVE build on it (issues
   * #5227, #8538, #8610), but the WHERE that selected the record was never evaluated again. Two concurrent
   * {@code UPDATE R SET claimed = :me WHERE k = :k AND claimed IS NULL} both claimed the record and both committed.
   * <p>
   * A conditional DELETE is covered by the refusal of issue #12472: a delete never reloads its record, so one of a record a
   * concurrent commit changed since it was read is a retryable conflict, and the retry evaluates the WHERE on the new state. The
   * delete cases here pin that for the shapes of this issue.
   * <p>
   * Each case runs the statement in a READ_COMMITTED transaction of the test thread; the function {@code race.interleave(row)},
   * called last in its WHERE, commits the concurrent claim from another thread, so the commit lands after the WHERE read the record
   * and before the write. The concurrent claim must survive: the statement writes nothing, or is refused with a retryable
   * conflict that a retry turns into "writes nothing".
   */
  @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  @Nested
  class ConditionalUpdateRace extends TestHelper {
    private static final String CONCURRENT_CLAIM = "UPDATE R SET claimed = 'A' WHERE k = 'r0' AND claimed IS NULL";
    private static final String SQL_CLAIM        = "UPDATE R SET claimed = :who WHERE k = :k AND claimed IS NULL";
    private static final String CYPHER_CLAIM     = "MATCH (r:R {k: $k}) WHERE r.claimed IS NULL SET r.claimed = $who RETURN r.k AS k";

    @Override
    protected void beginTest() {
      database.command("sqlscript", "CREATE VERTEX TYPE R; CREATE PROPERTY R.k STRING; CREATE INDEX ON R (k) UNIQUE; CREATE DOCUMENT TYPE D; "
          + "CREATE DOCUMENT TYPE DI; CREATE PROPERTY DI.k STRING; CREATE INDEX ON DI (k) UNIQUE; CREATE EDGE TYPE E");
      database.transaction(() -> {
        database.command("sql", "INSERT INTO R SET k = 'r0', n = 0, state = 'open'").close();
        database.command("sql", "INSERT INTO D SET k = 'd0', n = 0").close();
        database.command("sql", "INSERT INTO DI SET k = 'i0', n = 0").close();
      });
      try {
        database.getSchema().registerFunctionLibrary(new JavaClassFunctionLibraryDefinition("race", Race.class));
      } catch (final ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    protected void endTest() {
      Race.PENDING.set(null);
      database.getSchema().unregisterFunctionLibrary("race");
    }

    // Regression: #11818
    /**
     * The reported shape: the record is found through the unique index, and a vertex is reloaded by {@code modify()} every time.
     */
    @Test
    void sqlUpdateDoesNotClaimAVertexClaimedAfterItsWhere() {
      final AtomicLong updated = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> updated.set(countOf(database.command("sql",
          "UPDATE R SET claimed = :who WHERE k = :k AND claimed IS NULL AND `race.interleave`(@rid)", Map.of("k", "r0", "who", "B")))));

      assertThat(committed).isTrue();
      assertThat(updated.get()).as("the record no longer matches the WHERE").isZero();
      assertThat(valueOf("R", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    @Test
    void sqlUpdateDoesNotClaimAScannedVertexClaimedAfterItsWhere() {
      final AtomicLong updated = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> updated.set(countOf(database.command("sql",
          "UPDATE R SET claimed = :who WHERE n = 0 AND claimed IS NULL AND `race.interleave`(@rid)", Map.of("who", "B")))));

      assertThat(committed).isTrue();
      assertThat(updated.get()).isZero();
      assertThat(valueOf("R", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    /**
     * A document read by a scan is reloaded by {@code modify()} when its page moved on (issue #8312), so it lost the claim the same way.
     */
    @Test
    void sqlUpdateDoesNotClaimAScannedDocumentClaimedAfterItsWhere() {
      final AtomicLong updated = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit("UPDATE D SET claimed = 'A' WHERE k = 'd0' AND claimed IS NULL",
          () -> updated.set(countOf(database.command("sql",
              "UPDATE D SET claimed = :who WHERE k = :k AND claimed IS NULL AND `race.interleave`(@rid)", Map.of("k", "d0", "who", "B")))));

      assertThat(committed).isTrue();
      assertThat(updated.get()).isZero();
      assertThat(valueOf("D", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    /**
     * #8610 must survive the fix: a WHERE that still holds on the reloaded record lets the UPDATE build on the concurrent commit.
     */
    @Test
    void sqlUpdateWhoseWhereStillHoldsBuildsOnTheConcurrentCommit() {
      final AtomicLong updated = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", () -> updated.set(countOf(database.command(
          "sql", "UPDATE R SET n = n + 1 WHERE k = 'r0' AND claimed IS NULL AND `race.interleave`(@rid)"))));

      assertThat(committed).isTrue();
      assertThat(updated.get()).isEqualTo(1);
      assertThat(((Number) valueOf("R", "n")).intValue()).isEqualTo(6);
    }

    // Regression: #11818
    /**
     * An UPSERT that loses the record it found would neither update nor insert: it is refused with a retryable conflict instead.
     */
    @Test
    void sqlUpsertOfAVertexClaimedAfterItsWhereIsRefused() {
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("sql",
          "UPDATE R SET claimed = 'B' UPSERT WHERE k = 'r0' AND claimed IS NULL AND `race.interleave`(@rid)").close());

      assertThat(committed).isFalse();
      assertThat(valueOf("R", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    /**
     * The reported openCypher shape. A conflict is the only answer a SET can give once earlier clauses may have written for the row,
     * and the retry runs the statement against the new state (see {@link #retriedCypherClaimFindsTheRecordClaimed()}).
     */
    @Test
    void cypherSetDoesNotClaimAVertexClaimedAfterItsWhere() {
      final AtomicLong rows = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> rows.set(countRows(database.command("opencypher",
          "MATCH (r:R {k: $k}) WHERE r.claimed IS NULL AND race.interleave(r) SET r.claimed = $who RETURN r.k AS k",
          Map.of("k", "r0", "who", "B")))));

      if (committed)
        assertThat(rows.get()).isZero();
      assertThat(valueOf("R", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    /**
     * The job-queue claim: the WHERE is in front of a WITH that passes the variable on.
     */
    @Test
    void cypherSetAfterAWithDoesNotClaimAVertexClaimedAfterItsWhere() {
      final AtomicLong rows = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> rows.set(countRows(database.command("opencypher",
          "MATCH (j:R) WHERE j.claimed IS NULL AND race.interleave(j) WITH j LIMIT 1 SET j.claimed = $who RETURN j.k AS k",
          Map.of("who", "B")))));

      if (committed)
        assertThat(rows.get()).isZero();
      assertThat(valueOf("R", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    /**
     * The inline property map of the pattern selects the record as much as the WHERE does.
     */
    @Test
    void cypherSetDoesNotWriteAVertexWhoseInlinePropertiesChangedAfterTheMatch() {
      final AtomicLong rows = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit("UPDATE R SET state = 'closed' WHERE k = 'r0'", () -> rows.set(countRows(
          database.command("opencypher", "MATCH (r:R {k: 'r0', state: 'open'}) WHERE race.interleave(r) SET r.claimed = 'B' RETURN r.k",
              Map.of()))));

      if (committed)
        assertThat(rows.get()).isZero();
      assertThat(valueOf("R", "claimed")).isNull();
      assertThat(valueOf("R", "state")).isEqualTo("closed");
    }

    // Regression: #11818
    /**
     * #5227 and #8538 must survive the fix: a SET whose predicates still hold on the reloaded record builds on the concurrent commit.
     */
    @Test
    void cypherSetWhosePredicatesStillHoldBuildsOnTheConcurrentCommit() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race.interleave(r) SET r.n = r.n + 1", Map.of()).close());

      assertThat(committed).isTrue();
      assertThat(((Number) valueOf("R", "n")).intValue()).isEqualTo(6);
    }

    // Regression: #11818
    /**
     * An inline property map selects the target through its values too: {@code b} was matched on the {@code n} of {@code r} as read,
     * and a concurrent commit changed it, so {@code b} no longer selects {@code r} although the map belongs to {@code b}. The WITH
     * runs the concurrent commit once both are bound.
     */
    @Test
    void cypherSetDoesNotWriteAVertexThatAnInlineMapOfAnotherVariableNoLongerMatches() {
      database.transaction(() -> database.command("sql", "INSERT INTO R SET k = 'b0', m = 0").close());
      final AtomicLong rows = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 7 WHERE k = 'r0'", () -> rows.set(countRows(database.command(
          "opencypher", "MATCH (r:R {k: 'r0'}) MATCH (b:R {m: r.n}) WITH r, b WHERE race.interleave(b) SET r.claimed = 'B' RETURN r.k",
          Map.of()))));

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(rows.get()).isEqualTo(-1);
      try (final ResultSet rs = database.query("sql", "SELECT claimed, n FROM R WHERE k = 'r0'")) {
        final Result record = rs.next();
        assertThat(record.<String>getProperty("claimed")).isNull();
        assertThat(((Number) record.getProperty("n")).intValue()).isEqualTo(7);
      }
    }

    // Regression: #11818
    /**
     * A WITH that drops a variable an inline map value reads drops the map: it can no longer be evaluated against the row, and
     * evaluating it with the variable missing refused a write whose predicates all still held.
     */
    @Test
    void cypherSetAfterAWithThatDropsAnInlineMapValueBuildsOnTheConcurrentCommit() {
      final AtomicLong rows = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit("UPDATE R SET state = 'closed' WHERE k = 'r0'", () -> rows.set(countRows(
          database.command("opencypher", "WITH 0 AS v MATCH (r:R {n: v}) WHERE race.interleave(r) WITH r SET r.claimed = 'B' RETURN r.k",
              Map.of()))));

      assertThat(committed).isTrue();
      assertThat(rows.get()).isEqualTo(1);
      assertThat(valueOf("R", "claimed")).isEqualTo("B");
      assertThat(valueOf("R", "state")).isEqualTo("closed");
    }

    // Regression: #11818
    /**
     * A WITH drops only the entries of an inline map that read a variable it drops: {@code state: 'open'} still selects {@code r}.
     */
    @Test
    void cypherSetAfterAWithThatDropsOneInlineMapValueStillChecksTheOtherEntries() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET state = 'closed' WHERE k = 'r0'", () -> database.command(
          "opencypher", "WITH 0 AS v MATCH (r:R {state: 'open', n: v}) WHERE race.interleave(r) WITH r SET r.claimed = 'B'", Map.of())
          .close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(valueOf("R", "claimed")).isNull();
    }

    // Regression: #11818
    /**
     * The names a reduce() or a list comprehension binds are no variables of the row, so a WITH does not drop an inline map that reads
     * them.
     */
    @Test
    void cypherSetAfterAWithChecksAnInlineMapValueThatBindsLocalNames() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 7 WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {n: reduce(s = 0, x IN [y IN [0] | y] | s + x)}) WHERE race.interleave(r) WITH r SET r.claimed = 'B'", Map.of())
          .close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(valueOf("R", "claimed")).isNull();
    }

    // Regression: #11818
    /** The same names bound inside an expression the collector does not model arm by arm (a CASE), which a WITH must not drop either. */
    @Test
    void cypherSetAfterAWithChecksAnInlineMapValueThatBindsLocalNamesInsideACase() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 7 WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {n: CASE WHEN true THEN reduce(s = 0, x IN [0] | s + x) ELSE 0 END}) WHERE race.interleave(r) WITH r "
              + "SET r.claimed = 'B'", Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(valueOf("R", "claimed")).isNull();
    }

    // Regression: #11818
    /**
     * A REMOVE builds on a concurrent commit as a SET does, so its predicates are checked the same way: releasing a lease the MATCH
     * found held by B must not release the lease A took over in between.
     */
    @Test
    void cypherRemoveDoesNotReleaseALeaseTakenOverAfterItsWhere() {
      database.transaction(() -> database.command("sql", "UPDATE R SET owner = 'B' WHERE k = 'r0'").close());
      runWithConcurrentCommit("UPDATE R SET owner = 'A' WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.owner = 'B' AND race.interleave(r) REMOVE r.owner", Map.of()).close());

      assertThat(valueOf("R", "owner")).isEqualTo("A");
    }

    // Regression: #11818
    @Test
    void cypherRemoveWhosePredicatesStillHoldCommitsOverTheConcurrentCommit() {
      database.transaction(() -> database.command("sql", "UPDATE R SET owner = 'B' WHERE k = 'r0'").close());
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.owner = 'B' AND race.interleave(r) REMOVE r.owner", Map.of()).close());

      assertThat(committed).isTrue();
      assertThat(valueOf("R", "owner")).isNull();
      assertThat(((Number) valueOf("R", "n")).intValue()).isEqualTo(5);
    }

    // Regression: #11818
    /**
     * A DELETE does not build on a concurrent commit as an UPDATE does: the delete of a record changed since its WHERE read it is
     * refused with a retryable conflict (issue #12472), and the claimed record stays. The retry evaluates the WHERE on the new state
     * (see {@link #retriedSqlDeleteFindsTheRecordClaimed()}).
     */
    @Test
    void sqlDeleteDoesNotDeleteAVertexClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("sql",
          "DELETE FROM R WHERE k = :k AND claimed IS NULL AND `race.interleave`(@rid)", Map.of("k", "r0")).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("R")).isEqualTo(1);
      assertThat(valueOf("R", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    /** The conflict is retryable: the retry the auto-commit path runs finds the record claimed and deletes nothing. */
    @Test
    void retriedSqlDeleteFindsTheRecordClaimed() {
      final AtomicReference<Throwable> concurrentFailure = armConcurrentCommit(CONCURRENT_CLAIM);
      final AtomicInteger attempts = new AtomicInteger();
      final AtomicLong deleted = new AtomicLong(-1);
      database.transaction(() -> {
        attempts.incrementAndGet();
        deleted.set(countOf(database.command("sql", "DELETE FROM R WHERE k = :k AND claimed IS NULL AND `race.interleave`(@rid)",
            Map.of("k", "r0"))));
      }, false, 3);

      assertThat(Race.PENDING.get()).isNull();
      assertThat(concurrentFailure.get()).isNull();
      assertThat(attempts.get()).isEqualTo(2);
      assertThat(deleted.get()).isZero();
      assertThat(recordsOf("R")).isEqualTo(1);
      assertThat(valueOf("R", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    @Test
    void sqlDeleteDoesNotDeleteAScannedDocumentClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit("UPDATE D SET claimed = 'A' WHERE k = 'd0' AND claimed IS NULL",
          () -> database.command("sql", "DELETE FROM D WHERE k = :k AND claimed IS NULL AND `race.interleave`(@rid)", Map.of("k", "d0"))
              .close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("D")).isEqualTo(1);
      assertThat(valueOf("D", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    /** And for a document found through an index. */
    @Test
    void sqlDeleteDoesNotDeleteAnIndexedDocumentClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit("UPDATE DI SET claimed = 'A' WHERE k = 'i0' AND claimed IS NULL",
          () -> database.command("sql", "DELETE FROM DI WHERE k = :k AND claimed IS NULL AND `race.interleave`(@rid)", Map.of("k", "i0"))
              .close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("DI")).isEqualTo(1);
      assertThat(valueOf("DI", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    /**
     * A WHERE that still holds on the changed record is a conflict all the same: the delete holds the content it read, and deleting
     * with it left the index entry of the key committed in between pointing to the deleted record. The retry deletes the record as it
     * is now, with every index entry of it.
     */
    @Test
    void sqlDeleteWhoseWhereStillHoldsIsRetriedAndRemovesTheIndexEntriesOfTheCurrentContent() {
      final boolean committed = runWithConcurrentCommit("UPDATE DI SET k = 'i9' WHERE k = 'i0'", () -> database.command("sql",
          "DELETE FROM DI WHERE n = 0 AND `race.interleave`(@rid)").close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("DI")).isEqualTo(1);
      assertIndexHolds("DI[k]", "i9");

      database.transaction(() -> database.command("sql", "DELETE FROM DI WHERE n = 0").close());
      assertThat(recordsOf("DI")).isZero();
      assertIndexHolds("DI[k]");
    }

    // Regression: #11818
    /**
     * A delete with no condition of a record whose indexed key a concurrent commit changed after it was read: an openCypher DETACH
     * DELETE with no predicate removed the index entry of the key it read and left the entry of the key committed in between pointing
     * to the deleted vertex (127 of 300 rounds over HTTP). It is refused with a retryable conflict, which leaves the index whole; the
     * retry deletes the record and every entry of it.
     */
    @Test
    void cypherDeleteWithNoPredicateOfAVertexChangedAfterItsReadIsARetryableConflict() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET k = 'r9' WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R) WITH r, race.interleave(r) AS raced DETACH DELETE r", Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("R")).isEqualTo(1);
      assertIndexHolds("R[k]", "r9");

      database.transaction(() -> database.command("opencypher", "MATCH (r:R) DETACH DELETE r").close());
      assertThat(recordsOf("R")).isZero();
      assertIndexHolds("R[k]");
    }

    // Regression: #11818
    /** And for Record.delete() of a record the transaction read before the concurrent commit. */
    @Test
    void recordDeleteOfADocumentChangedAfterItsReadIsARetryableConflict() {
      final boolean committed = runWithConcurrentCommit("UPDATE DI SET k = 'i9' WHERE k = 'i0'", () -> {
        final Document read = database.query("sql", "SELECT FROM DI WHERE k = 'i0'").next().getElement().orElseThrow();
        Race.interleave(read);
        read.delete();
      });

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("DI")).isEqualTo(1);
      assertIndexHolds("DI[k]", "i9");
    }

    // Regression: #11818
    /** And for the delete of the mutable copy modify() made before the concurrent commit, whether its properties were read or not. */
    @Test
    void deleteOfAModifiedDocumentChangedAfterItsReadIsARetryableConflict() {
      final boolean committed = runWithConcurrentCommit("UPDATE DI SET k = 'i9' WHERE k = 'i0'", () -> {
        final MutableDocument modified = database.query("sql", "SELECT FROM DI WHERE k = 'i0'").next().getElement().orElseThrow().modify();
        Race.interleave(modified);
        modified.delete();
      });

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("DI")).isEqualTo(1);
      assertIndexHolds("DI[k]", "i9");
    }

    // Regression: #11818
    @Test
    void deleteOfAModifiedDocumentWhosePropertiesWereReadAndChangedAfterItsReadIsARetryableConflict() {
      final boolean committed = runWithConcurrentCommit("UPDATE DI SET k = 'i9' WHERE k = 'i0'", () -> {
        final MutableDocument modified = database.query("sql", "SELECT FROM DI WHERE k = 'i0'").next().getElement().orElseThrow().modify();
        assertThat(modified.getInteger("n")).isZero();
        Race.interleave(modified);
        modified.delete();
      });

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("DI")).isEqualTo(1);
      assertIndexHolds("DI[k]", "i9");
    }

    // Regression: #11818
    /** A reload() of the mutable copy reads the content committed in between, which is what its delete then removes: it goes on. */
    @Test
    void deleteOfAModifiedDocumentReloadedAfterAConcurrentCommitGoesOn() {
      final boolean committed = runWithConcurrentCommit("UPDATE DI SET k = 'i9' WHERE k = 'i0'", () -> {
        final MutableDocument modified = database.query("sql", "SELECT FROM DI WHERE k = 'i0'").next().getElement().orElseThrow().modify();
        Race.interleave(modified);
        modified.reload();
        assertThat(modified.getString("k")).isEqualTo("i9");
        modified.delete();
      });

      assertThat(committed).isTrue();
      assertThat(recordsOf("DI")).isZero();
      assertIndexHolds("DI[k]");
    }

    // Regression: #11818
    /**
     * A mutable copy saved by an earlier transaction and deleted by a later one is checked against the content it wrote: a commit in
     * between changed the key, so deleting with the index entries of the saved content would leave the new key's entry behind.
     */
    @Test
    void deleteOfAModifiedDocumentSavedByAnEarlierTransactionAndChangedSinceIsARetryableConflict() {
      final AtomicReference<MutableDocument> saved = new AtomicReference<>();
      database.transaction(() -> saved.set(
          database.query("sql", "SELECT FROM DI WHERE k = 'i0'").next().getElement().orElseThrow().modify().set("n", 1).save()));
      final boolean committed = runWithConcurrentCommit("UPDATE DI SET k = 'i9' WHERE k = 'i0'", () -> {
        Race.interleave(saved.get());
        saved.get().delete();
      });

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("DI")).isEqualTo(1);
      assertIndexHolds("DI[k]", "i9");
    }

    // Regression: #11818
    /** And deleted unchanged by a later transaction, it is deleted with every index entry of it. */
    @Test
    void deleteOfAModifiedDocumentSavedByAnEarlierTransactionGoesOn() {
      final AtomicReference<MutableDocument> saved = new AtomicReference<>();
      database.transaction(() -> saved.set(
          database.query("sql", "SELECT FROM DI WHERE k = 'i0'").next().getElement().orElseThrow().modify().set("k", "i1").save()));
      database.transaction(() -> saved.get().delete());

      assertThat(recordsOf("DI")).isZero();
      assertIndexHolds("DI[k]");
    }

    // Regression: #11818
    /**
     * A vertex whose edge lists a commit changed after its read is refused with a retryable conflict (issue #12472), as any other
     * record a concurrent commit changed: the edge committed in between stays, and so does the vertex, for the retry to delete.
     */
    @Test
    void deleteOfAVertexWhoseEdgesChangedAfterItsReadIsARetryableConflict() {
      database.transaction(() -> database.command("sql", "INSERT INTO R SET k = 'other'").close());
      final boolean committed = runWithConcurrentCommit(
          "CREATE EDGE E FROM (SELECT FROM R WHERE k = 'other') TO (SELECT FROM R WHERE k = 'r0')", () -> {
            final Document read = database.query("sql", "SELECT FROM R WHERE k = 'r0'").next().getElement().orElseThrow();
            Race.interleave(read);
            read.delete();
          });

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("R")).isEqualTo(2);
      assertThat(recordsOf("E")).as("the edge committed in between stays").isEqualTo(1);
      assertIndexHolds("R[k]", "other", "r0");
    }

    private void assertIndexHolds(final String index, final String... keys) {
      final List<String> found = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT key FROM index:`" + index + "`")) {
        while (rs.hasNext())
          found.add(String.valueOf(((Object[]) rs.next().getProperty("key"))[0]));
      }
      assertThat(found).as("entries of %s", index).containsExactlyInAnyOrder(keys);
    }

    // Regression: #11818
    /** The openCypher DELETE shapes of the issue: the claimed vertex stays, whether or not the statement is refused with the conflict. */
    @Test
    void cypherDeleteDoesNotDeleteAVertexClaimedAfterItsWhere() {
      runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race.interleave(r) DELETE r", Map.of()).close());

      assertThat(recordsOf("R")).isEqualTo(1);
      assertThat(valueOf("R", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    @Test
    void cypherDetachDeleteDoesNotDeleteAVertexClaimedAfterItsWhere() {
      database.transaction(() -> database.command("opencypher", "MATCH (r:R {k: 'r0'}) CREATE (r)-[:E]->(:R {k: 'r1'})").close());
      runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race.interleave(r) DETACH DELETE r", Map.of()).close());

      assertThat(recordsOf("R")).isEqualTo(2);
      assertThat(recordsOf("E")).isEqualTo(1);
      try (final ResultSet rs = database.query("sql", "SELECT claimed FROM R WHERE k = 'r0'")) {
        assertThat(rs.next().<String>getProperty("claimed")).isEqualTo("A");
      }
    }

    // Regression: #11818
    /** A DELETE whose predicates still hold on the changed record is refused too (issue #12472), and its retry deletes the record. */
    @Test
    void cypherDeleteWhosePredicatesStillHoldIsRetriedAndDeletes() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race.interleave(r) DELETE r", Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("R")).isEqualTo(1);

      database.transaction(() -> database.command("opencypher", "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL DELETE r").close());
      assertThat(recordsOf("R")).isZero();
    }

    // Regression: #11818
    /**
     * A DELETE whose predicates read another variable than its target must not delete what a concurrent commit put at the target's
     * RID: nothing of the statement selected that record. The target is refused as changed since its read, never reloaded.
     */
    @Test
    void cypherDeleteOfAnEdgeChangedAfterItsReadUnderAPredicateOnItsVertexIsARetryableConflict() {
      database.transaction(() -> database.command("opencypher", "MATCH (r:R {k: 'r0'}) CREATE (r)-[:E {w: 1}]->(:R {k: 'r1'})").close());
      final boolean committed = runWithConcurrentCommit("UPDATE E SET w = 2", () -> database.command("opencypher",
          "MATCH (a:R {k: 'r0'})-[e:E]->(b) WHERE a.claimed IS NULL AND race.interleave(e) DELETE e", Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(recordsOf("E")).isEqualTo(1);
    }

    // Regression: #11818
    /**
     * A record deleted concurrently between the read and the delete is still the retryable conflict of #8984: reloading a vertex that
     * is gone must not leave it without content, which turned the conflict into a "record not found" no retry handles.
     */
    @Test
    void sqlDeleteOfAVertexDeletedAfterItsWhereIsARetryableConflict() {
      final boolean committed = runWithConcurrentCommit("DELETE FROM R WHERE k = 'r0'", () -> database.command("sql",
          "DELETE FROM R WHERE k = 'r0' AND claimed IS NULL AND `race.interleave`(@rid)").close());

      assertThat(committed).isFalse();
      assertThat(recordsOf("R")).isZero();
    }

    // Regression: #11818
    /**
     * The conflict is retryable: the retry the auto-commit path runs finds the record claimed and claims nothing.
     */
    @Test
    void retriedCypherClaimFindsTheRecordClaimed() {
      final AtomicReference<Throwable> concurrentFailure = armConcurrentCommit(CONCURRENT_CLAIM);
      final AtomicInteger attempts = new AtomicInteger();
      final AtomicLong rows = new AtomicLong(-1);
      database.transaction(() -> {
        attempts.incrementAndGet();
        rows.set(countRows(database.command("opencypher",
            "MATCH (r:R {k: $k}) WHERE r.claimed IS NULL AND race.interleave(r) SET r.claimed = $who RETURN r.k AS k",
            Map.of("k", "r0", "who", "B"))));
      }, false, 3);

      assertThat(Race.PENDING.get()).isNull();
      assertThat(concurrentFailure.get()).isNull();
      assertThat(attempts.get()).isEqualTo(2);
      assertThat(rows.get()).isZero();
      assertThat(valueOf("R", "claimed")).isEqualTo("A");
    }

    // Regression: #11818
    /**
     * The reporter's shape, without forcing the interleaving: several claims of each record at once, each in an auto-retried
     * transaction. Exactly one of them claims the record, and the record holds its claim.
     */
    @Test
    void concurrentSqlClaimsHaveOneWinner() throws Exception {
      assertOneWinnerPerRecord("sql", SQL_CLAIM);
    }

    // Regression: #11818
    @Test
    void concurrentCypherClaimsHaveOneWinner() throws Exception {
      assertOneWinnerPerRecord("opencypher", CYPHER_CLAIM);
    }

    /** Called last in the WHERE of the statements under test: runs the armed concurrent commit, once, and answers true. */
    public static class Race {
      static final AtomicReference<Runnable> PENDING = new AtomicReference<>();

      public static boolean interleave(final Object row) {
        final Runnable commit = PENDING.getAndSet(null);
        if (commit != null)
          commit.run();
        return true;
      }
    }

    private void assertOneWinnerPerRecord(final String language, final String claim) throws Exception {
      final int records = 40;
      final int claimants = 4;
      database.transaction(() -> {
        for (int i = 1; i <= records; i++)
          database.command("sql", "INSERT INTO R SET k = ?", "c" + i).close();
      });

      for (int i = 1; i <= records; i++) {
        final String key = "c" + i;
        final CyclicBarrier start = new CyclicBarrier(claimants);
        final List<String> winners = new ArrayList<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final List<Thread> threads = new ArrayList<>();
        for (int c = 0; c < claimants; c++) {
          final String who = "w" + c;
          final Thread thread = new Thread(() -> {
            try {
              start.await();
              final AtomicLong claimed = new AtomicLong();
              database.transaction(() -> {
                try (final ResultSet rs = database.command(language, claim, Map.of("k", key, "who", who))) {
                  claimed.set(language.equals("sql") ? ((Number) rs.next().getProperty("count")).longValue() : rs.stream().count());
                }
              }, false, 50);
              if (claimed.get() > 0)
                synchronized (winners) {
                  winners.add(who);
                }
            } catch (final Throwable t) {
              failure.compareAndSet(null, t);
            }
          });
          threads.add(thread);
          thread.start();
        }
        for (final Thread thread : threads)
          thread.join();

        assertThat(failure.get()).isNull();
        assertThat(winners).as("claims of %s that committed", key).hasSize(1);
        try (final ResultSet rs = database.query("sql", "SELECT claimed FROM R WHERE k = ?", key)) {
          assertThat(rs.next().<String>getProperty("claimed")).isEqualTo(winners.getFirst());
        }
      }
    }

    private long recordsOf(final String type) {
      try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM " + type)) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private Object valueOf(final String type, final String property) {
      try (final ResultSet rs = database.query("sql", "SELECT " + property + " AS value FROM " + type)) {
        return rs.next().getProperty("value");
      }
    }

    private static long countOf(final ResultSet rs) {
      try (rs) {
        return ((Number) rs.next().getProperty("count")).longValue();
      }
    }

    private static long countRows(final ResultSet rs) {
      try (rs) {
        return rs.stream().count();
      }
    }

    /** The next call of {@code race.interleave} commits {@code concurrentCommand} from another thread and waits for it. */
    private AtomicReference<Throwable> armConcurrentCommit(final String concurrentCommand) {
      final AtomicReference<Throwable> concurrentFailure = new AtomicReference<>();
      Race.PENDING.set(() -> {
        final Thread concurrent = new Thread(() -> {
          try {
            database.transaction(() -> database.command("sql", concurrentCommand).close());
          } catch (final Throwable t) {
            concurrentFailure.set(t);
          }
        });
        concurrent.start();
        try {
          concurrent.join();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      return concurrentFailure;
    }

    /**
     * Runs {@code body} in a READ_COMMITTED transaction, with {@code concurrentCommand} committed from another thread when the body
     * calls {@code race.interleave}.
     *
     * @return whether the transaction committed; false when it was refused with a retryable conflict
     */
    private boolean runWithConcurrentCommit(final String concurrentCommand, final Runnable body) {
      final AtomicReference<Throwable> concurrentFailure = armConcurrentCommit(concurrentCommand);
      try {
        database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
        body.run();
        database.commit();
        return true;
      } catch (final RuntimeException e) {
        // a query engine may report the conflict wrapped in its own exception
        for (Throwable t = e; t != null; t = t.getCause())
          if (t instanceof ConcurrentModificationException)
            return false;
        throw e;
      } finally {
        if (database.isTransactionActive())
          database.rollback();
        assertThat(Race.PENDING.get()).as("the concurrent commit must have been interleaved").isNull();
        assertThat(concurrentFailure.get()).isNull();
      }
    }
  }

  /**
   * Issue #12593: the write shapes #11818 left out. A guarded write (a SET, a REMOVE or a label write whose target a MATCH ... WHERE
   * selected) that a concurrent commit lands under, between the read that selected the record and the write, must evaluate the
   * predicates that selected it again on the content that commit left, and give up the write when one no longer holds: one claim
   * wins, the other is refused with a retryable conflict and its retry finds the record claimed.
   * <p>
   * Same harness as {@link ConditionalUpdateRace}: the statement runs in a READ_COMMITTED transaction of the test thread,
   * and the function {@code race12593.interleave(x)}, called after the read that selected the record, commits the concurrent change
   * from another thread, so the commit lands after that read and before the write.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  @Nested
  class GuardedWriteShapesRace extends TestHelper {
    private static final String CONCURRENT_CLAIM = "UPDATE R SET claimed = 'A' WHERE k = 'r0' AND claimed IS NULL";

    @Override
    protected void beginTest() {
      database.command("sqlscript", "CREATE VERTEX TYPE R; CREATE PROPERTY R.k STRING; CREATE INDEX ON R (k) UNIQUE; CREATE EDGE TYPE E");
      database.transaction(() -> database.command("sql", "INSERT INTO R SET k = 'r0', n = 0, state = 'open'").close());
      try {
        database.getSchema().registerFunctionLibrary(new JavaClassFunctionLibraryDefinition("race12593", Race.class));
      } catch (final ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    protected void endTest() {
      Race.PENDING.set(null);
      database.getSchema().unregisterFunctionLibrary("race12593");
    }

    // ---------------------------------------------------------------- label writes

    // Regression: #12593
    /** {@code SET n:Label} rewrites the vertex from its latest committed content: the claim committed in between is a predicate miss. */
    @Test
    void cypherLabelSetDoesNotClaimAVertexClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) SET r:Claimed", Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(labelsOfR0()).containsExactly("R");
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    /** And a label write whose predicates still hold builds on the concurrent commit, as a property SET does (#5227, #8538). */
    @Test
    void cypherLabelSetWhosePredicatesStillHoldBuildsOnTheConcurrentCommit() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) SET r:Claimed", Map.of()).close());

      assertThat(committed).isTrue();
      assertThat(labelsOfR0()).containsExactlyInAnyOrder("R", "Claimed");
      assertThat(((Number) cypherValue("n")).intValue()).isEqualTo(5);
    }

    // Regression: #12593
    /** {@code REMOVE n:Label} releasing a lease the MATCH found held by B must not release the lease A took over in between. */
    @Test
    void cypherLabelRemoveDoesNotReleaseALeaseTakenOverAfterItsWhere() {
      database.transaction(() -> database.command("opencypher", "MATCH (r:R {k: 'r0'}) SET r:Lease, r.owner = 'B'").close());

      final boolean committed = runWithConcurrentCommit("UPDATE R SET owner = 'A' WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.owner = 'B' AND race12593.interleave(r) REMOVE r:Lease", Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(labelsOfR0()).containsExactlyInAnyOrder("R", "Lease");
      assertThat(cypherValue("owner")).isEqualTo("A");
    }

    // Regression: #12593
    /**
     * A REMOVE of a node the statement already wrote reaches the other alias of that node in the row, which a later MATCH read from the
     * page before the statement's own SET was saved (issue #6328): the record the row writes is the transaction's own copy already, and
     * the removal still lines the aliases up with it.
     */
    @Test
    void cypherRemoveOfANodeTheStatementAlreadyWroteReachesTheOtherAliasOfTheRow() {
      final List<Object> states = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher",
            "MATCH (a:R {k: 'r0'}) SET a.n = 7 WITH a MATCH (b:R {k: 'r0'}) REMOVE a.state RETURN b.state AS s", Map.of())) {
          while (rs.hasNext())
            states.add(rs.next().getProperty("s"));
        }
      });

      assertThat(states).hasSize(1);
      assertThat(states.get(0)).isNull();
      assertThat(cypherValue("state")).isNull();
      assertThat(((Number) cypherValue("n")).intValue()).isEqualTo(7);
    }

    // ---------------------------------------------------------------- MERGE actions

    // Regression: #12593
    /** {@code ON MATCH SET} writes a record the MATCH before the MERGE selected: its WHERE is evaluated again on a reload. */
    @Test
    void cypherMergeOnMatchSetDoesNotClaimAVertexClaimedAfterTheMatchBeforeIt() {
      database.transaction(() -> database.command("opencypher", "MATCH (r:R {k: 'r0'}) CREATE (r)-[:E]->(:R {k: 'r1'})").close());

      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) MERGE (r)-[:E]->(b:R {k: 'r1'}) "
              + "ON MATCH SET r.claimed = 'B'", Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    /**
     * The pattern of the MERGE selected the record it matched as much as a MATCH does: a concurrent commit that changed what its
     * inline map reads leaves a record the MERGE no longer matches, and {@code ON MATCH SET} must not write it.
     */
    @Test
    void cypherMergeOnMatchSetDoesNotWriteAVertexItsPatternNoLongerMatches() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET state = 'closed' WHERE k = 'r0'", () -> database.command(
          "opencypher", "MERGE (r:R {k: 'r0', state: 'open'}) ON MATCH SET r.claimed = CASE WHEN race12593.interleave(r) THEN 'B' END",
          Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("claimed")).isNull();
      assertThat(cypherValue("state")).isEqualTo("closed");
    }

    // Regression: #12593
    /** The guard: an ON MATCH SET whose predicates still hold builds on the concurrent commit (#8538). */
    @Test
    void cypherMergeOnMatchSetWhosePredicatesStillHoldBuildsOnTheConcurrentCommit() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (x:R {k: 'r0'}) WHERE x.claimed IS NULL AND race12593.interleave(x) MERGE (r:R {k: 'r0', state: 'open'}) "
              + "ON MATCH SET r.n = r.n + 1", Map.of()).close());

      assertThat(committed).isTrue();
      assertThat(((Number) cypherValue("n")).intValue()).isEqualTo(6);
    }

    // Regression: #12593
    /** A SET in a later clause writes what the pattern of the MERGE matched: checked the same way. */
    @Test
    void cypherSetAfterAMergeDoesNotWriteAVertexItsPatternNoLongerMatches() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET state = 'closed' WHERE k = 'r0'", () -> database.command(
          "opencypher", "MERGE (r:R {k: 'r0', state: 'open'}) WITH r WHERE race12593.interleave(r) SET r.claimed = 'B'",
          Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("claimed")).isNull();
    }

    // ---------------------------------------------------------------- FOREACH and CALL { } bodies

    // Regression: #12593
    @Test
    void cypherSetInsideForeachDoesNotClaimAVertexClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) FOREACH (i IN [1] | SET r.claimed = 'B')",
          Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    @Test
    void cypherRemoveInsideNestedForeachDoesNotReleaseALeaseTakenOverAfterItsWhere() {
      database.transaction(() -> database.command("sql", "UPDATE R SET owner = 'B' WHERE k = 'r0'").close());

      final boolean committed = runWithConcurrentCommit("UPDATE R SET owner = 'A' WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.owner = 'B' AND race12593.interleave(r) FOREACH (i IN [1] | FOREACH (j IN [2] | REMOVE r.owner))",
          Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("owner")).isEqualTo("A");
    }

    // Regression: #12593
    /** A FOREACH variable that shadows nothing of the predicates leaves them in force; the guard: they still hold, so it builds. */
    @Test
    void cypherSetInsideForeachWhosePredicatesStillHoldBuildsOnTheConcurrentCommit() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) FOREACH (i IN [1] | SET r.n = r.n + i)",
          Map.of()).close());

      assertThat(committed).isTrue();
      assertThat(((Number) cypherValue("n")).intValue()).isEqualTo(6);
    }

    // Regression: #12593
    @Test
    void cypherSetInsideACallBodyWithAnExplicitScopeDoesNotClaimAVertexClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) CALL (r) { SET r.claimed = 'B' }", Map.of())
          .close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    @Test
    void cypherSetInsideACallBodyWithAnImportingWithDoesNotClaimAVertexClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) CALL { WITH r SET r.claimed = 'B' }", Map.of())
          .close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    @Test
    void cypherLabelSetInsideACallBodyDoesNotClaimAVertexClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) CALL (*) { SET r:Claimed }", Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(labelsOfR0()).containsExactly("R");
    }

    // Regression: #12593
    /** The guard: the body's predicates still hold on the reloaded record, so the body builds on the concurrent commit. */
    @Test
    void cypherSetInsideACallBodyWhosePredicatesStillHoldBuildsOnTheConcurrentCommit() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) CALL (r) { SET r.n = r.n + 1 }", Map.of())
          .close());

      assertThat(committed).isTrue();
      assertThat(((Number) cypherValue("n")).intValue()).isEqualTo(6);
    }

    // Regression: #12593
    /** A body that imports nothing cannot read the outer predicates, and does not write what they selected: nothing is checked. */
    @Test
    void cypherSetInsideACallBodyThatImportsNothingIsNotCheckedAgainstTheOuterPredicates() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET claimed = 'A' WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) CALL () { MATCH (x:R {k: 'r0'}) SET x.n = 9 }",
          Map.of()).close());

      assertThat(committed).isTrue();
      assertThat(((Number) cypherValue("n")).intValue()).isEqualTo(9);
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #14991
    /**
     * A UNION branch of an implicit-scope body with no importing WITH does not see the outer {@code r}: its own {@code r} is a fresh
     * variable, and the outer predicate on {@code r} is not checked against it, even when another branch imports {@code r}.
     */
    @Test
    void cypherSetInAUnionBranchThatImportsNothingIsNotCheckedAgainstTheOuterPredicates() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET claimed = 'A' WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL CALL { WITH r RETURN 0 AS o "
              + "UNION ALL MATCH (r:R {k: 'r0'}) WHERE race12593.interleave(r) SET r.n = 9 RETURN 1 AS o } RETURN count(*) AS c",
          Map.of()).close());

      assertThat(committed).isTrue();
      assertThat(((Number) cypherValue("n")).intValue()).isEqualTo(9);
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #14991
    /** ...while the branch that imports {@code r} still checks its write against the outer predicate on it. */
    @Test
    void cypherSetInAUnionBranchThatImportsTheVariableDoesNotClaimAVertexClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) CALL { WITH r SET r.claimed = 'B' RETURN 0 AS o "
              + "UNION ALL MATCH (x:R) RETURN 1 AS o } RETURN count(*) AS c", Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // ---------------------------------------------------------------- a WITH that renames the variable

    // Regression: #12593
    @Test
    void cypherSetBehindAWithThatRenamesTheVariableDoesNotClaimAVertexClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) WITH r AS x SET x.claimed = 'B'", Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    /** The inline map follows the rename too, as does a WITH that renames twice and binds the old name to something else. */
    @Test
    void cypherSetBehindWithsThatRenameAndRebindTheVariableChecksItsInlineMap() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET state = 'closed' WHERE k = 'r0'", () -> database.command(
          "opencypher", "MATCH (r:R {k: 'r0', state: 'open'}) WHERE race12593.interleave(r) WITH r AS x WITH x AS y, 'other' AS r "
              + "SET y.claimed = 'B'", Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("claimed")).isNull();
    }

    // Regression: #12593
    /** The guard: renamed predicates that still hold let the write build on the concurrent commit. */
    @Test
    void cypherSetBehindAWithThatRenamesTheVariableWhosePredicatesStillHoldBuildsOnTheConcurrentCommit() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0', state: 'open'}) WHERE r.claimed IS NULL AND race12593.interleave(r) WITH r AS x, r.n AS old "
              + "SET x.n = x.n + 1", Map.of()).close());

      assertThat(committed).isTrue();
      assertThat(((Number) cypherValue("n")).intValue()).isEqualTo(6);
    }

    // Regression: #12593
    /** The conflict is retryable: the auto-commit retry runs the statement against the new state and claims nothing. */
    @Test
    void retriedRenamedCypherClaimFindsTheRecordClaimed() {
      final AtomicReference<Throwable> concurrentFailure = armConcurrentCommit(CONCURRENT_CLAIM);
      final AtomicInteger attempts = new AtomicInteger();
      final AtomicLong rows = new AtomicLong(-1);
      database.transaction(() -> {
        attempts.incrementAndGet();
        try (final ResultSet rs = database.command("opencypher",
            "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL AND race12593.interleave(r) WITH r AS x SET x.claimed = 'B' RETURN x.k",
            Map.of())) {
          rows.set(rs.stream().count());
        }
      }, false, 3);

      assertThat(Race.PENDING.get()).isNull();
      assertThat(concurrentFailure.get()).isNull();
      assertThat(attempts.get()).isEqualTo(2);
      assertThat(rows.get()).isZero();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // ---------------------------------------------------------------- SQL source that is a projection carrying @rid

    // Regression: #12593
    @Test
    void sqlUpdateOfAProjectedRidSourceDoesNotClaimAVertexClaimedAfterItsWhere() {
      final AtomicLong updated = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> updated.set(countOf(database.command("sql",
          "UPDATE (SELECT @rid, claimed FROM R WHERE k = 'r0') SET claimed = 'B' WHERE claimed IS NULL AND `race12593.interleave`(@rid)"))));

      assertThat(committed).as("the record is skipped, as UPDATE R ... WHERE skips it").isTrue();
      assertThat(updated.get()).isZero();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    /** The WHERE reads a column the projection renamed: it is evaluated against the row made again from the record. */
    @Test
    void sqlUpdateOfAProjectedRidSourceWithAnAliasedColumnDoesNotClaimAVertexClaimedAfterItsWhere() {
      final AtomicLong updated = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> updated.set(countOf(database.command("sql",
          "UPDATE (SELECT @rid, claimed AS c FROM R WHERE k = 'r0') SET claimed = 'B' WHERE c IS NULL AND `race12593.interleave`(@rid)"))));

      assertThat(committed).isTrue();
      assertThat(updated.get()).isZero();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    /** The WHERE of the SELECT selected the record as much as the WHERE of the UPDATE does. */
    @Test
    void sqlUpdateOfAProjectedRidSourceChecksTheWhereOfTheSelectAgain() {
      final AtomicLong updated = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> updated.set(countOf(database.command("sql",
          "UPDATE (SELECT @rid FROM R WHERE claimed IS NULL AND `race12593.interleave`(@rid)) SET claimed = 'B'"))));

      assertThat(committed).isTrue();
      assertThat(updated.get()).isZero();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    /** And so it does for a SELECT that answers the records themselves, read before the concurrent commit. */
    @Test
    void sqlUpdateOfASelectSourceOfRecordsChecksTheWhereOfTheSelectAgain() {
      final AtomicLong updated = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> updated.set(countOf(database.command("sql",
          "UPDATE (SELECT FROM R WHERE claimed IS NULL AND `race12593.interleave`(@rid)) SET claimed = 'B'"))));

      assertThat(committed).isTrue();
      assertThat(updated.get()).isZero();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    /** The guard: predicates that still hold on the record as the write finds it let the UPDATE build on the concurrent commit. */
    @Test
    void sqlUpdateOfAProjectedRidSourceWhosePredicatesStillHoldBuildsOnTheConcurrentCommit() {
      final AtomicLong updated = new AtomicLong(-1);
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", () -> updated.set(countOf(database.command(
          "sql", "UPDATE (SELECT @rid, claimed FROM R WHERE k = 'r0') SET n = n + 1 WHERE claimed IS NULL AND `race12593.interleave`(@rid)"))));

      assertThat(committed).isTrue();
      assertThat(updated.get()).isEqualTo(1);
      assertThat(((Number) cypherValue("n")).intValue()).isEqualTo(6);
    }

    // Regression: #12593
    /** A source the row cannot be made again from (a SELECT over a SELECT) keeps its rows as they were read: the UPDATE still writes. */
    @Test
    void sqlUpdateOfASourceThatCannotBeMadeAgainStillWrites() {
      final AtomicLong updated = new AtomicLong(-1);
      database.transaction(() -> updated.set(countOf(database.command("sql",
          "UPDATE (SELECT @rid, claimed FROM (SELECT FROM R WHERE k = 'r0')) SET n = 3 WHERE claimed IS NULL"))));

      assertThat(updated.get()).isEqualTo(1);
      assertThat(((Number) cypherValue("n")).intValue()).isEqualTo(3);
    }

    // Regression: #12593
    @Test
    void sqlDeleteOfAProjectedRidSourceWhosePredicatesStillHoldDeletes() {
      final boolean committed = runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", () -> database.command("sql",
          "DELETE FROM (SELECT @rid, claimed FROM R WHERE k = 'r0') WHERE claimed IS NULL AND `race12593.interleave`(@rid)").close());

      assertThat(committed).isTrue();
      try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM R")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isZero();
      }
    }

    // Regression: #12593
    @Test
    void sqlDeleteOfAProjectedRidSourceDoesNotDeleteAVertexClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("sql",
          "DELETE FROM (SELECT @rid, claimed FROM R WHERE k = 'r0') WHERE claimed IS NULL AND `race12593.interleave`(@rid)").close());

      assertThat(committed).isTrue();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    /** A DELETE over a SELECT of the records themselves must not delete a record a concurrent commit claimed after the SELECT read it. */
    @Test
    void sqlDeleteOfASelectSourceOfRecordsDoesNotDeleteAVertexClaimedAfterItsWhere() {
      final boolean committed = runWithConcurrentCommit(CONCURRENT_CLAIM, () -> database.command("sql",
          "DELETE FROM (SELECT FROM R WHERE claimed IS NULL AND `race12593.interleave`(@rid))").close());

      // The rows of this source are the records themselves, with no @rid to evaluate the SELECT again from: the delete is refused by
      // its own version check instead (issue #12472), with the retryable conflict
      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("claimed")).isEqualTo("A");
    }

    // Regression: #12593
    /** A source whose predicate answers differently from one call to the next keeps its rows as read: none is dropped by a second call. */
    @Test
    void sqlUpdateOfASourceWithANonRepeatablePredicateUpdatesEveryRowItSelected() {
      database.transaction(() -> {
        for (int i = 1; i <= 400; i++)
          database.command("sql", "INSERT INTO R SET k = ?, n = 0", "s" + i).close();
      });
      final AtomicLong updated = new AtomicLong(-1);
      database.transaction(() -> updated.set(countOf(database.command("sql",
          "UPDATE (SELECT @rid FROM R WHERE k LIKE 's%' AND randomInt(2) = 0) SET n = 1"))));

      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM R WHERE k LIKE 's%' AND n = 1")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).as("the count reports the rows written").isEqualTo(updated.get());
      }
      // half the rows are selected (200, sd 10); with a second call per row only a quarter would survive both draws (100, sd 8.7).
      // 150 is five standard deviations from either
      assertThat(updated.get()).isGreaterThan(150L);
    }

    // ---------------------------------------------------------------- helpers

    /** Called after the read that selected the record: runs the armed concurrent commit, once, and answers true. */
    public static class Race {
      static final AtomicReference<Runnable> PENDING = new AtomicReference<>();

      public static boolean interleave(final Object row) {
        final Runnable commit = PENDING.getAndSet(null);
        if (commit != null)
          commit.run();
        return true;
      }
    }

    private List<String> labelsOfR0() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (r {k: 'r0'}) RETURN labels(r) AS labels")) {
        final Result row = rs.next();
        assertThat(rs.hasNext()).as("one vertex holds k = r0").isFalse();
        return row.getProperty("labels");
      }
    }

    private static long countOf(final ResultSet rs) {
      try (rs) {
        return ((Number) rs.next().getProperty("count")).longValue();
      }
    }

    private Object cypherValue(final String property) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (r {k: 'r0'}) RETURN r." + property + " AS value")) {
        return rs.next().getProperty("value");
      }
    }

    /** The next call of {@code race12593.interleave} commits {@code concurrentCommand} from another thread and waits for it. */
    private AtomicReference<Throwable> armConcurrentCommit(final String concurrentCommand) {
      final AtomicReference<Throwable> concurrentFailure = new AtomicReference<>();
      Race.PENDING.set(() -> {
        final Thread concurrent = new Thread(() -> {
          try {
            database.transaction(() -> database.command("sql", concurrentCommand).close());
          } catch (final Throwable t) {
            concurrentFailure.set(t);
          }
        });
        concurrent.start();
        try {
          concurrent.join();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      return concurrentFailure;
    }

    /**
     * Runs {@code body} in a READ_COMMITTED transaction, with {@code concurrentCommand} committed from another thread when the body
     * calls {@code race12593.interleave}.
     *
     * @return whether the transaction committed; false when it was refused with a retryable conflict
     */
    private boolean runWithConcurrentCommit(final String concurrentCommand, final Runnable body) {
      final AtomicReference<Throwable> concurrentFailure = armConcurrentCommit(concurrentCommand);
      try {
        database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
        body.run();
        database.commit();
        return true;
      } catch (final RuntimeException e) {
        // a query engine may report the conflict wrapped in its own exception
        for (Throwable t = e; t != null; t = t.getCause())
          if (t instanceof ConcurrentModificationException)
            return false;
        throw e;
      } finally {
        if (database.isTransactionActive())
          database.rollback();
        assertThat(Race.PENDING.get()).as("the concurrent commit must have been interleaved").isNull();
        assertThat(concurrentFailure.get()).isNull();
      }
    }
  }

  /**
   * Issue #15831: a clause that creates or deletes a relationship of the matched node takes the node for update before the guarded
   * write runs (its edge-list head is on the node's record), and the write then took it for its own copy, which no concurrent commit
   * can have changed, and did not evaluate the predicates again: two concurrent claims through
   * {@code MATCH (r) WHERE r.claimed IS NULL MERGE (r)-[:E]->(:H) ON CREATE SET r.claimed = $who} both committed.
   * <p>
   * Same harness as {@link GuardedWriteShapesRace}. Every shape runs on a node found by its unique index and by a scan.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  @Nested
  class GuardedWriteAfterRelationshipWriteRace extends TestHelper {
    private static final String CONCURRENT_CLAIM = "UPDATE R SET claimed = 'A' WHERE k = 'r0' AND claimed IS NULL";
    private static final String GUARD            = " WHERE r.claimed IS NULL AND race15831.interleave(r) ";

    @Override
    protected void beginTest() {
      database.command("sqlscript", "CREATE VERTEX TYPE R; CREATE PROPERTY R.k STRING; CREATE INDEX ON R (k) UNIQUE; "
          + "CREATE VERTEX TYPE H; CREATE EDGE TYPE E; CREATE EDGE TYPE F");
      database.transaction(() -> database.command("opencypher", "CREATE (:R {k: 'r0', s: 'r0', n: 0}), (:R {k: 'r1', s: 'r1', n: 0}), "
          + "(:H {k: 'h0'})").close());
      try {
        database.getSchema().registerFunctionLibrary(new JavaClassFunctionLibraryDefinition("race15831", Race.class));
      } catch (final ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
    }

    @Override
    protected void endTest() {
      Race.PENDING.set(null);
      database.getSchema().unregisterFunctionLibrary("race15831");
    }

    @ParameterizedTest
    @ValueSource(strings = {
        // the reported shape, the node as the source and as the target of the relationship
        "MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r.claimed = 'B'",
        "MERGE (r)<-[:E]-(:H {k: 'z'}) ON CREATE SET r.claimed = 'B'",
        "MERGE (r)-[:E]->(r) ON CREATE SET r.claimed = 'B'",
        "MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r += {claimed: 'B'}",
        "MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET (CASE WHEN true THEN r END).claimed = 'B'",
        "MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r:Claimed",
        "MERGE (r)-[e:E]->(:H {k: 'z'}) ON CREATE SET e.x = 1, r.claimed = 'B'",
        "MATCH (h:H {k: 'h0'}) MERGE (r)-[:E]->(h) ON CREATE SET r.claimed = 'B'",
        // the write in a clause of its own
        "MERGE (r)-[:E]->(:H {k: 'z'}) SET r.claimed = 'B'",
        "CREATE (r)-[:E]->(:H {k: 'z'}) SET r.claimed = 'B'",
        "CREATE (r)<-[:E]-(:H {k: 'z'}) SET r.claimed = 'B'",
        "CREATE (r)-[:E]->(:H {k: 'z'}) SET r:Claimed",
        "CREATE (r)-[:E]->(:H {k: 'z'}) WITH r SET r.claimed = 'B'",
        "CREATE (r)-[:E]->(:H {k: 'z'}) WITH r AS x SET x.claimed = 'B'",
        "CREATE (r)-[:E]->(:R {k: 'z'}) SET r.claimed = 'B'",
        // bodies
        "FOREACH (i IN [1] | CREATE (r)-[:E]->(:H {k: 'z'}) SET r.claimed = 'B')",
        "FOREACH (i IN [1] | MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r.claimed = 'B')",
        "FOREACH (i IN [1] | CREATE (r)-[:E]->(:H {k: 'z'})) SET r.claimed = 'B'",
        "CALL (r) { MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r.claimed = 'B' }",
        "CALL (r) { CREATE (r)-[:E]->(:H {k: 'z'}) SET r.claimed = 'B' }",
        // several rows writing the same node
        "UNWIND [1, 2] AS i MERGE (r)-[:E]->(:H {k: i}) ON CREATE SET r.claimed = 'B'",
        "UNWIND [1, 2] AS i CREATE (r)-[:E]->(:H {k: i}) SET r.claimed = 'B'" })
    void claimAfterARelationshipWasCreatedDoesNotOverwriteAConcurrentClaim(final String write) {
      for (final String match : new String[] { "MATCH (r:R {k: 'r0'})", "MATCH (r:R {s: 'r0'})", "UNWIND ['r0'] AS k MATCH (r:R {k: k})" }) {
        // the concurrent claim leaves the node without relationships: the statement moves the edge-list head of a node it takes over
        assertThat(runWithConcurrentCommit(CONCURRENT_CLAIM,
            () -> database.command("opencypher", match + GUARD + write, Map.of()).close())).as(
            "refused with a retryable conflict: " + match).isFalse();
        assertThat(cypherValue("r.claimed")).as(match).isEqualTo("A");
        assertThat(cypherValue("labels(r)")).as(match).isEqualTo(List.of("R"));
        assertThat(cypherValue("COUNT { (r)--() }")).as("nothing of the refused statement is left: " + match).isEqualTo(0L);

        // the retry finds the record claimed and writes nothing
        database.transaction(() -> database.command("opencypher", match + GUARD + write, Map.of()).close());
        assertThat(cypherValue("r.claimed")).as(match).isEqualTo("A");
        assertThat(cypherValue("COUNT { (r)--() }")).as(match).isEqualTo(0L);

        // ...and once released, the uncontended statement claims it
        database.transaction(() -> database.command("opencypher", "MATCH (r:R {k: 'r0'}) REMOVE r.claimed").close());
        database.transaction(() -> database.command("opencypher", match + GUARD + write, Map.of()).close());
        if (write.contains("r:Claimed"))
          assertThat((List<?>) cypherValue("labels(r)")).hasSize(2);
        else
          assertThat(cypherValue("r.claimed")).as(match).isEqualTo("B");
        reset();
      }
    }

    /**
     * The concurrent claim creates a relationship of the node too, as another client running the same statement does: the statement
     * finds an edge list to append to once it reloaded the node, and keeps no copy of the node.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        "MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r.claimed = 'B'",
        "MERGE (r)<-[:E]-(:H {k: 'z'}) ON CREATE SET r.claimed = 'B'",
        "MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r += {claimed: 'B'}",
        "MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET (CASE WHEN true THEN r END).claimed = 'B'",
        "MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r:Claimed",
        "MERGE (r)-[:E]->(:H {k: 'z'}) SET r.claimed = 'B'",
        "CREATE (r)-[:E]->(:H {k: 'z'}) SET r.claimed = 'B'",
        "CREATE (r)<-[:E]-(:H {k: 'z'}) SET r.claimed = 'B'",
        "CREATE (r)-[:E]->(:H {k: 'z'}) SET r:Claimed",
        "CREATE (r)-[:E]->(:H {k: 'z'}) WITH r AS x SET x.claimed = 'B'",
        "FOREACH (i IN [1] | CREATE (r)-[:E]->(:H {k: 'z'}) SET r.claimed = 'B')",
        "CALL (r) { MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r.claimed = 'B' }",
        "CREATE (r)-[:E]->(:H {k: 'z'}) REMOVE r.n" })
    void claimAfterARelationshipWasCreatedDoesNotOverwriteAClaimThatCreatedARelationshipToo(final String write) {
      for (final boolean staleReadCheck : new boolean[] { true, false })
        for (final String match : new String[] { "MATCH (r:R {k: 'r0'})", "MATCH (r:R {s: 'r0'})" }) {
          database.getConfiguration().setValue(GlobalConfiguration.TX_STALE_READ_CHECK, staleReadCheck);
          final boolean committed = runWithConcurrentCommit("opencypher",
              "MATCH (r:R {k: 'r0'}) SET r.claimed = 'A' CREATE (r)-[:F]->(:H {k: 'y'}) CREATE (r)<-[:F]-(:H {k: 'y'})",
              () -> database.command("opencypher", match + GUARD + write, Map.of()).close());

          assertThat(committed).as("refused with a retryable conflict: " + match).isFalse();
          assertThat(cypherValue("r.claimed")).isEqualTo("A");
          assertThat(((Number) cypherValue("r.n")).intValue()).isZero();
          assertThat(cypherValue("labels(r)")).isEqualTo(List.of("R"));
          assertThat(cypherValue("COUNT { (r)-[:E]-() }")).isEqualTo(0L);
          reset();
        }
    }

    /**
     * The guard: a write whose predicates still hold on what the concurrent commit left is never lost, nor is that commit. The
     * property write of a node reloaded by an earlier clause may be refused at save (#8610): its retry builds on the commit.
     */
    @ParameterizedTest
    @ValueSource(strings = {
        "MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r.n = r.n + 1",
        "MERGE (r)<-[:E]-(:H {k: 'z'}) ON CREATE SET r.n = r.n + 1",
        "CREATE (r)-[:E]->(:H {k: 'z'}) SET r.n = r.n + 1",
        "CREATE (r)-[:E]->(:H {k: 'z'}) WITH r AS x SET x.n = x.n + 1",
        "FOREACH (i IN [1] | CREATE (r)-[:E]->(:H {k: 'z'}) SET r.n = r.n + 1)",
        "CALL (r) { MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r.n = r.n + 1 }" })
    void writeAfterARelationshipWasCreatedBuildsOnAConcurrentCommitThatKeepsThePredicates(final String write) {
      final Runnable statement = () -> database.command("opencypher", "MATCH (r:R {k: 'r0'})" + GUARD + write, Map.of()).close();
      if (!runWithConcurrentCommit("UPDATE R SET n = 5 WHERE k = 'r0'", statement))
        database.transaction(statement::run);

      assertThat(((Number) cypherValue("r.n")).intValue()).isEqualTo(6);
      assertThat(cypherValue("COUNT { (r)--() }")).isEqualTo(1L);
    }

    /** The relationship is written through a second read of the node, made after the concurrent commit: nothing marks that one stale. */
    @ParameterizedTest
    @ValueSource(strings = { "CREATE (x)-[:E]->(:H {k: 'z'}) SET r.claimed = 'B'", "CREATE (x)-[:E]->(:H {k: 'z'}) SET r:Claimed",
        "MERGE (x)-[:E]->(:H {k: 'z'}) ON CREATE SET r.claimed = 'B'", "CREATE (x)-[:E]->(:H {k: 'z'}) REMOVE r.n",
        "CREATE (x)-[:E]->(:H {k: 'z'}) WITH r ORDER BY r.k SET r.claimed = 'B'" })
    void claimAfterARelationshipWasCreatedThroughALaterReadOfTheNodeDoesNotOverwriteAConcurrentClaim(final String write) {
      for (final String claim : new String[] { "MATCH (r:R {k: 'r0'}) SET r.claimed = 'A'",
          "MATCH (r:R {k: 'r0'}) SET r.claimed = 'A' CREATE (r)-[:F]->(:H {k: 'y'})" }) {
        final boolean committed = runWithConcurrentCommit("opencypher", claim,
            () -> database.command("opencypher", "MATCH (r:R {k: 'r0'})" + GUARD + "WITH r MATCH (x:R {k: 'r0'}) " + write, Map.of()).close());

        assertThat(committed).as("refused with a retryable conflict: " + claim).isFalse();
        assertThat(cypherValue("r.claimed")).isEqualTo("A");
        assertThat(cypherValue("labels(r)")).isEqualTo(List.of("R"));
        reset();
      }
    }

    /** What the statement itself wrote never unselects a node it matched, whatever the predicate reads. */
    @ParameterizedTest
    @ValueSource(strings = {
        "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL UNWIND [1, 2, 3] AS i CREATE (r)-[:E]->(:H {k: i}) SET r.claimed = 'B'",
        "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL UNWIND [1, 2, 3] AS i MERGE (r)-[:E]->(:H {k: i}) ON CREATE SET r.claimed = 'B'",
        "MATCH (r:R {k: 'r0'}) WHERE r.claimed IS NULL SET r.claimed = 'X' CREATE (r)-[:E]->(:H {k: 'z'}) SET r.claimed = 'B'",
        "MATCH (r:R {k: 'r0'}) WHERE NOT (r)-[:E]->() CREATE (r)-[:E]->(:H {k: 'z'}) SET r.claimed = 'B'",
        "MATCH (r:R {k: 'r0'}) WHERE NOT (r)-[:E]->() MERGE (r)-[:E]->(:H {k: 'z'}) ON CREATE SET r.claimed = 'B'",
        "MATCH (r:R) WHERE r.k = 'r0' AND COUNT { (r)-[:E]->() } = 0 CREATE (r)-[:E]->(:H {k: 'z'}) SET r.claimed = 'B'" })
    void ownWritesOfTheStatementDoNotUnselectTheNode(final String statement) {
      database.transaction(() -> database.command("opencypher", statement, Map.of()).close(), false, 1);

      assertThat(cypherValue("r.claimed")).isEqualTo("B");
    }

    /** Deleting a relationship of the node rewrites the node's edge-list head too. */
    @ParameterizedTest
    @ValueSource(strings = { "DELETE e SET r.claimed = 'B'", "DELETE e SET r:Claimed", "DELETE e WITH r SET r.claimed = 'B'",
        "DELETE e CREATE (r)-[:F]->(:H {k: 'z'}) SET r.claimed = 'B'", "FOREACH (x IN [e] | DELETE x) SET r.claimed = 'B'" })
    void claimAfterARelationshipWasDeletedDoesNotOverwriteAConcurrentClaim(final String write) {
      database.transaction(() -> database.command("opencypher", "MATCH (r:R {k: 'r0'}), (h:H {k: 'h0'}) CREATE (r)-[:E]->(h)").close());

      for (final String claim : new String[] { "MATCH (r:R {k: 'r0'}) SET r.claimed = 'A'",
          "MATCH (r:R {k: 'r0'}) SET r.claimed = 'A' CREATE (r)-[:F]->(:H {k: 'y'})",
          "MATCH (r:R {k: 'r0'}) SET r.claimed = 'A' CREATE (r)<-[:F]-(:H {k: 'y'})" }) {
        final boolean committed = runWithConcurrentCommit("opencypher", claim,
            () -> database.command("opencypher", "MATCH (r:R {k: 'r0'})-[e:E]->(h)" + GUARD + write, Map.of()).close());

        assertThat(committed).as("refused with a retryable conflict: " + claim).isFalse();
        assertThat(cypherValue("r.claimed")).isEqualTo("A");
        assertThat(cypherValue("labels(r)")).isEqualTo(List.of("R"));
        assertThat(cypherValue("COUNT { (r)-[:E]-() }")).isEqualTo(1L);
        database.transaction(() -> database.command("opencypher", "MATCH (r:R {k: 'r0'}) REMOVE r.claimed").close());
      }
    }

    /** A lease released by a REMOVE behind a relationship write is checked as the one of a SET. */
    @Test
    void removeAfterARelationshipWasCreatedDoesNotReleaseALeaseTakenOver() {
      database.transaction(() -> database.command("sql", "UPDATE R SET owner = 'B' WHERE k = 'r0'").close());

      final boolean committed = runWithConcurrentCommit("UPDATE R SET owner = 'A' WHERE k = 'r0'", () -> database.command("opencypher",
          "MATCH (r:R {k: 'r0'}) WHERE r.owner = 'B' AND race15831.interleave(r) CREATE (r)-[:E]->(:H {k: 'z'}) REMOVE r.owner",
          Map.of()).close());

      assertThat(committed).as("refused with a retryable conflict").isFalse();
      assertThat(cypherValue("r.owner")).isEqualTo("A");
    }

    // ---------------------------------------------------------------- helpers

    /** Called after the read that selected the record: runs the armed concurrent commit, once, and answers true. */
    public static class Race {
      static final AtomicReference<Runnable> PENDING = new AtomicReference<>();

      public static boolean interleave(final Object row) {
        final Runnable commit = PENDING.getAndSet(null);
        if (commit != null)
          commit.run();
        return true;
      }
    }

    private void reset() {
      database.transaction(() -> {
        database.command("opencypher", "MATCH (n) DETACH DELETE n").close();
        database.command("opencypher", "CREATE (:R {k: 'r0', s: 'r0', n: 0}), (:R {k: 'r1', s: 'r1', n: 0}), (:H {k: 'h0'})").close();
      });
    }

    private Object cypherValue(final String expression) {
      try (final ResultSet rs = database.query("opencypher", "MATCH (r {k: 'r0'}) RETURN " + expression + " AS value")) {
        return rs.next().getProperty("value");
      }
    }

    /** The next call of {@code race15831.interleave} commits {@code concurrentCommand} from another thread and waits for it. */
    private AtomicReference<Throwable> armConcurrentCommit(final String language, final String concurrentCommand) {
      final AtomicReference<Throwable> concurrentFailure = new AtomicReference<>();
      Race.PENDING.set(() -> {
        final Thread concurrent = new Thread(() -> {
          try {
            database.transaction(() -> database.command(language, concurrentCommand).close());
          } catch (final Throwable t) {
            concurrentFailure.set(t);
          }
        });
        concurrent.start();
        try {
          concurrent.join();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      return concurrentFailure;
    }

    /**
     * Runs {@code body} in a READ_COMMITTED transaction, with {@code concurrentCommand} committed from another thread when the body
     * calls {@code race15831.interleave}.
     *
     * @return whether the transaction committed; false when it was refused with a retryable conflict
     */
    private boolean runWithConcurrentCommit(final String concurrentCommand, final Runnable body) {
      return runWithConcurrentCommit("sql", concurrentCommand, body);
    }

    private boolean runWithConcurrentCommit(final String language, final String concurrentCommand, final Runnable body) {
      final AtomicReference<Throwable> concurrentFailure = armConcurrentCommit(language, concurrentCommand);
      try {
        database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
        body.run();
        database.commit();
        return true;
      } catch (final RuntimeException e) {
        // a query engine may report the conflict wrapped in its own exception
        for (Throwable t = e; t != null; t = t.getCause())
          if (t instanceof ConcurrentModificationException)
            return false;
        throw e;
      } finally {
        if (database.isTransactionActive())
          database.rollback();
        assertThat(Race.PENDING.get()).as("the concurrent commit must have been interleaved").isNull();
        assertThat(concurrentFailure.get()).isNull();
      }
    }
  }
}
