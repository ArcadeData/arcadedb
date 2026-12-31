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
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapBudgetTestSupport;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a transaction holds in heap until it ends - pages, written records, queued index entries - is reserved from
 * {@code arcadedb.queryMaxHeapRAM}, the budget the buffers of the queries share: a transaction that would hold more than all of it is
 * refused at the write that asked, the same writes committed in batches go through, and what was reserved goes back when the
 * transaction, or a statement of it, is over.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class TransactionSizeBudgetTest extends TestHelper {
  private static final long   MB           = 1024 * 1024;
  private static final int    RECORDS      = 60_000;
  private static final String CREATE_ALL   = "UNWIND range(1, " + RECORDS + ") AS i CREATE (:Notes {a: i})";
  private static final String CREATE_BATCH =
      "UNWIND range(1, " + RECORDS + ") AS i CALL (i) { CREATE (:Notes {a: i}) } IN TRANSACTIONS OF 2000 ROWS";

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("Notes");
    database.getSchema().createVertexType("Keyed").createProperty("a", Type.LONG);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Keyed", "a");
    // FROM HERE ON THE SHARED COUNTER MOVES ONLY WITH WHAT THIS TEST RUNS
    QueryHeapBudgetTestSupport.awaitNoReservationLeft();
  }

  @Override
  protected void endTest() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
  }

  @Test
  void aStatementThatHoldsMoreThanTheBudgetIsRefusedAndItsBatchesAreNot() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(8L);

    assertThatThrownBy(() -> database.command("opencypher", CREATE_ALL).close())
        .isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey())
        .hasMessageContaining("IN TRANSACTIONS");

    assertThat(database.isTransactionActive()).isFalse();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertThat(database.countType("Notes", false)).isZero();

    database.command("opencypher", CREATE_BATCH).close();
    assertThat(database.countType("Notes", false)).isEqualTo(RECORDS);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void aScriptLoopIsOneTransaction() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(8L);

    assertThatThrownBy(() -> database.transaction(() -> database.command("sqlscript", """
        LET $i = 0;
        WHILE ($i < 60000) {
          INSERT INTO Notes SET a = $i;
          LET $i = $i + 1;
        }
        """).close())).isInstanceOf(HeapLimitExceededException.class);

    assertThat(database.countType("Notes", false)).isZero();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void theContentAnUpdateLeavesToTheCommitIsCounted() {
    database.transaction(() -> createVertices("Notes", 2_000));
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(16L);

    // 2,000 RECORDS IN A PAGE OR TWO GROW TO 20MB, WHICH ONLY THE COMMIT WRITES
    final String grow = "MATCH (n:Notes) SET n.b = $text";
    assertThatThrownBy(() -> database.command("opencypher", grow, Map.of("text", "x".repeat(10_000))).close())
        .isInstanceOf(HeapLimitExceededException.class);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertThat(countWithB()).isZero();

    database.command("opencypher", grow, Map.of("text", "x".repeat(100))).close();
    assertThat(countWithB()).isEqualTo(2_000);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void everyElementOfAContainerIsCounted() {
    database.transaction(() -> createVertices("Notes", 1));
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(8L);

    // THE LARGE ELEMENT COMES AFTER MANY SMALL ONES
    final List<Object> values = new ArrayList<>();
    for (int i = 0; i < 40; i++)
      values.add(i);
    values.add("x".repeat((int) (6 * MB)));

    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "UPDATE Notes SET b = ?", (Object) values).close())).isInstanceOf(
        HeapLimitExceededException.class);
  }

  @Test
  void aRecordWrittenManyTimesIsCountedOnce() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(8L);

    database.transaction(() -> {
      final MutableDocument record = database.newVertex("Keyed").set("a", 0L).set("text", "x".repeat(10_000)).save();
      for (int i = 0; i < 5_000; i++) {
        record.set("other", (long) i);
        record.save();
      }
    });

    assertThat(database.countType("Keyed", false)).isEqualTo(1);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void aRecordThatShrinksAndGrowsStaysCountedForItsSize() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(64L);
    final String large = "x".repeat(100_000);

    database.begin();
    final MutableDocument record = database.newVertex("Notes").set("text", large).save();
    record.set("text", "x").save();
    record.set("text", large).save();
    final long held = ((DatabaseInternal) database).getTransaction().getHeldHeapBytes();
    assertThat(held).isGreaterThan(large.length());
    for (int i = 0; i < 1_000; i++) {
      record.set("text", "x").save();
      record.set("text", large).save();
    }
    assertThat(((DatabaseInternal) database).getTransaction().getHeldHeapBytes()).isEqualTo(held);
    database.rollback();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void aStatementTakenBackLeavesTheCountAsItWas() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(64L);
    database.transaction(() -> createVertices("Notes", 1));
    final String large = "x".repeat(500_000);
    final String change = "MATCH (n:Notes) SET n.b = $text WITH n RETURN n.a / 0 AS r";

    for (final boolean readYourWrites : new boolean[] { true, false }) {
      database.setReadYourWrites(readYourWrites);
      database.begin();
      final TransactionContext transaction = ((DatabaseInternal) database).getTransaction();
      database.command("opencypher", "MATCH (n:Notes) SET n.b = $text", Map.of("text", large)).close();
      final long held = transaction.getHeldHeapBytes();
      assertThat(held).isGreaterThan(large.length());

      for (int i = 0; i < 50; i++)
        for (final String text : new String[] { "x", large + large }) {
          assertThatThrownBy(() -> {
            try (final ResultSet result = database.command("opencypher", change, Map.of("text", text))) {
              result.next();
            }
          }).isNotInstanceOf(HeapLimitExceededException.class);
          assertThat(transaction.getHeldHeapBytes()).as("read your writes %s, turn %d", readYourWrites, i).isEqualTo(held);
        }
      // Written again, the record is counted in place of what it was: not once more
      database.command("opencypher", "MATCH (n:Notes) SET n.b = $text", Map.of("text", large)).close();
      assertThat(transaction.getHeldHeapBytes()).isBetween(held - 1_000L, held + 1_000L);
      database.rollback();
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    }
    database.setReadYourWrites(true);
  }

  @Test
  void aLinkedRecordIsNotCountedWithTheOneThatLinksIt() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(8L);
    MutableDocument previous = null;
    for (int i = 0; i < 40; i++) {
      final MutableDocument linked = previous;
      final MutableDocument record = database.newVertex("Notes").set("a", (long) i);
      database.transaction(() -> {
        if (linked != null)
          record.set("left", linked, "right", linked);
        record.save();
        assertThat(((DatabaseInternal) database).getTransaction().getHeldHeapBytes()).isLessThan(MB);
      });
      previous = record;
    }
  }

  @Test
  void aWriteRefusedOutsideAStatementLeavesATransactionToRollBack() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(8L);

    database.begin();
    assertThatThrownBy(() -> createVertices("Notes", RECORDS)).isInstanceOf(HeapLimitExceededException.class);
    assertThat(QueryHeapBudget.getReservedBytes()).as("the transaction still holds what it wrote").isPositive();

    assertThatThrownBy(() -> database.commit()).isInstanceOf(TransactionException.class).hasMessageContaining("refused the heap");
    if (database.isTransactionActive())
      database.rollback();

    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    assertThat(database.countType("Notes", false)).isZero();
  }

  @Test
  void aRecordRefusedCanBeSavedInAnotherTransaction() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(8L);
    final List<MutableDocument> records = new ArrayList<>();

    database.begin();
    assertThatThrownBy(() -> {
      for (int i = 0; i < RECORDS; i++) {
        final MutableDocument record = database.newVertex("Notes").set("a", i);
        records.add(record);
        record.save();
      }
    }).isInstanceOf(HeapLimitExceededException.class);
    database.rollback();

    final MutableDocument refused = records.get(records.size() - 1);
    assertThat(refused.getIdentity()).isNull();
    database.transaction(refused::save);
    assertThat(database.countType("Notes", false)).isEqualTo(1);
  }

  @Test
  void aRefusedStatementIsTakenBackAndTheTransactionGoesOn() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(8L);

    database.begin();
    final MutableDocument first = database.newVertex("Notes").set("a", -1).save();
    assertThatThrownBy(() -> database.command("opencypher", CREATE_ALL).close()).isInstanceOf(HeapLimitExceededException.class);

    // WHAT IT HELD BEFORE THE STATEMENT FITS THE ALLOWANCE NOTHING IS RESERVED FOR
    assertThat(database.isTransactionActive()).isTrue();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();

    // GROWN BY A STATEMENT THAT WAS TAKEN BACK, THE RECORD IS COUNTED AGAIN WHEN ANOTHER ONE GROWS IT
    final RID rid = first.getIdentity();
    final String text = "x".repeat((int) MB);
    assertThatThrownBy(() -> database.command("sql", "UPDATE " + rid + " SET b = ?, c = ?", text, "x".repeat((int) (8 * MB))).close())
        .isInstanceOf(HeapLimitExceededException.class);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    database.command("sql", "UPDATE " + rid + " SET b = ?", text).close();
    assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(2 * MB);
    database.commit();

    assertThat(database.countType("Notes", false)).isEqualTo(1);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void aCommitIsNotRefused() {
    database.begin();
    createVertices("Keyed", 10_000);
    database.command("sql", "UPDATE Keyed SET a = a + 1000000").close();
    assertThat(QueryHeapBudget.getReservedBytes()).isGreaterThan(2 * MB);

    // THE BUDGET SHRINKS UNDER WHAT THE TRANSACTION HOLDS: NOTHING ITS COMMIT DOES ASKS FOR MORE
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
    database.commit();

    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    assertThat(database.countType("Keyed", false)).isEqualTo(10_000);
    try (final ResultSet result = database.query("sql", "SELECT FROM Keyed WHERE a = 1000042")) {
      assertThat(result.stream().count()).isEqualTo(1);
    }
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void aRefusedRestoreLeavesARecordToRestoreAgain() {
    final LocalBucket bucket = (LocalBucket) database.getSchema().getType("Notes").getBuckets(false).getFirst();
    int refused = 0;
    // Whatever asks for the heap that is not there: the pages of the record, or its place in the cache
    for (int chars = 200_000; chars < 1_200_000; chars += 40_000) {
      final String text = "x".repeat(chars);
      final RID[] rid = new RID[1];
      database.transaction(() -> rid[0] = database.newVertex("Notes").set("b", text).save(bucket.getName()).getIdentity());
      database.transaction(() -> rid[0].asVertex().delete());

      final MutableVertex again = database.newVertex("Notes").set("b", text);
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
      try {
        database.transaction(() -> ((DatabaseInternal) database).restoreRecord(again, bucket, rid[0].getPosition()));
      } catch (final HeapLimitExceededException e) {
        refused++;
        GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
        database.transaction(() -> ((DatabaseInternal) database).restoreRecord(again, bucket, rid[0].getPosition()));
      } finally {
        GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
      }
      assertThat(again.getIdentity()).isEqualTo(rid[0]);
    }
    assertThat(refused).isPositive();
  }

  /** The recovery writes the pages of the log through {@code TransactionManager.applyChanges}, as a replica does those it receives. */
  @Test
  void theLogOfALargeTransactionIsAppliedWhateverTheBudget() {
    database.transaction(() -> createVertices("Keyed", 20_000));
    ((DatabaseInternal) database).kill();

    database.close();
    final AtomicBoolean recovered = new AtomicBoolean();
    factory.registerCallback(DatabaseInternal.CALLBACK_EVENT.DB_NOT_CLOSED, () -> {
      recovered.set(true);
      return null;
    });

    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
    database = factory.open();
    assertThat(recovered).isTrue();

    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    assertThat(database.countType("Keyed", false)).isEqualTo(20_000);
    assertThat(count("SELECT count() AS total FROM Keyed")).isEqualTo(20_000);
  }

  @Test
  void aTransactionIsRefusedWhileOthersHoldTheBudgetAndServedOnceTheyReleaseIt() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(64L);
    // ALL OF THE BUDGET BUT HALF A MEGABYTE
    final QueryHeapTracker others = new QueryHeapTracker();
    others.charge(QueryHeapTracker.UNRESERVED_BYTES + QueryHeapBudget.getLimitBytes() - MB / 2, "other queries");
    try {
      assertThatThrownBy(() -> database.transaction(() -> createVertices("Notes", 10_000)))
          .isInstanceOf(QueryHeapBudgetExceededException.class);
      assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(others.getReservedBytes());
    } finally {
      others.close();
    }

    database.transaction(() -> createVertices("Notes", 10_000));
    assertThat(database.countType("Notes", false)).isEqualTo(10_000);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void aStatementAndItsTransactionTooLargeTogetherAreNotToldToRetry() {
    database.transaction(() -> createVertices("Notes", 20_000));
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(12L);

    // NEITHER THE ROWS NOR THE WRITES NEED THE WHOLE BUDGET, BUT TOGETHER THEY DO, AND NOTHING ELSE RUNS THAT COULD GIVE IT BACK
    assertThatThrownBy(() -> database.transaction(
        () -> database.command("sql", "UPDATE Notes SET b = 1 RETURN AFTER").close()))
        .isInstanceOf(HeapLimitExceededException.class);
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
  }

  @Test
  void theIndexEntriesOfATransactionAreCounted() {
    database.begin();
    database.transaction(() -> createVertices("Notes", 20_000));
    final long records = QueryHeapBudget.getReservedBytes();
    database.rollback();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();

    database.begin();
    createVertices("Keyed", 20_000);
    final long recordsAndEntries = QueryHeapBudget.getReservedBytes();
    database.commit();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();

    assertThat(records).isGreaterThan(5 * MB);
    assertThat(recordsAndEntries).isGreaterThan(records + 3 * MB);
  }

  @Test
  void aTransactionIsNotCountedWhileTheBudgetIsDisabled() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(0L);

    database.begin();
    database.command("opencypher", CREATE_ALL).close();
    assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    database.commit();

    assertThat(database.countType("Notes", false)).isEqualTo(RECORDS);
  }

  private long countWithB() {
    try (final ResultSet result = database.query("sql", "SELECT count(*) AS c FROM Notes WHERE b IS NOT NULL")) {
      return result.next().<Long>getProperty("c");
    }
  }

  @Test
  void anIndexBuildCommitsLargeRecordsEarlier() {
    // THE FIRST ONE HAS SO LITTLE ROOM THAT A BATCH OF A FEW MB IS TOO LARGE ALREADY
    for (final long budget : new long[] { 3L, 32L }) {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
      final String typeName = "Texts" + budget;
      database.getSchema().createDocumentType(typeName).createProperty("text", Type.STRING);
      for (int batch = 0; batch < 10; batch++) {
        final int from = batch * 300;
        database.transaction(() -> {
          for (int i = from; i < from + 300; i++) {
            final StringBuilder text = new StringBuilder();
            for (int word = 0; word < 60; word++)
              text.append('w').append(i * 60 + word).append(' ');
            database.newDocument(typeName).set("text", text.toString()).save();
          }
        });
      }
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budget);

      // FEWER RECORDS THAN ONE BATCH OF THE BUILD, MORE ENTRIES THAN THE BUDGET
      database.command("sql", "CREATE INDEX ON " + typeName + " (text) FULL_TEXT").close();

      assertThat(count("SELECT count(*) AS total FROM " + typeName + " WHERE SEARCH_INDEX('" + typeName + "[text]', 'w179999') = true"))
          .isEqualTo(1);
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    }
  }

  @Test
  void anAsynchronousLoadCommitsLargeRecordsEarlier() {
    database.async().setParallelLevel(8);
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(24L);
    final List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
    database.async().onError(errors::add);

    final String content = "x".repeat(20_000);
    for (int i = 0; i < 4_000; i++)
      database.async().createRecord(database.newVertex("Notes").set("a", i, "b", content), null);
    database.async().waitCompletion();

    assertThat(errors).isEmpty();
    assertThat(database.countType("Notes", false)).isEqualTo(4_000);
  }

  @Test
  void aGraphBatchCommitsEarlierWhateverItsCount() {
    database.getSchema().createEdgeType("Links");
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(16L);

    final int vertices = 60_000;
    final int edges = 60_000;
    // NOT PARALLEL, THEN ONE WORKER, THEN TWO
    for (final int workers : new int[] { 0, 1, 2 }) {
      final boolean parallel = workers > 0;
      if (parallel)
        database.async().setParallelLevel(workers);
      final RID[] rids = new RID[vertices];
      try (final GraphBatch batch = ((DatabaseInternal) database).batch().withParallelFlush(parallel).withExpectedEdgeCount(edges).build()) {
        for (int from = 0; from < vertices; from += 2_000) {
          final RID[] created = batch.createVertices("Notes", 2_000);
          System.arraycopy(created, 0, rids, from, created.length);
        }
        for (int i = 0; i < edges; i++)
          batch.newEdge(rids[(int) (i * 7919L % vertices)], "Links", rids[(int) (i * 104_729L % vertices)]);
      }
    }

    assertThat(database.countType("Links", false)).isEqualTo(edges * 3L);
    assertThat(count("SELECT sum(out('Links').size()) AS total FROM Notes")).isEqualTo(edges * 3L);
    assertThat(count("SELECT sum(in('Links').size()) AS total FROM Notes")).isEqualTo(edges * 3L);
  }

  /** Many small transactions fill the pages one after the other: each one used to leave its last page almost empty. */
  @Test
  void aGraphBatchCutInSmallTransactionsWritesNoMorePages() {
    database.getSchema().createVertexType("Whole", 1);
    database.getSchema().createVertexType("Cut", 1);
    database.getSchema().buildEdgeType().withName("Links").withLightweight(true).create();
    database.async().setParallelLevel(4);

    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(0L);
    final int whole = edgePagesOfALoad("Whole", false);
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(64L);
    final int cut = edgePagesOfALoad("Cut", true);

    assertThat(whole).isPositive();
    assertThat(cut).as("pages of the edge lists, %d in one transaction per flush", whole).isLessThan(whole * 2);
  }

  private int edgePagesOfALoad(final String typeName, final boolean parallel) {
    final int vertices = 10_000;
    final SplittableRandom random = new SplittableRandom(42);
    try (final GraphBatch batch = ((DatabaseInternal) database).batch().withLightEdges(true).withParallelFlush(parallel)
        .withBatchSize(100_000).build()) {
      final RID[] rids = batch.createVertices(typeName, vertices);
      for (int i = 0; i < 400_000; i++)
        batch.newEdge(rids[random.nextInt(vertices)], "Links", rids[random.nextInt(vertices)]);
    }
    int pages = 0;
    for (final Bucket bucket : database.getSchema().getBuckets())
      if (bucket.getName().startsWith(typeName) && bucket.getName().endsWith("_edges"))
        pages += ((LocalBucket) bucket).getTotalPages();
    return pages;
  }

  private long count(final String query) {
    try (final ResultSet result = database.query("sql", query)) {
      return ((Number) result.next().getProperty("total")).longValue();
    }
  }

  private void createVertices(final String typeName, final int total) {
    for (int i = 0; i < total; i++)
      database.newVertex(typeName).set("a", (long) i).save();
  }
}
