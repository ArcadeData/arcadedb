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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Issue #13430: the refresh a continuous aggregate is owed by a TIMESERIES sample written in a transaction (#10687) when the
 * transaction is rolled back where the refresh cannot run: by a thread that does not carry the transaction, or inside a statement
 * asked to stop. The sample stays stored (#7410), so the aggregate has to count it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13430OwedRefreshTest extends TestHelper {
  private static final String TYPE       = "X13430";
  private static final String AGGREGATE  = "agg13430";
  private static final String DEFINITION =
      "SELECT h, ts.timeBucket('1m', ts) AS b, count(*) AS c, sum(v) AS s FROM " + TYPE + " GROUP BY h, b";

  /** The one bucket of the aggregate: every sample of the tests has the same tag and falls in the same minute. */
  private record Totals(long count, double sum) {
  }

  @BeforeEach
  void createSourceAndAggregate() {
    database.command("sql", "CREATE TIMESERIES TYPE " + TYPE + " TIMESTAMP ts TAGS (h STRING) FIELDS (v DOUBLE) SHARDS 1");
    database.command("sql", insertSample(1000, 1.0));
    database.command("sql", "CREATE CONTINUOUS AGGREGATE " + AGGREGATE + " AS " + DEFINITION);
    assertThat(aggregateTotals()).isEqualTo(new Totals(1, 1.0));
  }

  /** What the end of a protocol session by another thread than its worker does: the refresh runs on the database's own thread. */
  @Test
  void theRefreshOfATransactionRolledBackByAnotherThreadRunsInTheBackground() throws Exception {
    final AtomicReference<TransactionContext> tx = new AtomicReference<>();
    onWorker("issue13430-insert", () -> {
      final DatabaseInternal db = (DatabaseInternal) database;
      DatabaseContext.INSTANCE.init(db);
      try {
        db.begin();
        db.command("sql", insertSample(2000, 10.0));
        tx.set(db.getTransaction());
      } finally {
        DatabaseContext.INSTANCE.removeContext(db.getDatabasePath());
      }
    });
    assertThat(aggregateTotals()).as("the refresh waits for the end of the transaction").isEqualTo(new Totals(1, 1.0));

    final AtomicReference<Runnable> owed = new AtomicReference<>();
    onWorker("issue13430-rollback", () -> owed.set(tx.get().rollbackTakingOwedCallbacks()));
    assertThat(owed.get()).isNotNull();
    assertThat(aggregateTotals()).as("not refreshed by the thread that rolled back").isEqualTo(new Totals(1, 1.0));

    final LocalSchema schema = database.getSchema().getEmbedded();
    assertThat(schema.hasOwedWorkInBackground()).isFalse();
    final AtomicBoolean owedWhileRunning = new AtomicBoolean();
    final AtomicBoolean done = new AtomicBoolean();
    assertThat(schema.runOwedInBackground(() -> {
      owedWhileRunning.set(schema.hasOwedWorkInBackground());
      owed.get().run();
    }, () -> done.set(true))).isTrue();

    await().atMost(30, TimeUnit.SECONDS).untilTrue(done);
    assertThat(owedWhileRunning).as("the database says work is owed until it has run").isTrue();
    assertThat(schema.hasOwedWorkInBackground()).isFalse();
    assertThat(definingQueryTotals()).isEqualTo(new Totals(2, 11.0));
    assertThat(aggregateTotals()).as("the sample the rollback left stored is counted").isEqualTo(new Totals(2, 11.0));
  }

  /**
   * A statement asked to stop fails and its transaction is rolled back while the statement is still the current one of the thread:
   * the commit of the refresh was refused as the commit of a terminated statement, logged, and never run again.
   */
  @Test
  void theRefreshOwedByARollbackInsideATerminatedStatementStillRuns() {
    final RunningQueryRegistry registry = new RunningQueryRegistry();
    database.begin();
    try (final RunningQuery statement = registry.register(database.getName(), "admin", "test", null, null, RunningQuery.Client.NONE)) {
      database.command("sql", insertSample(2000, 10.0));
      assertThat(statement.terminate("admin")).isTrue();
      database.rollback();
    }

    assertThat(definingQueryTotals()).isEqualTo(new Totals(2, 11.0));
    await().atMost(30, TimeUnit.SECONDS).untilAsserted(
        () -> assertThat(aggregateTotals()).as("the sample the terminated statement left stored is counted").isEqualTo(new Totals(2, 11.0)));
  }

  /**
   * The work waits between the rollback and the background thread, and the schema can change meanwhile: an aggregate dropped since
   * is owed nothing, and the type that took the name of its backing type is not written to.
   */
  @Test
  void theRefreshOwedToAnAggregateDroppedSinceWritesNothing() throws Exception {
    final Runnable owed = owedByARolledBackSample();

    database.command("sql", "DROP CONTINUOUS AGGREGATE " + AGGREGATE);
    database.command("sql", "CREATE DOCUMENT TYPE " + AGGREGATE);
    database.transaction(() -> database.command("sql", "INSERT INTO " + AGGREGATE + " SET h = 'a', b = 0, c = 99, s = 99.0"));

    owed.run();

    assertThat(database.getSchema().existsContinuousAggregate(AGGREGATE)).isFalse();
    assertThat(aggregateTotals()).as("the record of the type that reused the name is left as it was").isEqualTo(new Totals(99, 99.0));
  }

  /** An aggregate created again under the same name is the one refreshed, by its own definition and from its own watermark. */
  @Test
  void theRefreshOwedToAnAggregateCreatedAgainRefreshesTheNewOne() throws Exception {
    final Runnable owed = owedByARolledBackSample();

    database.command("sql", "DROP CONTINUOUS AGGREGATE " + AGGREGATE);
    database.command("sql", "CREATE CONTINUOUS AGGREGATE " + AGGREGATE + " AS " + DEFINITION);
    assertThat(aggregateTotals()).isEqualTo(new Totals(2, 11.0));

    owed.run();

    assertThat(definingQueryTotals()).isEqualTo(new Totals(2, 11.0));
    assertThat(aggregateTotals()).as("refreshed once, as the aggregate it is now").isEqualTo(new Totals(2, 11.0));
  }

  /** A closed database takes no work: the caller is told, and nothing is left running behind the close. */
  @Test
  void aClosedDatabaseRefusesTheWork() {
    final LocalSchema schema = database.getSchema().getEmbedded();
    final AtomicBoolean ran = new AtomicBoolean();
    final AtomicBoolean done = new AtomicBoolean();
    database.close();
    try {
      assertThat(schema.runOwedInBackground(() -> ran.set(true), () -> done.set(true))).isFalse();
      assertThat(ran).isFalse();
      assertThat(done).isFalse();
    } finally {
      reopenDatabase();
    }
  }

  /** Writes a sample in a transaction on one thread, rolls it back on another, and answers the work the rollback handed back. */
  private Runnable owedByARolledBackSample() throws InterruptedException {
    final AtomicReference<TransactionContext> tx = new AtomicReference<>();
    onWorker("issue13430-insert", () -> {
      final DatabaseInternal db = (DatabaseInternal) database;
      DatabaseContext.INSTANCE.init(db);
      try {
        db.begin();
        db.command("sql", insertSample(2000, 10.0));
        tx.set(db.getTransaction());
      } finally {
        DatabaseContext.INSTANCE.removeContext(db.getDatabasePath());
      }
    });
    final AtomicReference<Runnable> owed = new AtomicReference<>();
    onWorker("issue13430-rollback", () -> owed.set(tx.get().rollbackTakingOwedCallbacks()));
    assertThat(owed.get()).isNotNull();
    return owed.get();
  }

  private static void onWorker(final String name, final Runnable work) throws InterruptedException {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread worker = new Thread(() -> {
      try {
        work.run();
      } catch (final Throwable e) {
        failure.set(e);
      }
    }, name);
    worker.start();
    worker.join();
    assertThat(failure.get()).isNull();
  }

  private Totals aggregateTotals() {
    return totals("SELECT c, s FROM " + AGGREGATE);
  }

  private Totals definingQueryTotals() {
    return totals(DEFINITION);
  }

  private Totals totals(final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      assertThat(rs.hasNext()).as(query).isTrue();
      final Result row = rs.next();
      assertThat(rs.hasNext()).as("one bucket: %s", query).isFalse();
      return new Totals(((Number) row.getProperty("c")).longValue(), ((Number) row.getProperty("s")).doubleValue());
    }
  }

  private static String insertSample(final long ts, final double value) {
    return "INSERT INTO " + TYPE + " SET ts = " + ts + ", h = 'a', v = " + value;
  }
}
