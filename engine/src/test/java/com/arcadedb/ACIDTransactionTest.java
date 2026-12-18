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
package com.arcadedb;

import com.arcadedb.database.*;
import com.arcadedb.database.bucketselectionstrategy.ThreadBucketSelectionStrategy;
import com.arcadedb.engine.Dictionary;
import com.arcadedb.engine.WALException;
import com.arcadedb.engine.WALFile;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.Index;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

@Tag("slow")
class ACIDTransactionTest extends TestHelper {
  @Test
  void asyncTX() {
    final Database db = database;

    db.async().setTransactionSync(WALFile.FlushType.YES_NOMETADATA);
    db.async().setTransactionUseWAL(true);
    db.async().setCommitEvery(1);

    final int TOT = 1000;

    final AtomicInteger total = new AtomicInteger(0);

    try {
      for (; total.get() < TOT; total.incrementAndGet()) {
        final MutableDocument v = db.newDocument("V");
        v.set("id", total.get());
        v.set("name", "Crash");
        v.set("surname", "Test");

        db.async().createRecord(v, null);
      }

      db.async().waitCompletion();

    } catch (final TransactionException e) {
      assertThat(e.getCause() instanceof IOException).isTrue();
    }

    ((DatabaseInternal) db).kill();

    verifyWALFilesAreStillPresent();

    verifyDatabaseWasNotClosedProperly();

    database.transaction(() -> assertThat(database.countType("V", true)).isEqualTo(TOT));
  }

  /**
   * Creates an index while asynchronous inserts of the very records it has to cover are in flight, then crashes.
   * <p>
   * This used to be {@code indexCreationWhileAsyncMustFail} and expected a {@link NeedRetryException} from the
   * creation. That expectation has been dead for a long time - {@code TypeIndexBuilder.create()} drains the async
   * executor before building instead of refusing - so the {@code catch} was never entered and the test asserted
   * nothing about the index at all: only the record count, which an EMPTY index satisfies just as well as a complete
   * one. That is exactly what issue #6281 found it hiding, so what it checks now is the index (see
   * {@link com.arcadedb.index.Issue6281AsyncBatchIndexBuildTest} for the barrier itself).
   */
  @Test
  void indexCreatedWhileAsyncInsertsAreInFlightSurvivesACrash() {
    final Database db = database;

    final int TOT = 100;

    final AtomicInteger total = new AtomicInteger(0);

    try {
      db.async().setParallelLevel(2);
      for (; total.get() < TOT; total.incrementAndGet()) {
        final MutableDocument v = db.newDocument("V");
        v.set("id", total.get());
        v.set("name", "Crash");
        v.set("surname", "Test");

        db.async().createRecord(v, null);
      }

      // The records are still being written asynchronously here: the creation must WAIT for them, not race them.
      database.getSchema().getType("V").createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");

      db.async().waitCompletion();

    } catch (final TransactionException e) {
      assertThat(e.getCause() instanceof IOException).isTrue();
    }

    ((DatabaseInternal) db).kill();

    verifyWALFilesAreStillPresent();

    verifyDatabaseWasNotClosedProperly();

    database.transaction(() -> {
      assertThat(database.countType("V", true)).isEqualTo(TOT);

      // The index has to have survived the crash covering EVERY record: a build that ran ahead of the async commits
      // leaves an index that is readable, healthy and empty, and every lookup below then silently answers nothing.
      final Index index = database.getSchema().getIndexByName("V[id]");
      assertThat(index.countEntries()).as("the index must cover every asynchronously inserted record").isEqualTo(TOT);

      for (int i = 0; i < TOT; i++)
        try (final ResultSet rs = database.query("sql", "select from V where id = ?", i)) {
          assertThat(rs.hasNext()).as("record id " + i + " must be reachable through the index").isTrue();
          assertThat(rs.next().<Integer>getProperty("id")).isEqualTo(i);
        }
    });
  }

  @Test
  void databaseInternals() {
    assertThat(database.getStats()).isNotNull();
    assertThat(database.getCurrentUserName()).isNull();
  }

  @Test
  void crashDuringTx() {
    final Database db = database;
    db.begin();
    try {
      final MutableDocument v = db.newDocument("V");
      v.set("id", 0);
      v.set("name", "Crash");
      v.set("surname", "Test");
      v.save();

    } finally {
      ((DatabaseInternal) db).kill();
    }

    verifyDatabaseWasNotClosedProperly();

    database.transaction(() -> assertThat(database.countType("V", true)).isEqualTo(0));
  }

  @Test
  void iOExceptionAfterWALIsWritten() throws IOException {
    iOExceptionAfterWALIsWritten(false);
  }

  /**
   * The same crash, with the dictionary's header page not on disk when the process dies, which the flush thread decides
   * (issue #11998). The reopen then writes that page in a transaction of its own, before the WAL is replayed, so a callback
   * left registered on the factory failed the reopen itself. Emptying the file stands for the page the flush never wrote, as
   * in RecoveryDictionaryPagesNotFlushedTest: the WAL still holds the dictionary's pages, so the replay restores the names
   * and the crashed row. The commits the open makes are counted, so the variant cannot go on passing after the open stopped
   * writing that page, which is the one thing it exists to cover.
   */
  @Test
  void iOExceptionAfterWALIsWrittenBeforeTheDictionaryPageReachedTheDisk() throws IOException {
    iOExceptionAfterWALIsWritten(true);
  }

  private void iOExceptionAfterWALIsWritten(final boolean dictionaryPageLost) throws IOException {
    final Database db = database;
    // The injected failure has to reach the commit as the WALException of an inline WAL write. With the group commit the write is
    // deferred past the publication of the pages and its failure fences the database instead. The fixture's txWalFlush=2 reaches
    // the threads that already committed since issue #15265, and that turns the group commit on
    db.getConfiguration().setValue(GlobalConfiguration.TX_WAL_GROUP_COMMIT, false);
    db.begin();

    final Callable<Void> callback = () -> {
      throw new IOException("Test IO Exception");
    };

    try {
      final MutableDocument v = db.newDocument("V");
      v.set("id", 0);
      v.set("name", "Crash");
      v.set("surname", "Test");
      v.save();

      ((DatabaseInternal) db).registerCallback(DatabaseInternal.CALLBACK_EVENT.TX_AFTER_WAL_WRITE, callback);

      db.commit();

      fail("Expected commit to fail");

    } catch (final TransactionException e) {
      assertThat(e.getCause() instanceof WALException).isTrue();
    }
    ((DatabaseInternal) db).kill();
    // The callbacks belong to the factory the reopen goes through: one left registered fails any commit the open makes (#11998)
    ((DatabaseInternal) db).unregisterCallback(DatabaseInternal.CALLBACK_EVENT.TX_AFTER_WAL_WRITE, callback);

    verifyWALFilesAreStillPresent();

    final AtomicInteger commitsOfTheOpen = new AtomicInteger(0);
    final Callable<Void> commitCounter = () -> {
      commitsOfTheOpen.incrementAndGet();
      return null;
    };

    if (dictionaryPageLost) {
      emptyTheDictionaryFile();
      factory.registerCallback(DatabaseInternal.CALLBACK_EVENT.TX_AFTER_WAL_WRITE, commitCounter);
    }

    try {
      verifyDatabaseWasNotClosedProperly();
    } finally {
      if (dictionaryPageLost)
        ((DatabaseInternal) database).unregisterCallback(DatabaseInternal.CALLBACK_EVENT.TX_AFTER_WAL_WRITE, commitCounter);
    }

    if (dictionaryPageLost)
      assertThat(commitsOfTheOpen.get()).as("the open wrote the dictionary's header page in a transaction of its own").isPositive();

    database.transaction(() -> assertThat(database.countType("V", true)).isEqualTo(1));
  }

  @Test
  void asyncIOExceptionAfterWALIsWrittenLastRecords() {
    final Database db = database;

    final AtomicInteger errors = new AtomicInteger(0);

    db.async().setTransactionSync(WALFile.FlushType.YES_NOMETADATA);
    db.async().setTransactionUseWAL(true);
    db.async().setCommitEvery(1);
    db.async().onError(exception -> errors.incrementAndGet());

    final int TOT = 1000;

    final AtomicInteger total = new AtomicInteger(0);
    final AtomicInteger commits = new AtomicInteger(0);

    final Callable<Void> callback = new Callable<>() {
      @Override
      public Void call() throws IOException {
        if (commits.incrementAndGet() > TOT - 1) {
          LogManager.instance().log(this, Level.INFO, "TEST: Causing IOException at commit %d...", commits.get());
          throw new IOException("Test IO Exception");
        }
        return null;
      }
    };

    try {
      ((DatabaseInternal) db).registerCallback(DatabaseInternal.CALLBACK_EVENT.TX_AFTER_WAL_WRITE, callback);

      for (; total.get() < TOT; total.incrementAndGet()) {
        final MutableDocument v = db.newDocument("V");
        v.set("id", 0);
        v.set("name", "Crash");
        v.set("surname", "Test");

        db.async().createRecord(v, null);
      }

      db.async().waitCompletion();

      assertThat(errors.get()).isEqualTo(1);

    } catch (final TransactionException e) {
      assertThat(e.getCause() instanceof IOException).isTrue();
    }
    ((DatabaseInternal) db).kill();
    ((DatabaseInternal) db).unregisterCallback(DatabaseInternal.CALLBACK_EVENT.TX_AFTER_WAL_WRITE, callback);

    verifyWALFilesAreStillPresent();

    verifyDatabaseWasNotClosedProperly();

    database.transaction(() -> assertThat(database.countType("V", true)).isEqualTo(TOT));
  }

  @Test
  @Tag("slow")
  void asyncIOExceptionAfterWALIsWrittenManyRecords() {
    final Database db = database;

    final int TOT = 100000;

    final AtomicInteger total = new AtomicInteger(0);
    final AtomicInteger errors = new AtomicInteger(0);

    db.async().setTransactionSync(WALFile.FlushType.YES_NOMETADATA);
    assertThat(db.async().getTransactionSync()).isEqualTo(WALFile.FlushType.YES_NOMETADATA);

    db.async().setTransactionUseWAL(true);
    assertThat(db.async().isTransactionUseWAL()).isTrue();

    db.async().setCommitEvery(1000000);
    assertThat(db.async().getCommitEvery()).isEqualTo(1000000);

    db.async().setBackPressure(1);
    assertThat(db.async().getBackPressure()).isEqualTo(1);

    db.async().onError(exception -> errors.incrementAndGet());

    final Callable<Void> callback = () -> {
      if (total.incrementAndGet() > TOT - 10)
        throw new IOException("Test IO Exception");
      return null;
    };

    try {

      ((DatabaseInternal) db).registerCallback(DatabaseInternal.CALLBACK_EVENT.TX_AFTER_WAL_WRITE, callback);

      for (; total.get() < TOT; total.incrementAndGet()) {
        final MutableDocument v = db.newDocument("V");
        v.set("id", 0);
        v.set("name", "Crash");
        v.set("surname", "Test");

        db.async().createRecord(v, null);
      }

      db.async().waitCompletion();

      assertThat(errors.get() > 0).isTrue();

    } catch (final TransactionException e) {
      assertThat(e.getCause() instanceof IOException).isTrue();
    }
    ((DatabaseInternal) db).kill();

    ((DatabaseInternal) db).unregisterCallback(DatabaseInternal.CALLBACK_EVENT.TX_AFTER_WAL_WRITE, callback);

    verifyWALFilesAreStillPresent();

    verifyDatabaseWasNotClosedProperly();

    database.transaction(() -> assertThat(database.countType("V", true)).isEqualTo(TOT));
  }

  @Test
  void multiThreadConcurrentTransactions() {
    database.transaction(() -> {
      final DocumentType type = database.getSchema().buildDocumentType().withName("Stock").withTotalBuckets(32).create();
      type.createProperty("symbol", Type.STRING);
      type.createProperty("date", Type.DATETIME);
      type.createProperty("history", Type.LIST);
      type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "symbol", "date");

      final DocumentType type2 = database.getSchema().buildDocumentType().withName("Aggregate").withTotalBuckets(1).create();
      type2.createProperty("volume", Type.LONG);
    });

    final int TOT_STOCKS = 100;
    final int TOT_DAYS = 150;
    final int TOT_MINS = 400;

    final Calendar startingDay = Calendar.getInstance();
    for (int i = 0; i < TOT_DAYS; ++i)
      startingDay.add(Calendar.DAY_OF_YEAR, -1);

    final AtomicInteger errors = new AtomicInteger();

    for (int stockId = 0; stockId < TOT_STOCKS; ++stockId) {
      final int id = stockId;

      database.async().transaction(() -> {
        try {
          final Calendar now = Calendar.getInstance();
          now.setTimeInMillis(startingDay.getTimeInMillis());

          for (int i = 0; i < TOT_DAYS; ++i) {
            final MutableDocument stock = database.newDocument("Stock");

            stock.set("symbol", "" + id);
            stock.set("date", now.getTimeInMillis());

            final List<Document> history = new ArrayList<>();
            for (int e = 0; e < TOT_MINS; ++e) {
              final MutableDocument embedded = ((DatabaseInternal) database).newEmbeddedDocument(null, "Aggregate");
              embedded.set("volume", 1_000_000L);
              history.add(embedded);
            }

            stock.set("history", history);
            stock.save();

            now.add(Calendar.DAY_OF_YEAR, +1);
          }

        } catch (final Exception e) {
          errors.incrementAndGet();
          System.err.printf("\nError on saving stockId=%d", id);
          e.printStackTrace(System.err);
        }
      });
    }

    database.async().waitCompletion();

    assertThat(errors.get()).isEqualTo(0);

    database.transaction(() -> {
      assertThat(database.countType("Stock", true)).isEqualTo(TOT_STOCKS * TOT_DAYS);
      assertThat(database.countType("Aggregate", true)).isEqualTo(0);

      final Calendar now = Calendar.getInstance();
      now.setTimeInMillis(startingDay.getTimeInMillis());

      for (int i = 0; i < TOT_DAYS; ++i) {
        for (int stockId = 0; stockId < TOT_STOCKS; ++stockId) {
          final ResultSet result = database.query("sql", "select from Stock where symbol = ? and date = ?", "" + stockId,
              now.getTimeInMillis());
          assertThat((Iterator<? extends Result>) result).isNotNull();
          assertThat(result.hasNext()).withFailMessage("Cannot find stock=" + stockId + " date=" + now.getTimeInMillis()).isTrue();
        }
        now.add(Calendar.DAY_OF_YEAR, +1);
      }
    });
  }

  @Test
  @Tag("slow")
  void asyncEdges() {
    final Database db = database;

    final int TOT = 10000;

    final AtomicInteger total = new AtomicInteger(0);
    final AtomicInteger errors = new AtomicInteger(0);

    db.async().setTransactionSync(WALFile.FlushType.YES_NOMETADATA);
    assertThat(db.async().getTransactionSync()).isEqualTo(WALFile.FlushType.YES_NOMETADATA);

    db.async().setTransactionUseWAL(true);
    assertThat(db.async().isTransactionUseWAL()).isTrue();

    db.async().setCommitEvery(TOT);
    assertThat(db.async().getCommitEvery()).isEqualTo(TOT);

    db.async().setBackPressure(1);
    assertThat(db.async().getBackPressure()).isEqualTo(1);

    db.async().onError(exception -> errors.incrementAndGet());

    final VertexType type = database.getSchema().getOrCreateVertexType("Node");
    type.getOrCreateProperty("id", Type.STRING).getOrCreateIndex(Schema.INDEX_TYPE.LSM_TREE, true);
    type.setBucketSelectionStrategy(new ThreadBucketSelectionStrategy());

    database.getSchema().getOrCreateEdgeType("Arc");

    for (; total.get() < TOT; total.incrementAndGet()) {
      final MutableVertex v = db.newVertex("Node");
      v.set("id", total.get());
      v.set("name", "Crash");
      v.set("surname", "Test");
      db.async().createRecord(v, null);
    }
    db.async().waitCompletion();

    assertThat(errors.get()).isEqualTo(0);

    for (int i = 1; i < TOT; ++i) {
      db.async().newEdgeByKeys("Node", "id", i, "Node", "id", i - 1, false, "Arc", true, false, null, "id", i);
    }
    db.async().waitCompletion();

    assertThat(errors.get()).isEqualTo(0);

    ((DatabaseInternal) db).kill();

    verifyWALFilesAreStillPresent();

    verifyDatabaseWasNotClosedProperly();

    database.transaction(() -> assertThat(database.countType("Node", true)).isEqualTo(TOT));
    database.transaction(() -> assertThat(database.countType("Arc", true)).isEqualTo(TOT - 1));
  }

  @Test
  void exceptionInsideTransaction() {
    final Database db = database;

    final int TOT = 100;

    database.getSchema().getOrCreateVertexType("Node");

    final AtomicInteger thrownExceptions = new AtomicInteger(0);
    final AtomicInteger caughtExceptions = new AtomicInteger(0);
    final AtomicInteger committed = new AtomicInteger(0);

    final RID[] rid = new RID[1];

    database.transaction(() -> {
      final MutableVertex v = db.newVertex("Node");
      v.set("id", 0);
      v.set("name", "Exception(al)");
      v.set("surname", "Test");
      v.save();
      rid[0] = v.getIdentity();
    });

    final int CONCURRENT_THREADS = 4;

    // SPAWN ALL THE THREADS USING EXECUTORSERVICE
    final ExecutorService executorService = Executors.newFixedThreadPool(CONCURRENT_THREADS);
    final List<Future<?>> futures = new ArrayList<>();

    for (int i = 0; i < CONCURRENT_THREADS; i++) {
      Future<?> future = executorService.submit(() -> {
        for (int k = 0; k < TOT; ++k) {
          final int id = k;

          try {
            database.transaction(() -> {
              MutableVertex v = rid[0].asVertex().modify();
              v.set("id", id);
              v.save();

              if ((id + 1) % 100 == 0) {
                thrownExceptions.incrementAndGet();
                throw new RuntimeException("Test exception at " + id);
              }
            });
            committed.incrementAndGet();

          } catch (Exception e) {
            caughtExceptions.incrementAndGet();
          }
        }

      });
      futures.add(future);
    }

    // WAIT FOR ALL THE THREADS
    for (Future<?> future : futures) {
      try {
        future.get(120, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        LogManager.instance().log(this, Level.WARNING, "Thread interrupted while waiting for future", e);
      } catch (ExecutionException e) {
        LogManager.instance().log(this, Level.WARNING, "Execution exception in future", e);
      } catch (TimeoutException e) {
        LogManager.instance().log(this, Level.SEVERE, "Future timed out after 120 seconds", e);
        future.cancel(true);
      }
    }

    executorService.shutdown();
    try {
      if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
        executorService.shutdownNow();
      }
    } catch (InterruptedException e) {
      executorService.shutdownNow();
      Thread.currentThread().interrupt();
    }

    assertThat(database.countType("Node", true)).isEqualTo(1);

    assertThat(committed.get()).isGreaterThan(0);
    assertThat(thrownExceptions.get()).isGreaterThan(0);
    assertThat(caughtExceptions.get()).isGreaterThan(0);
    assertThat(committed.get() + caughtExceptions.get()).isEqualTo(TOT * CONCURRENT_THREADS);
  }

  @Test
  void deleteOverwriteCompositeKeyInTx() {
    database.transaction(() ->
        database.command("sqlscript", """
            CREATE VERTEX TYPE zone;
            CREATE PROPERTY zone.id STRING;
            CREATE VERTEX TYPE device;
            CREATE PROPERTY device.id STRING;
            CREATE EDGE TYPE zone_device;
            CREATE PROPERTY zone_device.from_id STRING;
            CREATE PROPERTY zone_device.to_id STRING;
            CREATE INDEX ON zone_device (from_id, to_id) UNIQUE;
            CREATE VERTEX zone SET id='zone1';
            CREATE VERTEX zone SET id='zone2';
            CREATE VERTEX device SET id='device1';
            CREATE EDGE zone_device FROM (SELECT FROM zone WHERE id='zone1') TO (SELECT FROM device WHERE id='device1') SET from_id='zone1', to_id='device1';
            """));

    database.transaction(() ->
      database.command("sqlscript", """
          DELETE FROM zone_device WHERE from_id='zone1' and to_id='device1';
          CREATE EDGE zone_device FROM (SELECT FROM zone WHERE id='zone2') TO (SELECT FROM device WHERE id='device1') SET from_id='zone2', to_id='device1';
          CREATE EDGE zone_device FROM (SELECT FROM zone WHERE id='zone1') TO (SELECT FROM device WHERE id='device1') SET from_id='zone1', to_id='device1';
          """));
  }

  private void verifyDatabaseWasNotClosedProperly() {
    final AtomicBoolean dbNotClosedCaught = new AtomicBoolean(false);

    database.close();
    factory.registerCallback(DatabaseInternal.CALLBACK_EVENT.DB_NOT_CLOSED, () -> {
      dbNotClosedCaught.set(true);
      return null;
    });

    database = factory.open();
    assertThat(dbNotClosedCaught.get()).isTrue();
  }

  private void verifyWALFilesAreStillPresent() {
    final File dbDir = new File(getDatabasePath());
    assertThat(dbDir.exists()).isTrue();
    assertThat(dbDir.isDirectory()).isTrue();
    final File[] files = dbDir.listFiles((dir, name) -> name.endsWith("wal"));
    assertThat(files.length > 0).isTrue();
  }

  /** The dictionary file as a kill leaves it when its header page was still queued for the flush thread: no page on disk. */
  private void emptyTheDictionaryFile() throws IOException {
    final File[] dictionaryFiles = new File(getDatabasePath()).listFiles((dir, name) -> name.endsWith("." + Dictionary.DICT_EXT));
    assertThat(dictionaryFiles).as("the fixture has a dictionary file").hasSize(1);
    try (final RandomAccessFile raf = new RandomAccessFile(dictionaryFiles[0], "rw")) {
      raf.setLength(0);
    }
  }

  @Override
  protected void beginTest() {
    GlobalConfiguration.TX_RETRIES.setValue(50);

    database.getConfiguration().setValue(GlobalConfiguration.TX_WAL_FLUSH, 2);

    database.transaction(() -> {
      if (!database.getSchema().existsType("V")) {
        final DocumentType v = database.getSchema().createDocumentType("V");

        v.createProperty("id", Integer.class);
        v.createProperty("name", String.class);
        v.createProperty("surname", String.class);
      }
    });
  }
}
