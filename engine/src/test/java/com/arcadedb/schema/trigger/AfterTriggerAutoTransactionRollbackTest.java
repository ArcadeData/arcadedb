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
package com.arcadedb.schema.trigger;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.event.AfterRecordCreateListener;
import com.arcadedb.event.AfterRecordDeleteListener;
import com.arcadedb.event.AfterRecordUpdateListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16240: a write through the Java API in an auto-transaction is rolled back when an AFTER trigger or listener fails, and
 * the implicit transaction never outlives the call.
 */
class AfterTriggerAutoTransactionRollbackTest extends TestHelper {
  @AfterEach
  void noTransactionIsLeft() {
    assertThat(database.isTransactionActive()).as("the implicit transaction ended with the call").isFalse();
    database.setAutoTransaction(false);
  }

  @Test
  void createDocumentIsRolledBack() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    failingTrigger("CREATE", "Doc");
    database.setAutoTransaction(true);

    assertThatThrownBy(() -> database.newDocument("Doc").set("n", 1).save()).isInstanceOf(TriggerExecutionException.class);

    assertStored("Doc", 0);
  }

  @Test
  void createVertexIsRolledBack() {
    database.command("sql", "CREATE VERTEX TYPE V");
    failingTrigger("CREATE", "V");
    database.setAutoTransaction(true);

    assertThatThrownBy(() -> database.newVertex("V").set("n", 1).save()).isInstanceOf(TriggerExecutionException.class);

    assertStored("V", 0);
  }

  @Test
  void updateIsRolledBack() {
    final RID rid = createDocument();
    failingTrigger("UPDATE", "Doc");
    database.setAutoTransaction(true);

    final Document document = rid.asDocument();
    assertThatThrownBy(() -> document.modify().set("n", 2).save()).isInstanceOf(TriggerExecutionException.class);

    database.transaction(() -> assertThat(rid.asDocument(true).getInteger("n")).isEqualTo(1));
  }

  @Test
  void deleteIsRolledBack() {
    final RID rid = createDocument();
    failingTrigger("DELETE", "Doc");
    database.setAutoTransaction(true);

    final Document document = rid.asDocument();
    assertThatThrownBy(document::delete).isInstanceOf(TriggerExecutionException.class);

    assertStored("Doc", 1);
  }

  @Test
  void restoreIsRolledBack() {
    final RID rid = createDocument();
    database.transaction(() -> rid.asDocument().delete());
    failingTrigger("CREATE", "Doc");
    database.setAutoTransaction(true);

    final DatabaseInternal db = (DatabaseInternal) database;
    final LocalBucket bucket = (LocalBucket) db.getSchema().getBucketById(rid.getBucketId());
    final MutableDocument shell = database.newDocument("Doc").set("n", 1);
    assertThatThrownBy(() -> db.restoreRecord(shell, bucket, rid.getPosition())).isInstanceOf(TriggerExecutionException.class);

    assertStored("Doc", 0);
  }

  @Test
  void failingListenerRollsBackTheUpdate() {
    final RID rid = createDocument();
    database.setAutoTransaction(true);
    final AfterRecordUpdateListener listener = record -> {
      throw new IllegalStateException("refused");
    };

    final MutableDocument document = rid.asDocument().modify();
    withUpdateListener(listener, () -> assertThatThrownBy(() -> document.set("n", 2).save()).isInstanceOf(IllegalStateException.class));
    assertValue(rid, 1);

    // the same object can be saved again once the listener does not fail
    document.set("n", 3).save();
    assertValue(rid, 3);
  }

  /** The rollback reloads the records of the transaction's cache only, which holds none without read-your-writes. */
  @Test
  void recordCanBeSavedAgainAfterARollbackWithoutReadYourWrites() {
    final RID rid = createDocument();
    database.setAutoTransaction(true);
    database.setReadYourWrites(false);
    try {
      final MutableDocument refusedByListener = rid.asDocument().modify();
      withUpdateListener(record -> {
        throw new IllegalStateException("refused");
      }, () -> assertThatThrownBy(() -> refusedByListener.set("n", 2).save()).isInstanceOf(IllegalStateException.class));
      assertThat(refusedByListener.getInteger("n")).isEqualTo(1);
      refusedByListener.set("n", 3).save();
      assertValue(rid, 3);

      final MutableDocument refusedByCommit = rid.asDocument().modify();
      withUpdateListener(record -> doom(),
          () -> assertThatThrownBy(() -> refusedByCommit.set("n", 4).save()).isInstanceOf(TransactionException.class));
      refusedByCommit.set("n", 5).save();
      assertValue(rid, 5);
    } finally {
      database.setReadYourWrites(true);
    }
  }

  /** The delete takes the record out of the transaction's cache, so the rollback does not reload it. */
  @Test
  void recordCanBeSavedAgainAfterAListenerDeletedItAndFailed() {
    final RID rid = createDocument();
    database.setAutoTransaction(true);

    final MutableDocument document = rid.asDocument().modify();
    withUpdateListener(record -> {
      record.delete();
      throw new IllegalStateException("refused");
    }, () -> assertThatThrownBy(() -> document.set("n", 2).save()).isInstanceOf(IllegalStateException.class));
    assertValue(rid, 1);

    document.set("n", 3).save();
    assertValue(rid, 3);
  }

  @Test
  void updateListenerWritesInTheSameTransaction() {
    final RID rid = createDocument();
    database.command("sql", "CREATE DOCUMENT TYPE Log");
    database.setAutoTransaction(true);

    withUpdateListener(record -> {
      database.newDocument("Log").set("n", 1).save();
      throw new IllegalStateException("refused");
    }, () -> assertThatThrownBy(() -> rid.asDocument().modify().set("n", 2).save()).isInstanceOf(IllegalStateException.class));
    assertValue(rid, 1);
    assertStored("Log", 0);

    withUpdateListener(record -> database.newDocument("Log").set("n", 1).save(), () -> rid.asDocument().modify().set("n", 2).save());
    assertValue(rid, 2);
    assertStored("Log", 1);
  }

  @Test
  void updateListenerSavesTheSameRecordAgain() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.n INTEGER");
    database.command("sql", "CREATE INDEX ON Doc (n) UNIQUE");
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Doc").set("n", 1).save().getIdentity());
    database.setAutoTransaction(true);

    final AtomicInteger calls = new AtomicInteger();
    withUpdateListener(record -> {
      if (calls.incrementAndGet() == 1)
        ((MutableDocument) record).set("n", 3).save();
    }, () -> rid[0].asDocument().modify().set("n", 2).save());

    assertValue(rid[0], 3);
    for (int n = 1; n <= 3; n++)
      assertThat(database.lookupByKey("Doc", "n", n).hasNext()).as("index entry of %d", n).isEqualTo(n == 3);
  }

  @Test
  void staleUpdateIsRefusedBeforeTheListeners() throws Exception {
    final RID rid = createDocument();
    database.setAutoTransaction(true);
    final MutableDocument saved = rid.asDocument().modify();
    final MutableDocument discarded = rid.asDocument().modify();

    final Thread other = new Thread(() -> database.transaction(() -> rid.asDocument(true).modify().set("n", 5).save()));
    other.start();
    other.join(60_000);
    assertThat(other.isAlive()).isFalse();

    final AtomicInteger calls = new AtomicInteger();
    withUpdateListener(record -> calls.incrementAndGet(), () -> {
      assertThatThrownBy(() -> saved.set("n", 2).save()).isInstanceOf(ConcurrentModificationException.class);
      assertThatThrownBy(() -> ((DatabaseInternal) database).updateRecordWithEventsNoLock(discarded.set("n", 2), true))
          .isInstanceOf(ConcurrentModificationException.class);
    });

    assertThat(calls.get()).isZero();
    assertValue(rid, 5);
  }

  @Test
  void updateThatDiscardsTheRecordIsRolledBack() {
    final RID rid = createDocument();
    database.setAutoTransaction(true);
    final DatabaseInternal db = (DatabaseInternal) database;

    withUpdateListener(record -> {
      throw new IllegalStateException("refused");
    }, () -> assertThatThrownBy(() -> db.updateRecordWithEventsNoLock(rid.asDocument().modify().set("n", 2), true))
        .isInstanceOf(IllegalStateException.class));
    assertValue(rid, 1);

    assertThat(db.updateRecordWithEventsNoLock(rid.asDocument().modify().set("n", 2), true)).isTrue();
    assertValue(rid, 2);
  }

  /** A listener that dooms the transaction and returns: the commit is refused, and the transaction must not stay open. */
  @Test
  void refusedCommitLeavesNoTransactionOpen() {
    final RID rid = createDocument();
    database.setAutoTransaction(true);

    final AfterRecordCreateListener onCreate = record -> doom();
    database.getEvents().registerListener(onCreate);
    try {
      assertThatThrownBy(() -> database.newDocument("Doc").set("n", 2).save()).isInstanceOf(TransactionException.class);
      assertThat(database.isTransactionActive()).as("after the create").isFalse();
    } finally {
      database.getEvents().unregisterListener(onCreate);
    }

    withUpdateListener(record -> doom(),
        () -> assertThatThrownBy(() -> rid.asDocument().modify().set("n", 2).save()).isInstanceOf(TransactionException.class));
    assertThat(database.isTransactionActive()).as("after the update").isFalse();

    final AfterRecordDeleteListener onDelete = record -> doom();
    database.getEvents().registerListener(onDelete);
    try {
      assertThatThrownBy(() -> rid.asDocument().delete()).isInstanceOf(TransactionException.class);
      assertThat(database.isTransactionActive()).as("after the delete").isFalse();
    } finally {
      database.getEvents().unregisterListener(onDelete);
    }

    assertStored("Doc", 1);
    assertValue(rid, 1);
  }

  @Test
  void refusedCommitOfAStatementLeavesNoTransactionOpen() {
    createDocument();
    database.setAutoTransaction(true);

    final AfterRecordCreateListener onCreate = record -> doom();
    database.getEvents().registerListener(onCreate);
    try {
      assertThatThrownBy(() -> database.command("sql", "INSERT INTO Doc SET n = 2")).isInstanceOf(TransactionException.class);
    } finally {
      database.getEvents().unregisterListener(onCreate);
    }
    assertThat(database.isTransactionActive()).isFalse();
    assertStored("Doc", 1);
  }

  @Test
  void refusedCommitOfAScanLeavesNoTransactionOpen() {
    createDocument();
    database.setAutoTransaction(true);

    assertThatThrownBy(() -> database.scanType("Doc", false, record -> {
      doom();
      return true;
    })).isInstanceOf(TransactionException.class);
    assertThat(database.isTransactionActive()).isFalse();
  }

  @Test
  void createEdgeIsRolledBack() {
    database.command("sql", "CREATE VERTEX TYPE V");
    database.command("sql", "CREATE EDGE TYPE E");
    final RID[] rids = new RID[2];
    database.transaction(() -> {
      rids[0] = database.newVertex("V").save().getIdentity();
      rids[1] = database.newVertex("V").save().getIdentity();
    });
    failingTrigger("CREATE", "E");
    database.setAutoTransaction(true);

    assertThatThrownBy(() -> rids[0].asVertex().newEdge("E", rids[1].asVertex())).isInstanceOf(TriggerExecutionException.class);

    assertStored("E", 0);
    database.transaction(() -> {
      assertThat(rids[0].asVertex(true).countEdges(Vertex.DIRECTION.OUT, "E")).isZero();
      assertThat(rids[1].asVertex(true).countEdges(Vertex.DIRECTION.IN, "E")).isZero();
    });
  }

  /** A transaction a listener began and never ended is rolled back, and the write itself is committed. */
  @Test
  void transactionLeftOpenByAListenerIsRolledBack() {
    final RID rid = createDocument();
    database.command("sql", "CREATE DOCUMENT TYPE Log");
    database.setAutoTransaction(true);

    withUpdateListener(record -> {
      database.begin();
      database.newDocument("Log").set("n", 1).save();
    }, () -> rid.asDocument().modify().set("n", 2).save());

    assertThat(database.isTransactionActive()).isFalse();
    assertValue(rid, 2);
    assertStored("Log", 0);

    // one that fails after it began a transaction takes both levels back
    withUpdateListener(record -> {
      database.begin();
      throw new IllegalStateException("refused");
    }, () -> assertThatThrownBy(() -> rid.asDocument().modify().set("n", 3).save()).isInstanceOf(IllegalStateException.class));

    assertThat(database.isTransactionActive()).isFalse();
    assertValue(rid, 2);
  }

  /** The listener of an incremental view skips a change made with no transaction active, so it missed this update. */
  @Test
  void updateRefreshesAnIncrementalMaterializedView() {
    final RID rid = createDocument();
    database.command("sql", "CREATE MATERIALIZED VIEW Plain AS SELECT n FROM Doc REFRESH INCREMENTAL");
    database.command("sql", "CREATE MATERIALIZED VIEW Grouped AS SELECT n, count(*) AS c FROM Doc GROUP BY n REFRESH INCREMENTAL");
    database.setAutoTransaction(true);

    rid.asDocument().modify().set("n", 2).save();

    for (final String view : new String[] { "Plain", "Grouped" })
      try (final ResultSet rs = database.query("sql", "SELECT n FROM " + view)) {
        assertThat(rs.next().<Integer>getProperty("n")).as(view).isEqualTo(2);
        assertThat(rs.hasNext()).as(view).isFalse();
      }
  }

  /**
   * A listener that changes the updated record again, ahead of the one of the view: the record already holds what the update wrote, which
   * is not the state the view has to take out of its groups.
   */
  @Test
  void groupedViewFollowsARecordItsListenerChangesAgain() {
    final RID saved = createDocument();
    final RID[] deleted = new RID[1];
    database.transaction(() -> {
      deleted[0] = database.newDocument("Doc").set("n", 1).save().getIdentity();
      database.newDocument("Doc").set("n", 2).save();
    });
    database.command("sql", "CREATE MATERIALIZED VIEW Grouped AS SELECT n, count(*) AS c FROM Doc GROUP BY n REFRESH INCREMENTAL");
    database.setAutoTransaction(true);
    assertGroups("1=2", "2=1");

    final AtomicInteger calls = new AtomicInteger();
    withUpdateListener(record -> {
      if (calls.incrementAndGet() == 1)
        ((MutableDocument) record).set("n", 3).save();
    }, () -> saved.asDocument().modify().set("n", 2).save());
    assertGroups("1=1", "2=1", "3=1");

    // the listener is of the whole database: the rows the refresh writes to the view are not its business
    withUpdateListener(record -> {
      if (record.getIdentity().equals(deleted[0]))
        record.delete();
    }, () -> deleted[0].asDocument().modify().set("n", 2).save());
    assertGroups("2=1", "3=1");

    final AfterRecordCreateListener onCreate = record -> {
      if (((Document) record).getTypeName().equals("Doc"))
        ((MutableDocument) record).set("n", 2).save();
    };
    database.getEvents().registerListener(onCreate);
    try {
      database.newDocument("Doc").set("n", 3).save();
    } finally {
      database.getEvents().unregisterListener(onCreate);
    }
    assertGroups("2=2", "3=1");
  }

  /** The state before the update is taken in its implicit transaction: the view applies a delta and does not read its source again. */
  @Test
  void updateReachesAGroupedViewAsADelta() {
    final RID rid = createDocument();
    database.transaction(() -> database.newDocument("Doc").set("n", 2).save());
    database.command("sql", "CREATE MATERIALIZED VIEW Grouped AS SELECT n, count(*) AS c FROM Doc GROUP BY n REFRESH INCREMENTAL");
    database.setAutoTransaction(true);

    final long scansBefore = scans();
    for (int n = 2; n < 6; n++)
      rid.asDocument().modify().set("n", n).save();
    assertThat(scans()).as("scans of the source").isEqualTo(scansBefore);
    assertGroups("2=1", "5=1");
  }

  /** The transaction is the caller's, so the caller decides what becomes of the write its failed call made. */
  @Test
  void callerTransactionKeepsTheWrite() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    failingTrigger("CREATE", "Doc");
    database.setAutoTransaction(true);

    database.begin();
    assertThatThrownBy(() -> database.newDocument("Doc").set("n", 1).save()).isInstanceOf(TriggerExecutionException.class);
    assertThat(database.isTransactionActive()).isTrue();
    database.commit();

    assertStored("Doc", 1);
  }

  private void doom() {
    ((DatabaseInternal) database).getTransaction().setRollbackOnly("test");
  }

  private void withUpdateListener(final AfterRecordUpdateListener listener, final Runnable block) {
    database.getEvents().registerListener(listener);
    try {
      block.run();
    } finally {
      database.getEvents().unregisterListener(listener);
    }
  }

  private void assertValue(final RID rid, final int expected) {
    database.transaction(() -> assertThat(rid.asDocument(true).getInteger("n")).isEqualTo(expected));
  }

  private long scans() {
    return ((Number) database.getStats().get("scanType")).longValue();
  }

  private void assertGroups(final String... expected) {
    try (final ResultSet rs = database.query("sql", "SELECT n, c FROM Grouped")) {
      assertThat(rs.stream().map(r -> r.getProperty("n") + "=" + r.getProperty("c"))).containsExactlyInAnyOrder(expected);
    }
  }

  /** Reads the records too: {@code countType()} answers from a cached counter. */
  private void assertStored(final String type, final int expected) {
    assertThat(database.countType(type, false)).isEqualTo(expected);
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + type)) {
      assertThat(rs.stream().count()).isEqualTo(expected);
    }
  }

  private RID createDocument() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Doc").set("n", 1).save().getIdentity());
    return rid[0];
  }

  private void failingTrigger(final String event, final String type) {
    database.command("sql",
        "CREATE TRIGGER t1 AFTER " + event + " ON TYPE " + type + " EXECUTE SQL 'INSERT INTO DoesNotExist SET a = 1'");
  }
}
