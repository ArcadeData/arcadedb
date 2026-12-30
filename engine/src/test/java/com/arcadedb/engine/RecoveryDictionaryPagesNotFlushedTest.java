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
package com.arcadedb.engine;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A crash before the flush wrote the dictionary's pages (issue #12111). The schema of a crashed database is loaded before its
 * WAL replay, and that load used to register the property names it did not find in the dictionary, each in a transaction of its
 * own. Those commits took the dictionary's page past the versions the WAL holds for it, so the replay skipped the dead process's
 * dictionary pages as superseded, and the recovery aborted on the first later entry it could not apply, losing every committed
 * transaction after it.
 */
class RecoveryDictionaryPagesNotFlushedTest {
  private static final String DB_PATH = "target/databases/RecoveryDictionaryPagesNotFlushedTest";

  @BeforeEach
  @AfterEach
  void cleanup() {
    // A failed open can leave its instance in this thread's context, where the next test would take it for its own
    DatabaseContext.INSTANCE.removeCurrentThreadContexts();
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    try {
      if (factory.exists())
        factory.open().drop();
    } catch (final Exception e) {
      // a failed recovery leaves the database unopenable: removed on disk below
    }
    factory.close();
    FileUtils.deleteRecursively(new File(DB_PATH));
  }

  /** The shape of StatementSavepointTest and ACIDTransactionTest: the schema declared in a transaction, a row in the next. */
  @Test
  void aRowCommittedAfterTheSchemaSurvivesACrashBeforeTheDictionaryIsFlushed() {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    try {
      final DatabaseInternal db = (DatabaseInternal) factory.create();
      // Nothing the transactions below commit reaches the disk: the WAL is all the next open has
      assertThat(PageManager.INSTANCE.getFlushThread().setSuspended(db, true))
          .as("flush suspension must engage or the pages could reach disk, invalidating the test").isTrue();
      db.getConfiguration().setValue(GlobalConfiguration.TX_WAL_FLUSH, 2);
      db.transaction(() -> {
        final DocumentType v = db.getSchema().createDocumentType("V");
        v.createProperty("id", Integer.class);
        v.createProperty("name", String.class);
        v.createProperty("surname", String.class);
      });
      db.transaction(() -> db.newDocument("V").set("id", 0, "name", "Crash", "surname", "Test").save());
      ((LocalDatabase) db).kill();
      db.close();

      final Database reopened = factory.open();
      try {
        final List<Result> rows = new ArrayList<>();
        try (final ResultSet rs = reopened.query("sql", "SELECT id, name, surname FROM V")) {
          rs.forEachRemaining(rows::add);
        }
        assertThat(rows).as("the committed row the WAL holds").hasSize(1);
        assertThat(rows.getFirst().<String>getProperty("name")).isEqualTo("Crash");
        assertThat(rows.getFirst().<String>getProperty("surname")).isEqualTo("Test");
        assertThat(rows.getFirst().<Integer>getProperty("id")).isZero();
      } finally {
        reopened.close();
      }
    } finally {
      factory.close();
    }
  }

  /**
   * The open writes the header page of a dictionary it finds empty, the image of the dictionary's creation, and the replay goes
   * on from it: the names come back, and the dictionary is not reported lost (what takes an HA node's copy out of service).
   */
  @Test
  void anEmptiedDictionaryTheReplayRestoresIsNotReportedLost() throws IOException {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    try {
      final DatabaseInternal db = (DatabaseInternal) factory.create();
      db.getSchema().createDocumentType("T").createProperty("id", Long.class);
      db.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "T", "id");
      db.transaction(() -> {
        for (long id = 1; id <= 3; id++)
          db.newDocument("T").set("id", id, "name", "row-" + id).save();
      });
      final String dictionaryPath = db.getSchema().getEmbedded().getDictionary().getOSFile().getPath();
      ((LocalDatabase) db).kill();
      db.close();

      // What the kill leaves when the flush thread had not written the dictionary's header page yet
      try (final RandomAccessFile raw = new RandomAccessFile(dictionaryPath, "rw")) {
        raw.setLength(0);
      }

      final Database reopened = factory.open();
      try {
        final List<Long> ids = new ArrayList<>();
        try (final ResultSet rs = reopened.query("sql", "SELECT id, name FROM T ORDER BY id")) {
          while (rs.hasNext()) {
            final Result row = rs.next();
            ids.add(row.<Number>getProperty("id").longValue());
            assertThat(row.<String>getProperty("name")).isEqualTo("row-" + ids.getLast());
          }
        }
        assertThat(ids).as("the committed rows the WAL holds").containsExactly(1L, 2L, 3L);
        assertThat(((DatabaseInternal) reopened).getSchema().getEmbedded().getDictionary().wasHeaderPageRecreated())
            .as("the replay restored the names on the header page the open wrote").isFalse();
        assertThat(((DatabaseInternal) reopened).getSchema().getEmbedded().isDictionaryLostForExistingTypes()).isFalse();
      } finally {
        reopened.close();
      }
    } finally {
      factory.close();
    }
  }

  /** The other side of the one above: when the WAL holds no page of the dictionary, its names are gone and that is reported. */
  @Test
  void anEmptiedDictionaryTheWalHoldsNoPageOfStaysReportedLost() throws IOException {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    try {
      final DatabaseInternal created = (DatabaseInternal) factory.create();
      created.getSchema().createDocumentType("T").createProperty("id", Long.class);
      final String dictionaryPath = created.getSchema().getEmbedded().getDictionary().getOSFile().getPath();
      // A clean close: the dictionary is on disk and no WAL holds it any longer
      created.close();

      final DatabaseInternal db = (DatabaseInternal) factory.open();
      // A row whose only property name is in the dictionary already: the WAL the kill leaves holds no page of it
      db.transaction(() -> db.newDocument("T").set("id", 1L).save());
      ((LocalDatabase) db).kill();
      db.close();

      try (final RandomAccessFile raw = new RandomAccessFile(dictionaryPath, "rw")) {
        raw.setLength(0);
      }

      final Database reopened = factory.open();
      try {
        assertThat(((DatabaseInternal) reopened).getSchema().getEmbedded().getDictionary().wasHeaderPageRecreated())
            .as("nothing restored the names the emptied file held").isTrue();
        assertThat(((DatabaseInternal) reopened).getSchema().getEmbedded().isDictionaryLostForExistingTypes()).isTrue();
      } finally {
        reopened.close();
      }
    } finally {
      factory.close();
    }
  }

  /**
   * A replay that did not complete (its WAL has a gap) still hands back the name the load left to it: the schema is reloaded and
   * registers it, and the dictionary stays reported recreated because the replay did not prove its pages restored.
   */
  @Test
  void aNameLeftToAnIncompleteReplayIsRegisteredByTheReloadAndTheDictionaryStaysReportedLost() throws IOException {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    try {
      final DatabaseInternal db = (DatabaseInternal) factory.create();
      db.getSchema().createDocumentType("T").createProperty("id", Long.class);
      db.transaction(() -> db.newDocument("T").set("id", 1L).save());
      final String dictionaryPath = db.getSchema().getEmbedded().getDictionary().getOSFile().getPath();
      final String databasePath = db.getDatabasePath();
      ((LocalDatabase) db).kill();
      db.close();

      try (final RandomAccessFile raw = new RandomAccessFile(dictionaryPath, "rw")) {
        raw.setLength(0);
      }

      // A corrupt first record followed by a valid transaction record is the pattern the gap detector aborts the recovery on
      final byte[] garbage = new byte[32];
      Arrays.fill(garbage, (byte) 0x7F);
      final byte[] delta = { 1, 2, 3, 4, 5 };
      final int segmentSize = 24 + delta.length;
      final ByteBuffer buf = ByteBuffer.allocate(garbage.length + 24 + segmentSize + 12);
      buf.put(garbage);
      buf.putLong(42L);
      buf.putLong(123456L);
      buf.putInt(1);
      buf.putInt(segmentSize);
      buf.putInt(3);
      buf.putInt(0);
      buf.putInt(0);
      buf.putInt(delta.length - 1);
      buf.putInt(1);
      buf.putInt(1024);
      buf.put(delta);
      buf.putInt(segmentSize);
      buf.putLong(WALFile.MAGIC_NUMBER);
      Files.write(new File(databasePath, "txlog_777.wal").toPath(), buf.array());

      final DatabaseInternal reopened = (DatabaseInternal) factory.open();
      try {
        assertThat(reopened.getTransactionManager().isLastRecoveryIncomplete()).as("the gap aborted the replay").isTrue();
        assertThat(reopened.getSchema().getEmbedded().getDictionary().getIdByName("id", false))
            .as("the reload registered the name the load left to the replay").isGreaterThanOrEqualTo(0);
        assertThat(reopened.getSchema().getEmbedded().getDictionary().wasHeaderPageRecreated())
            .as("an incomplete replay does not clear the recreated mark").isTrue();
      } finally {
        reopened.close();
      }
    } finally {
      factory.close();
    }
  }

  /**
   * Issue #16334: a power loss on a node of an HA cluster left the schema with its properties, the dictionary's page as it was
   * created, with no name, and no WAL. The schema reload registered the names itself, in transactions of its own: the replicated log
   * then skipped the pages that hold the real ids as superseded, records read back without their properties, and the copy passed for
   * fresher than the cluster's. The names are left to the log, which gives every one its id back.
   */
  @Test
  void aNodeOfAClusterLeavesTheNamesThePowerLossDroppedToTheReplicatedLog() throws Exception {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    try {
      final List<WALFile.WALTransaction> replicatedLog = powerLossAfterTheSchemaIsSaved(factory);

      factory.setReplicatedNode(true);
      final LocalDatabase reopened = (LocalDatabase) factory.open();
      try {
        final LocalSchema schema = reopened.getSchema().getEmbedded();
        assertThat(schema.getType("Account").existsProperty("acctId")).as("the schema was saved").isTrue();
        assertThat(schema.getPropertyNamesMissingFromDictionary()).containsExactly("acctId", "balance");
        assertThat(schema.getType("Account").getProperty("acctId").getId()).isEqualTo(-1);
        assertThat(schema.isDictionaryLostForExistingTypes()).as("the log holds the names, nothing is lost").isFalse();
        assertThat(reopened.getLastTransactionId()).as("the open commits nothing of its own")
            .isLessThan(replicatedLog.getFirst().txId);

        // What the state machine does with the entries past its last checkpoint
        for (final WALFile.WALTransaction tx : replicatedLog)
          reopened.getTransactionManager().applyChanges(tx, Map.of(), false);

        assertThat(schema.getPropertyNamesMissingFromDictionary()).isEmpty();
        assertThat(schema.getDictionary().getIdByName("Account", false)).isZero();
        assertThat(schema.getType("Account").getProperty("balance").getId()).isEqualTo(1);
        assertThat(schema.getType("Account").getProperty("acctId").getId()).isEqualTo(2);
        try (final ResultSet rs = reopened.query("sql", "SELECT acctId, balance FROM Account")) {
          final Result row = rs.next();
          assertThat(row.<Long>getProperty("acctId")).isEqualTo(7L);
          assertThat(row.<Long>getProperty("balance")).isEqualTo(100L);
          assertThat(rs.hasNext()).isFalse();
        }

        // The property that learnt its id from the log is the one a later load reads with it
        final Property recovered = schema.getType("Account").getProperty("acctId");
        schema.load(ComponentFile.MODE.READ_WRITE, true);
        assertThat(schema.getType("Account").getProperty("acctId")).isNotSameAs(recovered).isEqualTo(recovered)
            .hasSameHashCodeAs(recovered);
      } finally {
        reopened.close();
      }
    } finally {
      factory.close();
    }
  }

  /** Without a log to restore them, the first record that uses the names registers them. */
  @Test
  void aNodeOfAClusterRegistersALostNameWithTheFirstRecordThatUsesIt() throws Exception {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    try {
      powerLossAfterTheSchemaIsSaved(factory);

      factory.setReplicatedNode(true);
      final Database reopened = factory.open();
      try {
        reopened.transaction(() -> reopened.newDocument("Account").set("acctId", 9L, "balance", 5L).save());

        assertThat(((DatabaseInternal) reopened).getSchema().getEmbedded().getPropertyNamesMissingFromDictionary()).isEmpty();
        try (final ResultSet rs = reopened.query("sql", "SELECT acctId, balance FROM Account WHERE acctId = 9")) {
          assertThat(rs.next().<Long>getProperty("balance")).isEqualTo(5L);
        }

        // Only the names of a schema that is read are left out: a declaration registers its own
        assertThat(reopened.getSchema().getType("Account").createProperty("owner", String.class).getId()).isNotNegative();
      } finally {
        reopened.close();
      }
    } finally {
      factory.close();
    }
  }

  /** A database that is not replicated has no log to wait for: its open registers the names, as before. */
  @Test
  void aStandaloneDatabaseStillRegistersTheNamesAtTheOpen() throws Exception {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    try {
      powerLossAfterTheSchemaIsSaved(factory);

      final DatabaseInternal reopened = (DatabaseInternal) factory.open();
      try {
        assertThat(reopened.getSchema().getEmbedded().getPropertyNamesMissingFromDictionary()).isEmpty();
      } finally {
        reopened.close();
      }
    } finally {
      factory.close();
    }
  }

  /**
   * Leaves on disk what the power loss of issue #16334 did - schema.json with the type and its properties, every other file as it was
   * before the type was created, the WAL gone - and answers the transactions the WAL held, which a node replays from the Raft log.
   */
  private static List<WALFile.WALTransaction> powerLossAfterTheSchemaIsSaved(final DatabaseFactory factory) throws Exception {
    factory.create().close();
    final DatabaseInternal db = (DatabaseInternal) factory.open();
    final File dictionaryFile = db.getSchema().getEmbedded().getDictionary().getOSFile();
    final byte[] nameless = Files.readAllBytes(dictionaryFile.toPath());

    db.getConfiguration().setValue(GlobalConfiguration.TX_WAL_FLUSH, 2);
    final DocumentType account = db.getSchema().createDocumentType("Account", 1);
    account.createProperty("balance", Long.class);
    account.createProperty("acctId", Long.class);
    db.transaction(() -> db.newDocument("Account").set("acctId", 7L, "balance", 100L).save());
    db.getPageManager().waitAllPagesOfDatabaseAreFlushed(db);
    final File bucketFile = db.getFileManager().getFile(account.getBuckets(false).getFirst().getFileId()).getOSFile();
    ((LocalDatabase) db).kill();
    db.close();

    final List<WALFile.WALTransaction> transactions = new ArrayList<>();
    for (final File file : new File(DB_PATH).listFiles((dir, name) -> name.endsWith(".wal"))) {
      final WALFile wal = new WALFile(file.getPath());
      for (WALFile.WALTransaction tx = wal.getFirstTransaction(); tx != null; tx = wal.getTransaction(tx.endPositionInLog))
        transactions.add(tx);
      wal.close();
      Files.delete(file.toPath());
    }
    transactions.sort(Comparator.comparingLong(tx -> tx.txId));
    assertThat(transactions).as("the names and the row are in the log").hasSizeGreaterThanOrEqualTo(4);

    Files.write(dictionaryFile.toPath(), nameless);
    try (final RandomAccessFile raw = new RandomAccessFile(bucketFile, "rw")) {
      raw.setLength(0);
    }
    return transactions;
  }
}
