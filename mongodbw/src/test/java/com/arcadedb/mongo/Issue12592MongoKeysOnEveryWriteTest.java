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
package com.arcadedb.mongo;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeIndexBuilder;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.FileUtils;
import de.bwaldvogel.mongo.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #12592: the unique indexes of the MongoDB protocol are on derived keys only its own writes kept, so a record written through SQL
 * or another protocol was not found by its {@code _id}, was not checked for uniqueness, and kept the key of its old value when it was
 * updated.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue12592MongoKeysOnEveryWriteTest {
  private static final String DB_PATH = "./target/databases/issue12592";
  private static final String A_KEYS  = MongoKeys.multikeyPropertyOf(new String[] { "a" });

  private Database               database;
  private MongoDBDatabaseWrapper wrapper;

  @BeforeEach
  void beginTest() {
    FileUtils.deleteRecursively(new File(DB_PATH));
    database = new DatabaseFactory(DB_PATH).create();
    wrapper = new MongoDBDatabaseWrapper(database, null, null);
  }

  @AfterEach
  void endTest() {
    if (database != null) {
      while (database.isTransactionActive())
        database.rollback();
      ((DatabaseInternal) database).getEmbedded().drop();
    }
  }

  @Test
  void aRecordWrittenThroughSqlIsFoundUpdatedAndDeletedByItsId() {
    insert("Mixed", new Document("_id", 1).append("k", "mongo"));
    sql("INSERT INTO Mixed SET _id = 2, k = 'sql'");

    assertThat(ks("Mixed", new Document("_id", 2))).containsExactly("sql");
    assertThat(ks("Mixed", new Document("_id", "2"))).as("the text is another _id").isEmpty();

    assertThat(update("Mixed", new Document("_id", 2), new Document("$set", new Document("k", "changed"))).get("n")).isEqualTo(1);
    assertThat(ks("Mixed", new Document("_id", 2))).containsExactly("changed");
    assertThat(command("delete", "Mixed",
        new Document("deletes", List.of(new Document("q", new Document("_id", 2)).append("limit", 0)))).get("n")).isEqualTo(1);
    assertThat(ks("Mixed", new Document())).containsExactly("mongo");
  }

  @Test
  void aDuplicatedIdIsRefusedWhicheverProtocolWritesIt() {
    insert("Dup", new Document("_id", 1));
    sql("INSERT INTO Dup SET _id = 2");

    assertThatThrownBy(() -> insert("Dup", new Document("_id", 2L))).isInstanceOf(DuplicatedKeyException.class);
    assertThatThrownBy(() -> sql("INSERT INTO Dup SET _id = 1")).isInstanceOf(DuplicatedKeyException.class);
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument("Dup").set("_id", 1).save())).isInstanceOf(
        DuplicatedKeyException.class);
    // the types are told apart as on the MongoDB side, and a record without an _id has no key
    sql("INSERT INTO Dup SET _id = '1'");
    sql("INSERT INTO Dup SET k = 1");
    sql("INSERT INTO Dup SET k = 2");
    assertThat(find("Dup", new Document())).hasSize(5);
  }

  @Test
  void aSqlUpdateMovesTheKeys() {
    createUniqueIndex("Moved", new Document("a", 1));
    insert("Moved", new Document("_id", 1).append("a", List.of(1, 2)).append("k", "x"));

    sql("UPDATE Moved SET _id = 10, a = [2, 3] WHERE _id = 1");
    assertThat(ks("Moved", new Document("_id", 10))).containsExactly("x");
    assertThat(ks("Moved", new Document("_id", 1))).isEmpty();

    // what the record had is free, what it has now is taken
    insert("Moved", new Document("_id", 1).append("a", 1));
    assertThatThrownBy(() -> insert("Moved", new Document("_id", 10).append("a", 50))).isInstanceOf(DuplicatedKeyException.class);
    assertThatThrownBy(() -> insert("Moved", new Document("_id", 11).append("a", 3))).isInstanceOf(DuplicatedKeyException.class);
    assertThatThrownBy(() -> sql("INSERT INTO Moved SET _id = 12, a = 2")).isInstanceOf(DuplicatedKeyException.class);

    sql("UPDATE Moved REMOVE _id WHERE _id = 10");
    insert("Moved", new Document("_id", 10).append("a", 60));
    // a key written by hand is not one
    sql("UPDATE Moved SET `" + MongoKeys.ID_KEY + "` = 'x' WHERE _id = 10");
    assertThat(find("Moved", new Document("_id", 10))).hasSize(1);
  }

  @Test
  void parallelArraysWrittenThroughSqlAreAnInvalidRecord() {
    createUniqueIndex("ParallelArrays", new Document("a", 1).append("b", 1));
    assertThatThrownBy(() -> sql("INSERT INTO ParallelArrays SET _id = 1, a = [1, 2], b = [3, 4]")).isInstanceOf(ValidationException.class)
        .hasMessageContaining("cannot index parallel arrays");
    assertThat(database.countType("ParallelArrays", false)).isZero();
  }

  @Test
  void theKeysAreTheOnesOfWhatATriggerWrote() {
    insert("Triggered", new Document("_id", 1));
    sql("CREATE TRIGGER moveId BEFORE CREATE ON TYPE Triggered EXECUTE JAVASCRIPT 'record.set(\"_id\", 7); true;'");
    sql("INSERT INTO Triggered SET _id = 2, k = 'x'");
    assertThat(ks("Triggered", new Document("_id", 7))).containsExactly("x");
    assertThat(ks("Triggered", new Document("_id", 2))).isEmpty();
  }

  @Test
  void theOtherWritePathsKeepTheKeys() {
    // the vertices of a graph, which the MongoDB protocol reads and updates but does not insert
    database.getSchema().createVertexType("Paths");
    sql("CREATE VERTEX Paths SET _id = 1, k = 'before'");
    createUniqueIndex("Paths", new Document("_id", 1));

    database.transaction(() -> database.command("opencypher", "CREATE (n:Paths {_id: 2, k: 'cypher'})").close());
    database.async().createRecord(database.newVertex("Paths").set("_id", 3).set("k", "async"), null);
    database.async().waitCompletion();
    sql("CREATE VERTEX TYPE SubPaths EXTENDS Paths");
    sql("CREATE VERTEX SubPaths SET _id = 4, k = 'subtype'");

    // an edge changes the vertices and not their keys
    database.getSchema().createEdgeType("Linked");
    sql("CREATE EDGE Linked FROM (SELECT FROM Paths WHERE _id = 2) TO (SELECT FROM Paths WHERE _id = 3)");

    for (final Map.Entry<Integer, String> expected : Map.of(1, "before", 2, "cypher", 3, "async", 4, "subtype").entrySet()) {
      assertThat(ks("Paths", new Document("_id", expected.getKey()))).containsExactly(expected.getValue());
      assertThatThrownBy(() -> sql("CREATE VERTEX Paths SET _id = " + expected.getKey())).isInstanceOf(DuplicatedKeyException.class);
    }
    database.transaction(() -> database.command("opencypher", "MATCH (n:Paths {_id: 2}) SET n._id = 20").close());
    assertThat(ks("Paths", new Document("_id", 20))).containsExactly("cypher");
    assertThat(ks("Paths", new Document("_id", 2))).isEmpty();
  }

  @Test
  void theEdgesOfABulkLoadGetTheirKeys() {
    database.getSchema().createVertexType("Node");
    database.getSchema().buildEdgeType().withName("Bulk").withTotalBuckets(1).create();
    createUniqueIndex("Bulk", new Document("_id", 1));
    final RID[] nodes = new RID[2];
    database.transaction(() -> {
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex("Node").save().getIdentity();
    });

    try (final GraphBatch batch = GraphBatch.builder(database).build()) {
      for (int id = 1; id <= 3; id++)
        batch.newEdge(nodes[0], "Bulk", nodes[1], "_id", id, "k", "bulk" + id);
    }

    for (int id = 1; id <= 3; id++)
      assertThat(ks("Bulk", new Document("_id", id))).containsExactly("bulk" + id);
  }

  @Test
  void theKeysAreKeptAfterTheSchemaIsReloaded() throws Exception {
    // what an HA replica does for every schema change of its leader: the types are new instances
    insert("Reloaded", new Document("_id", 1));
    final LocalSchema schema = database.getSchema().getEmbedded();
    final DocumentType before = schema.getType("Reloaded");
    schema.load(ComponentFile.MODE.READ_WRITE, true);
    assertThat(schema.getType("Reloaded")).isNotSameAs(before);

    sql("INSERT INTO Reloaded SET _id = 2, k = 'sql'");
    assertThat(ks("Reloaded", new Document("_id", 2))).containsExactly("sql");
  }

  @Test
  void aTypeWithoutKeyIndexesIsLeftAsItIs() {
    insert("Other", new Document("_id", 1));
    database.getSchema().createDocumentType("Plain");
    sql("INSERT INTO Plain SET _id = 1, a = 2");
    sql("UPDATE Plain SET a = 3");
    try (final ResultSet rs = database.query("sql", "SELECT FROM Plain")) {
      assertThat(rs.next().getPropertyNames()).containsExactlyInAnyOrder("_id", "a");
    }
  }

  @Test
  void whatAnEarlierReleaseStoredGetsItsKeysOnTheNextWriteThroughThePlugin() {
    createUniqueIndex("Earlier", new Document("a", 1));
    insert("Earlier", new Document("_id", 1).append("a", 1).append("k", "keyed"));
    asAnEarlierRelease("Earlier", () -> {
      // no key at all, the keys of the values it had, and a chain where a record takes what a later one still holds the key of
      database.newDocument("Earlier").set("_id", 2).set("a", 2).set("k", "sql").save();
      database.newDocument("Earlier").set("_id", 4).set("a", 4).set("k", "moved").set(MongoKeys.ID_KEY, MongoKeys.key(3)).set(A_KEYS,
          List.of(MongoKeys.key(3))).save();
      database.newDocument("Earlier").set("_id", 5).set("a", 5).set("k", "last").set(MongoKeys.ID_KEY, MongoKeys.key(4)).set(A_KEYS,
          List.of(MongoKeys.key(4))).save();
    });
    assertThat(ks("Earlier", new Document("_id", 2))).isEmpty();

    // an update is enough, and finds it
    assertThat(update("Earlier", new Document("_id", 2), new Document("$set", new Document("z", 1))).get("n")).isEqualTo(1);

    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Earlier"))).isTrue();
    assertThat(ks("Earlier", new Document("_id", 4))).containsExactly("moved");
    assertThat(ks("Earlier", new Document("_id", 5))).containsExactly("last");
    insert("Earlier", new Document("_id", 3).append("a", 3));
    for (int id = 1; id <= 5; id++) {
      final int taken = id;
      assertThatThrownBy(() -> insert("Earlier", new Document("_id", taken).append("a", 100))).isInstanceOf(DuplicatedKeyException.class);
      assertThatThrownBy(() -> insert("Earlier", new Document("_id", 100).append("a", taken))).isInstanceOf(DuplicatedKeyException.class);
    }
  }

  @Test
  void aDuplicateAnEarlierReleaseLetInDoesNotFailTheWrites() {
    insert("Twice", new Document("_id", 1).append("k", "keyed"));
    asAnEarlierRelease("Twice", () -> {
      database.newDocument("Twice").set("_id", 1).set("k", "duplicate").save();
      database.newDocument("Twice").set("_id", 2).set("k", "sql").save();
    });

    insert("Twice", new Document("_id", 3).append("k", "new"));

    assertThat(ks("Twice", new Document("_id", 1))).containsExactly("keyed");
    assertThat(ks("Twice", new Document("_id", 2))).as("a record in the same batch").containsExactly("sql");
    assertThat(ks("Twice", new Document())).containsExactlyInAnyOrder("keyed", "duplicate", "sql", "new");
    // once it has an _id of its own it is found by it
    sql("UPDATE Twice SET _id = 9 WHERE k = 'duplicate'");
    assertThat(ks("Twice", new Document("_id", 9))).containsExactly("duplicate");
  }

  @Test
  void recordsOfAnEarlierReleaseThatHoldTheKeysOfEachOtherAreCorrected() {
    insert("Swapped", new Document("_id", 1).append("k", "keyed"));
    asAnEarlierRelease("Swapped", () -> {
      database.newDocument("Swapped").set("_id", 2).set("k", "two").set(MongoKeys.ID_KEY, MongoKeys.key(3)).save();
      database.newDocument("Swapped").set("_id", 3).set("k", "three").set(MongoKeys.ID_KEY, MongoKeys.key(2)).save();
      // makes the batch fail, so that each record is corrected in a transaction of its own
      database.newDocument("Swapped").set("_id", 1).set("k", "duplicate").save();
    });

    insert("Swapped", new Document("_id", 4));

    assertThat(ks("Swapped", new Document("_id", 1))).containsExactly("keyed");
    assertThat(ks("Swapped", new Document("_id", 2))).containsExactly("two");
    assertThat(ks("Swapped", new Document("_id", 3))).containsExactly("three");
  }

  @Test
  void theCorrectionOfTheKeysFiresNoEventAndIsNotVetoed() {
    insert("Quiet", new Document("_id", 1));
    asAnEarlierRelease("Quiet", () -> database.newDocument("Quiet").set("_id", 2).set("k", "sql").save());
    final AtomicInteger updates = new AtomicInteger();
    database.getSchema().getType("Quiet").getEvents().registerListener((BeforeRecordUpdateListener) record -> {
      updates.incrementAndGet();
      return false;
    });

    insert("Quiet", new Document("_id", 3));

    assertThat(updates.get()).isZero();
    assertThat(ks("Quiet", new Document("_id", 2))).containsExactly("sql");
  }

  /** An application that encrypts a field through the listeners: the correction reads and writes the record as it is stored. */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void theCorrectionOfTheKeysStoresNothingAReadListenerDecrypted(final boolean vertex) {
    final DocumentType type = vertex ? database.getSchema().createVertexType("Sealed") : database.getSchema().createDocumentType("Sealed");
    createUniqueIndex("Sealed", new Document("a", 1));
    final BeforeRecordCreateListener encrypt = record -> {
      final MutableDocument document = (MutableDocument) record;
      document.set("secret", "sealed:" + document.getString("secret"));
      return true;
    };
    final AfterRecordReadListener decrypt = record -> {
      final MutableDocument document = record.asDocument().modify();
      return document.set("secret", document.getString("secret").replaceFirst("^sealed:", ""));
    };
    type.getEvents().registerListener(encrypt);
    type.getEvents().registerListener(decrypt);
    asAnEarlierRelease("Sealed", () -> {
      final MutableDocument record = type instanceof VertexType ? database.newVertex("Sealed") : database.newDocument("Sealed");
      record.set("_id", 1).set("a", 1).set("secret", "plain").save();
    });

    update("Sealed", new Document("_id", 100), new Document("$set", new Document("z", 1)));

    assertThat(MongoDBCollectionWrapper.areKeysMarked(type)).isTrue();
    assertThat(database.iterateType("Sealed", true).next().asDocument().getString("secret")).isEqualTo("plain");
    type.getEvents().unregisterListener(decrypt);
    final com.arcadedb.database.Document stored = database.iterateType("Sealed", true).next().asDocument();
    assertThat(stored.getString("secret")).isEqualTo("sealed:plain");
    assertThat(stored.<Object>get(A_KEYS)).as("the record was corrected").isEqualTo(List.of(MongoKeys.key(1)));
  }

  /** A listener that hides a record from the reads does not hide it from the correction, which happens once. */
  @ParameterizedTest
  @ValueSource(strings = { "beforeRead", "afterRead", "vertexBeforeRead", "vertexAfterRead" })
  void aRecordAReadListenerHidesIsCorrectedToo(final String hiding) {
    final boolean vertex = hiding.startsWith("vertex");
    final DocumentType type = vertex ? database.getSchema().createVertexType("Hidden") : database.getSchema().createDocumentType("Hidden");
    createUniqueIndex("Hidden", new Document("_id", 1));
    asAnEarlierRelease("Hidden", () -> {
      final MutableDocument record = vertex ? database.newVertex("Hidden") : database.newDocument("Hidden");
      record.set("_id", 1).set("k", "hidden").save();
    });
    final BeforeRecordReadListener hideBefore = record -> false;
    final AfterRecordReadListener hideAfter = record -> null;
    if (hiding.toLowerCase().contains("before"))
      type.getEvents().registerListener(hideBefore);
    else
      type.getEvents().registerListener(hideAfter);

    update("Hidden", new Document("_id", 100), new Document("$set", new Document("z", 1)));

    type.getEvents().unregisterListener(hideBefore);
    type.getEvents().unregisterListener(hideAfter);
    assertThat(MongoDBCollectionWrapper.areKeysMarked(type)).isTrue();
    assertThat(ks("Hidden", new Document("_id", 1))).containsExactly("hidden");
  }

  /** One key a record cannot have (parallel arrays, a value another record holds) does not cost it the others. */
  @Test
  void aRecordThatCannotHaveOneOfItsKeysGetsTheOthers() {
    createUniqueIndex("Partial", new Document("a", 1).append("b", 1));
    createUniqueIndex("Partial", new Document("c", 1));
    insert("Partial", new Document("_id", 1).append("a", 1).append("b", 1).append("c", 1).append("k", "keyed"));
    asAnEarlierRelease("Partial", () -> {
      database.newDocument("Partial").set("_id", 2).set("a", List.of(1, 2)).set("b", List.of(3, 4)).set("c", 2).set("k", "parallel").save();
      database.newDocument("Partial").set("_id", 3).set("a", 3).set("b", 3).set("c", 1).set("k", "duplicate").save();
    });

    final List<String> warnings = warningsOf(() -> insert("Partial", new Document("_id", 4).append("a", 4).append("b", 4).append("c", 4)), null);

    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Partial"))).isTrue();
    assertThat(ks("Partial", new Document("_id", 2))).containsExactly("parallel");
    assertThat(ks("Partial", new Document("_id", 3))).containsExactly("duplicate");
    assertThatThrownBy(() -> sql("INSERT INTO Partial SET _id = 5, a = 5, b = 5, c = 2")).isInstanceOf(DuplicatedKeyException.class);
    // each is reported for what it is
    assertThat(warnings).hasSize(2);
    assertThat(warnings).anySatisfy(message -> assertThat(message).startsWith("1 record(s)").contains("another record has"));
    assertThat(warnings).anySatisfy(message -> assertThat(message).startsWith("1 record(s)").contains("cannot have"));
  }

  /** The type the correction read is the one marked, not another one that took its name meanwhile. */
  @Test
  void aTypeThatReplacesTheCorrectedOneIsNotMarked() {
    insert("Replaced", new Document("_id", 1));
    asAnEarlierRelease("Replaced", () -> database.newDocument("Replaced").set("_id", 1).set("k", "duplicate").save());

    // the duplicate is reported once the records have been read, before the type is marked
    final List<String> warnings = warningsOf(() -> MongoDBCollectionWrapper.reconcileKeysIfNeeded(database, "Replaced"), () -> {
      database.getSchema().dropType("Replaced");
      database.getSchema().createDocumentType("Replaced");
      MongoDBCollectionWrapper.createKeyIndex(database, "Replaced", MongoKeys.ID_KEY);
      asAnEarlierRelease("Replaced", () -> database.newDocument("Replaced").set("_id", 2).set("k", "successor").save());
    });

    assertThat(warnings).hasSize(1);
    assertThat(database.getSchema().getType("Replaced").getCustomValue(MongoDBCollectionWrapper.KEYS_RECONCILED)).isNull();
    insert("Replaced", new Document("_id", 3));
    assertThat(ks("Replaced", new Document("_id", 2))).containsExactly("successor");
  }

  /** A server stopped between the build of a new unique index and its correction: the mark of the indexes before it says nothing of it. */
  @Test
  void aNewUniqueIndexIsNotTakenForCorrected() {
    insert("Stopped", new Document("_id", 1).append("a", 1));
    final DocumentType type = database.getSchema().getType("Stopped");
    assertThat(MongoDBCollectionWrapper.areKeysMarked(type)).isTrue();

    MongoDBCollectionWrapper.backfillKeys(database, "Stopped", A_KEYS, new String[] { "a" });
    // written between the backfill and the index, by a protocol that finds no index to keep the key of
    sql("INSERT INTO Stopped SET _id = 2, a = 2");
    MongoDBCollectionWrapper.createKeyIndex(database, "Stopped", MongoKeys.multikeyIndexPropertyOf(new String[] { "a" }));

    insert("Stopped", new Document("_id", 3).append("a", 3));
    assertThat(MongoDBCollectionWrapper.areKeysMarked(type)).isTrue();
    assertThatThrownBy(() -> insert("Stopped", new Document("_id", 4).append("a", 2))).isInstanceOf(DuplicatedKeyException.class);
  }

  /** A subtype has the _id index it inherits: its inserts neither build one nor read the records again. */
  @Test
  void theInsertsOfASubtypeDoNotScanItEveryTime() {
    insert("Super", new Document("_id", 1));
    database.command("sql", "CREATE DOCUMENT TYPE Sub EXTENDS Super");
    insert("Sub", new Document("_id", 2));
    final Object scans = ((DatabaseInternal) database).getStats().get("iterateType");

    insert("Sub", new Document("_id", 3));

    assertThat(((DatabaseInternal) database).getStats().get("iterateType")).isEqualTo(scans);
    assertThatThrownBy(() -> insert("Sub", new Document("_id", 1))).isInstanceOf(DuplicatedKeyException.class);
    assertThatThrownBy(() -> insert("Super", new Document("_id", 3))).isInstanceOf(DuplicatedKeyException.class);
  }

  /** Only the lock of a collection says that its indexes have not changed since the scan: the one of the parent marks no subtype. */
  @Test
  void theCorrectionOfTheParentDoesNotMarkTheSubtype() {
    insert("Upper", new Document("_id", 1));
    database.command("sql", "CREATE DOCUMENT TYPE Lower EXTENDS Upper");
    asAnEarlierRelease("Upper", () -> database.newDocument("Lower").set("_id", 2).save());

    insert("Upper", new Document("_id", 3));

    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Upper"))).isTrue();
    assertThat(database.getSchema().getType("Lower").getCustomValue(MongoDBCollectionWrapper.KEYS_RECONCILED)).isNull();
    assertThatThrownBy(() -> insert("Upper", new Document("_id", 2))).isInstanceOf(DuplicatedKeyException.class);
    insert("Lower", new Document("_id", 4));
    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Lower"))).isTrue();
  }

  /** An index the parent gets while a subtype is corrected is on the records of the subtype, and not in what the correction looked at. */
  @Test
  void anIndexBuiltDuringTheCorrectionIsNotTakenForCorrected() {
    insert("Above", new Document("_id", 1).append("a", 1));
    database.command("sql", "CREATE DOCUMENT TYPE Below EXTENDS Above");
    asAnEarlierRelease("Below", () -> database.newDocument("Below").set("_id", 1).set("a", 2).set("k", "duplicate").save());

    // the duplicate is reported once the records have been read, before the subtype is marked
    assertThat(warningsOf(() -> MongoDBCollectionWrapper.reconcileKeysIfNeeded(database, "Below"),
        () -> MongoDBCollectionWrapper.createKeyIndex(database, "Above", MongoKeys.multikeyIndexPropertyOf(new String[] { "a" })))).hasSize(1);

    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Below"))).isFalse();
    insert("Below", new Document("_id", 3).append("a", 3));
    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Below"))).isTrue();
    assertThatThrownBy(() -> insert("Below", new Document("_id", 4).append("a", 2))).isInstanceOf(DuplicatedKeyException.class);
  }

  /** The index of the parent is on the records of a subtype: no write of the subtype goes on while it is built and corrected. */
  @Test
  @Timeout(60)
  void anIndexIsNotBuiltDuringAWriteOfASubtype() throws Exception {
    insert("Base", new Document("_id", 1).append("a", 1));
    database.command("sql", "CREATE DOCUMENT TYPE Derived EXTENDS Base");
    insert("Derived", new Document("_id", 2).append("a", 2));
    final String property = MongoKeys.multikeyIndexPropertyOf(new String[] { "a" });
    final ExecutorService other = Executors.newSingleThreadExecutor();
    try {
      final ReentrantReadWriteLock lock = (ReentrantReadWriteLock) MongoDBCollectionWrapper.idIndexLock(database, "Derived");
      final Future<?> build;
      // what a write of the subtype holds
      lock.readLock().lock();
      try {
        build = other.submit(() -> createUniqueIndex("Base", new Document("a", 1)));
        while (!build.isDone() && !lock.hasQueuedThreads())
          Thread.onSpinWait();
        assertThat(MongoKeys.keyIndexProperties(database.getSchema().getType("Derived"))).doesNotContain(property);
      } finally {
        lock.readLock().unlock();
      }
      build.get();
    } finally {
      other.shutdown();
    }
    assertThat(MongoKeys.keyIndexProperties(database.getSchema().getType("Derived"))).contains(property);
    assertThatThrownBy(() -> insert("Derived", new Document("_id", 3).append("a", 1))).isInstanceOf(DuplicatedKeyException.class);
  }

  /** An index somebody makes on a key property, and not by item as the plugin does, is not one the correction covers, or waits for. */
  @Test
  void aPlainIndexOnAListOfKeysDoesNotRepeatTheCorrection() {
    createUniqueIndex("Plain", new Document("a", 1));
    final TypeIndexBuilder builder = database.getSchema()
        .buildTypeIndex("Plain", new String[] { MongoKeys.multikeyPropertyOf(new String[] { "a" }) });
    builder.withType(Schema.INDEX_TYPE.LSM_TREE);
    builder.withUnique(true);
    builder.withDefaultKeyTypesForUndeclaredProperties(new Type[] { Type.STRING });
    builder.create();

    insert("Plain", new Document("_id", 1).append("a", 1));

    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Plain"))).isTrue();
  }

  /** The indexes are looked at outside the lock of the schema: one dropped in the middle is none, and not the failure of the write. */
  @Test
  void anIndexDroppedWhileItIsLookedAtIsNone() {
    insert("Dropping", new Document("_id", 1));
    final TypeIndex dropped = new TypeIndex("dropped", database.getSchema().getType("Dropping")) {
      @Override
      public boolean isUniqueIfPresent() {
        return true;
      }

      @Override
      public List<String> getPropertyNames() {
        throw new StaleIndexException("dropped");
      }
    };

    assertThat(MongoKeys.uniqueKeyOf(dropped)).isNull();
  }

  /** The mark is read back from the schema: the records are not read again after a restart. */
  @Test
  void theMarkIsKeptInTheSchema() {
    createUniqueIndex("Marked", new Document("a", 1));
    insert("Marked", new Document("_id", 1).append("a", 1));
    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Marked"))).isTrue();

    database.close();
    database = new DatabaseFactory(DB_PATH).open();

    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Marked"))).isTrue();
  }

  /** The unique index on the plain _id of a subtype, built before #12073, goes also when the subtype inherits the one on the key. */
  @Test
  void aSubtypeThatInheritsTheIndexLosesTheOneOfThePlainId() {
    database.getSchema().createDocumentType("OldParent");
    database.command("sql", "CREATE DOCUMENT TYPE OldChild EXTENDS OldParent");
    final TypeIndexBuilder builder = database.getSchema().buildTypeIndex("OldChild", new String[] { "_id" });
    builder.withType(Schema.INDEX_TYPE.LSM_TREE);
    builder.withUnique(true);
    builder.withDefaultKeyTypesForUndeclaredProperties(new Type[] { Type.STRING });
    builder.create();
    sql("INSERT INTO OldChild SET _id = 1, k = 'int'");
    insert("OldParent", new Document("_id", 5));

    insert("OldChild", new Document("_id", "1").append("k", "string"));

    assertThat(database.getSchema().getType("OldChild").getAllIndexes(false)).isEmpty();
    assertThat(ks("OldChild", new Document("_id", 1))).containsExactly("int");
    assertThat(ks("OldChild", new Document("_id", "1"))).containsExactly("string");
  }

  /** A record that cannot have the key of an older index (parallel arrays, a duplicate) does not stop the build of another one. */
  @Test
  void aNewIndexIsNotRefusedForTheKeysOfAnother() {
    createUniqueIndex("Older", new Document("a", 1).append("b", 1));
    insert("Older", new Document("_id", 1).append("a", 1).append("b", 1).append("c", 1));
    asAnEarlierRelease("Older", () -> {
      database.newDocument("Older").set("_id", 2).set("a", List.of(1, 2)).set("b", List.of(3, 4)).set("c", 2).save();
      database.newDocument("Older").set("_id", 1).set("a", 3).set("b", 3).set("c", 3).save();
    });

    createUniqueIndex("Older", new Document("c", 1));

    for (int c = 1; c <= 3; c++) {
      final int taken = c;
      assertThatThrownBy(() -> insert("Older", new Document("_id", 10).append("a", 10).append("b", 10).append("c", taken))).isInstanceOf(
          DuplicatedKeyException.class);
    }
  }

  /** The index of a type is on the records of its subtypes too, which are collections of their own with a mark of their own. */
  @Test
  void aNewUniqueIndexOfTheParentIsNotTakenForCorrectedOnTheSubtype() {
    insert("Base", new Document("_id", 1).append("a", 1));
    database.command("sql", "CREATE DOCUMENT TYPE Derived EXTENDS Base");
    insert("Derived", new Document("_id", 2).append("a", 2));
    final DocumentType derived = database.getSchema().getType("Derived");
    assertThat(MongoDBCollectionWrapper.areKeysMarked(derived)).isTrue();

    sql("INSERT INTO Derived SET _id = 3, a = 3");
    MongoDBCollectionWrapper.createKeyIndex(database, "Base", MongoKeys.multikeyIndexPropertyOf(new String[] { "a" }));

    insert("Derived", new Document("_id", 4).append("a", 4));
    assertThat(MongoDBCollectionWrapper.areKeysMarked(derived)).isTrue();
    assertThatThrownBy(() -> insert("Derived", new Document("_id", 5).append("a", 3))).isInstanceOf(DuplicatedKeyException.class);
  }

  /** The index that could not be built leaves the collection as corrected as it was. */
  @Test
  void aUniqueIndexThatFailsKeepsTheMark() {
    insert("Failed", new Document("_id", 1).append("a", 1), new Document("_id", 2).append("a", 1));
    assertThatThrownBy(() -> createUniqueIndex("Failed", new Document("a", 1))).isInstanceOf(RuntimeException.class);
    assertThat(MongoKeys.uniquePaths(database.getSchema().getType("Failed"))).isEmpty();
    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Failed"))).isTrue();
  }

  /** A failure that passes (a write conflict, a lock) puts the correction off, and does not give it up until the next restart. */
  @Test
  void aCorrectionThatFailedIsTriedAgain() {
    insert("Again", new Document("_id", 1));
    asAnEarlierRelease("Again", () -> database.newDocument("Again").set("_id", 1).set("k", "duplicate").save());
    final DocumentType type = database.getSchema().getType("Again");

    final long delay = MongoDBCollectionWrapper.keysReconcileRetryMs;
    try {
      warningsOf(() -> insert("Again", new Document("_id", 2)), () -> {
        throw new ConcurrentModificationException("a conflict that passes");
      });
      insert("Again", new Document("_id", 3));
      assertThat(type.getCustomValue(MongoDBCollectionWrapper.KEYS_RECONCILED)).as("not scanned again on every write").isNull();

      MongoDBCollectionWrapper.keysReconcileRetryMs = 0;
      insert("Again", new Document("_id", 4));
      assertThat(MongoDBCollectionWrapper.areKeysMarked(type)).isTrue();
    } finally {
      MongoDBCollectionWrapper.keysReconcileRetryMs = delay;
    }
  }

  /** The second save of a record in a transaction is refused and the caller goes on: the _id and its key are of one value. */
  @Test
  void aRefusedSaveOfAnUpdatedRecordStoresNoKeyOfAnotherValue() {
    insert("Refused", new Document("_id", 2).append("k", "two"));
    final RID rid = database.query("sql", "SELECT FROM Refused WHERE k = 'two'").next().getIdentity().orElseThrow();

    assertThatThrownBy(() -> database.transaction(() -> {
      database.newDocument("Refused").set("_id", 1).save();
      final MutableDocument record = rid.asDocument().modify();
      record.set("z", 1).save();
      assertThatThrownBy(() -> record.set("_id", 1).save()).isInstanceOf(DuplicatedKeyException.class);
    }, false, 1)).isInstanceOf(DuplicatedKeyException.class);
    assertThat(ks("Refused", new Document("_id", 2))).containsExactly("two");

    // with the value taken back, the transaction commits
    database.transaction(() -> {
      database.newDocument("Refused").set("_id", 1).save();
      final MutableDocument record = rid.asDocument().modify();
      record.set("z", 1).save();
      assertThatThrownBy(() -> record.set("_id", 1).save()).isInstanceOf(DuplicatedKeyException.class);
      record.set("_id", 2);
    }, false, 1);
    assertThat(ks("Refused", new Document("_id", 2))).containsExactly("two");
    assertThat(rid.asDocument().getInteger("z")).isEqualTo(1);
  }

  /** Runs {@code work} and answers the warnings the plugin logged about the keys, running {@code onFirst} when the first one is. */
  private static List<String> warningsOf(final Runnable work, final Runnable onFirst) {
    final List<String> warnings = new ArrayList<>();
    final Thread caller = Thread.currentThread();
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new Logger() {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6,
          final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12,
          final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
        log(requester, level, message, exception, context, new Object[] { arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10,
            arg11, arg12, arg13, arg14, arg15, arg16, arg17 });
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object... args) {
        if (Thread.currentThread() != caller || level != Level.WARNING || requester != MongoDBCollectionWrapper.class)
          return;
        warnings.add(message.formatted(args));
        if (warnings.size() == 1 && onFirst != null)
          onFirst.run();
      }

      @Override
      public void flush() {
      }
    });
    try {
      work.run();
    } finally {
      LogManager.instance().setLogger(previous);
    }
    return warnings;
  }

  @Test
  void aReplacementThatChangesNothingKeepsTheKeys() {
    insert("Same", new Document("_id", 1).append("x", 0));
    // one transaction: the second update receives the very instance the first one queued
    database.transaction(() -> {
      update("Same", new Document("_id", 1), new Document("$set", new Document("x", 1).append("k", "kept")));
      assertThat(update("Same", new Document("_id", 1), new Document("_id", 1).append("x", 1).append("k", "kept")).get("nModified")).isEqualTo(0);
    });

    assertThat(ks("Same", new Document("_id", 1))).containsExactly("kept");
    assertThatThrownBy(() -> sql("INSERT INTO Same SET _id = 1")).isInstanceOf(DuplicatedKeyException.class);
  }

  @Test
  void aCollectionWithoutTheIndexChecksTheRecordsOfTheOtherProtocolsToo() {
    // duplicates make the index impossible to build: every insert checks the _id by hand
    database.getSchema().createDocumentType("ByHand");
    sql("INSERT INTO ByHand SET _id = 1");
    sql("INSERT INTO ByHand SET _id = 1");
    insert("ByHand", new Document("_id", 2));
    assertThat(MongoKeys.hasIdKeyIndex(database.getSchema().getType("ByHand"))).isFalse();

    sql("INSERT INTO ByHand SET _id = 3");
    sql("INSERT INTO ByHand SET k = 'no id'");
    for (final int taken : new int[] { 1, 2, 3 })
      assertThatThrownBy(() -> insert("ByHand", new Document("_id", taken))).isInstanceOf(DuplicatedKeyException.class);
    insert("ByHand", new Document("_id", "3"), new Document("_id", null));
    assertThatThrownBy(() -> insert("ByHand", new Document("_id", null))).isInstanceOf(DuplicatedKeyException.class);
  }

  /** Runs a transaction whose writes keep no key, on a collection nobody checked the keys of. */
  private void asAnEarlierRelease(final String collection, final Runnable writes) {
    final LocalSchema schema = database.getSchema().getEmbedded();
    schema.getType(collection).setCustomValue(MongoDBCollectionWrapper.KEYS_RECONCILED, null);
    schema.setDerivedPropertiesProvider(null);
    database.transaction(writes::run);
    MongoKeys.keepOnEveryWrite(database);
  }

  private void sql(final String statement) {
    if (statement.startsWith("CREATE T") || statement.startsWith("CREATE VERTEX TYPE"))
      database.command("sql", statement);
    else
      database.transaction(() -> database.command("sql", statement).close());
  }

  private void createUniqueIndex(final String collection, final Document key) {
    command("createIndexes", collection,
        new Document("indexes", List.of(new Document("key", key).append("name", "unique_" + key.keySet()).append("unique", true))));
  }

  private void insert(final String collection, final Document... documents) {
    database.getSchema().getOrCreateDocumentType(collection);
    new MongoDBCollectionWrapper(database, collection).insertDocuments(List.of(documents));
  }

  private Document update(final String collection, final Document filter, final Document update) {
    return command("update", collection, new Document("updates", List.of(new Document("q", filter).append("u", update))));
  }

  private Document command(final String command, final String collection, final Document arguments) {
    final Document document = new Document(command, collection);
    document.putAll(arguments);
    return wrapper.handleCommand(null, command, document, null, null);
  }

  private List<Document> find(final String collection, final Document filter) {
    final Document reply = command("find", collection, new Document("filter", filter));
    final List<Document> documents = new ArrayList<>();
    for (final Object document : (List<?>) ((Document) reply.get("cursor")).get("firstBatch"))
      documents.add((Document) document);
    return documents;
  }

  private List<Object> ks(final String collection, final Document filter) {
    final List<Object> ks = new ArrayList<>();
    for (final Document document : find(collection, filter))
      ks.add(document.get("k"));
    return ks;
  }
}
