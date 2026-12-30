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

import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A replica gets the index a leader created from a schema load, not from {@code CREATE INDEX} (issue #16289). A transaction open on the
 * replica that had written to the type answered through it by the committed values. The load registers the indexes it binds for the first
 * time, and only those, so they are hidden from that transaction as they are on the leader (issue #14689).
 * <p>
 * Two databases stand for the two nodes: the second is a copy of the first, and gets a schema change the way a replica applies one: the
 * new files, the schema document, then the incremental refresh or the full load. The thread of the test holds the transaction on it.
 */
class IndexFromSchemaLoadDuringTransactionTest {
  private static final String LEADER_PATH  = "target/databases/IndexFromSchemaLoad-leader";
  private static final String REPLICA_PATH = "target/databases/IndexFromSchemaLoad-replica";

  private final ExecutorService  applyThread = Executors.newSingleThreadExecutor();
  private       DatabaseInternal leader;
  private       DatabaseInternal replica;

  @BeforeEach
  void createLeader() {
    FileUtils.deleteRecursively(new File(LEADER_PATH));
    FileUtils.deleteRecursively(new File(REPLICA_PATH));
    leader = (DatabaseInternal) new DatabaseFactory(LEADER_PATH).create();
    onLeader("CREATE VERTEX TYPE T BUCKETS 2", "CREATE PROPERTY T.n INTEGER", "CREATE PROPERTY T.id INTEGER",
        "CREATE PROPERTY T.v ARRAY_OF_FLOATS", "CREATE VERTEX TYPE U", "CREATE PROPERTY U.n INTEGER");
    leader.transaction(() -> onLeader("INSERT INTO T SET id = 1, n = 1, v = [1.0, 0.0]", "INSERT INTO T SET id = 3, n = 3, v = [0.0, 1.0]"));
  }

  @AfterEach
  void dropBoth() throws Exception {
    applyThread.shutdown();
    assertThat(applyThread.awaitTermination(1, TimeUnit.MINUTES)).isTrue();
    if (replica != null) {
      if (replica.isTransactionActive())
        replica.rollback();
      replica.drop();
    }
    leader.drop();
  }

  @ParameterizedTest
  @CsvSource({ "NOTUNIQUE,false", "NOTUNIQUE,true", "NOTUNIQUE_HASH,false", "NOTUNIQUE_HASH,true" })
  void aNewIndexIsHiddenFromTheTransactionThatWrote(final String indexType, final boolean fullLoad) throws Exception {
    startReplica();
    writeOnReplica();
    onLeader("CREATE INDEX ON T (n) " + indexType);
    apply(fullLoad);

    assertReadsItsWrites();
    assertThat(plan("SELECT id FROM T WHERE n = 5")).doesNotContain("FETCH FROM INDEX");
    assertThatThrownBy(() -> replica.lookupByKey("T", "n", 5)).isInstanceOf(ConcurrentModificationException.class);

    // the entries it owes are queued by its commit, once
    replica.commit();
    assertReadsItsWrites();
    assertThat(plan("SELECT id FROM T WHERE n = 5")).contains("FETCH FROM INDEX");
    assertThat(replica.getSchema().getIndexByName("T[n]").countEntries()).isEqualTo(3);
  }

  /** The leader drops the index and creates it again: the new one is another index, in a schema change that retires the old files. */
  @Test
  void anIndexCreatedAgainIsHidden() throws Exception {
    onLeader("CREATE INDEX ON T (n) NOTUNIQUE");
    startReplica();
    writeOnReplica();
    assertThat(plan("SELECT id FROM T WHERE n = 5")).contains("FETCH FROM INDEX");

    onLeader("DROP INDEX `T[n]`", "CREATE INDEX ON T (n) NOTUNIQUE");
    apply(false);

    assertReadsItsWrites();
    assertThat(plan("SELECT id FROM T WHERE n = 5")).doesNotContain("FETCH FROM INDEX");
    replica.commit();
    assertReadsItsWrites();
    assertThat(replica.getSchema().getIndexByName("T[n]").countEntries()).isEqualTo(3);
  }

  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void anIndexThatWasThereStaysInUse(final boolean fullLoad) throws Exception {
    onLeader("CREATE INDEX ON T (n) NOTUNIQUE", "CREATE INDEX ON T (id) UNIQUE_HASH",
        "CREATE INDEX ON T (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'COSINE'}");
    startReplica();
    writeOnReplica();

    onLeader("CREATE PROPERTY U.other STRING");
    apply(fullLoad);

    // the property took numbers of the sequence (issue #14770), no index did
    assertThat(manager().getIndexesRegisteredSince(-1)).isEmpty();
    assertReadsItsWrites();
    assertThat(plan("SELECT id FROM T WHERE n = 5")).contains("FETCH FROM INDEX");
    replica.commit();
    assertThat(replica.getSchema().getIndexByName("T[n]").countEntries()).isEqualTo(3);
    assertThat(replica.getSchema().getIndexByName("T[id]").countEntries()).isEqualTo(3);
  }

  /** A compaction replaces the files of an index, and the name of a vector one: it is the same index. */
  @ParameterizedTest
  @CsvSource({ "T[n]", "T[v]" })
  void aCompactedIndexIsNotANewOne(final String indexName) throws Exception {
    leader.getSchema().buildTypeIndex("T", new String[] { "n" }).withType(Schema.INDEX_TYPE.LSM_TREE).withPageSize(4096).create();
    onLeader("CREATE INDEX ON T (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'COSINE'}");
    // enough pages of the index on n for a compaction to have something to do
    leader.transaction(() -> {
      for (int i = 0; i < 3_000; i++)
        leader.newVertex("T").set("id", 100 + i).set("n", 100 + i).save();
    });
    startReplica();
    writeOnReplica();
    final Set<Integer> before = fileIds(leader);

    final TypeIndex index = (TypeIndex) leader.getSchema().getIndexByName(indexName);
    assertThat(index.scheduleCompaction()).isTrue();
    assertThat(index.compact()).isTrue();
    assertThat(fileIds(leader)).as("the compaction replaced files").isNotEqualTo(before);
    apply(false);

    assertThat(manager().getIndexesRegisteredSince(-1)).isEmpty();
    assertThat(plan("SELECT id FROM T WHERE n = 5")).contains("FETCH FROM INDEX");
  }

  /** The registration follows an index the leader compacts after it created it, so what the transaction owes it is not forgotten. */
  @Test
  void aNewVectorIndexStaysHiddenWhenItIsCompacted() throws Exception {
    startReplica();
    writeOnReplica();
    onLeader("CREATE INDEX ON T (v) LSM_VECTOR METADATA {dimensions: 2, similarity: 'COSINE'}");
    apply(false);
    final Map<String, Long> registered = new TreeMap<>(manager().getIndexesRegisteredSince(-1));
    assertThat(registered).hasSize(2);

    final TypeIndex index = (TypeIndex) leader.getSchema().getIndexByName("T[v]");
    assertThat(index.scheduleCompaction()).isTrue();
    assertThat(index.compact()).isTrue();
    apply(false);

    final Map<String, Long> after = new TreeMap<>(manager().getIndexesRegisteredSince(-1));
    assertThat(after.keySet()).isNotEqualTo(registered.keySet()).allMatch(replica.getSchema()::existsIndex);
    assertThat(after.values()).containsExactlyInAnyOrderElementsOf(registered.values());
    assertThat(((TypeIndex) replica.getSchema().getIndexByName("T[v]")).isHiddenFromTransaction()).isTrue();
  }

  @Test
  void theRegistrationOfADroppedIndexIsForgotten() throws Exception {
    startReplica();
    onLeader("CREATE INDEX ON T (n) NOTUNIQUE");
    apply(false);
    assertThat(manager().getIndexesRegisteredSince(-1)).hasSize(2);

    onLeader("DROP INDEX `T[n]`");
    apply(false);
    assertThat(manager().getIndexesRegisteredSince(-1)).isEmpty();
  }

  /** Neither the open of a database nor a type created with its indexes has a transaction an index can be hidden from. */
  @Test
  void theOpenAndANewTypeRegisterNothing() throws Exception {
    onLeader("CREATE INDEX ON T (n) NOTUNIQUE");
    startReplica();
    assertThat(manager().getIndexRegistrationSequence()).isZero();

    onLeader("CREATE VERTEX TYPE W EXTENDS T", "CREATE PROPERTY W.name STRING", "CREATE INDEX ON W (name) UNIQUE");
    writeOnReplica();
    apply(false);
    assertThat(manager().getIndexesRegisteredSince(-1)).isEmpty();

    replica.command("sql", "INSERT INTO W SET id = 7, n = 7, name = 'x'").close();
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 7")).containsExactly(7);
    assertThat(ids("sql", "SELECT id FROM W WHERE name = 'x'")).containsExactly(7);
    replica.commit();
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 7")).containsExactly(7);
  }

  /** A transaction that has written to other types only uses the index, and its commit has nothing to add. */
  @Test
  void theIndexOfAnotherTypeIsInUse() throws Exception {
    startReplica();
    replica.begin();
    replica.command("sql", "INSERT INTO U SET n = 1").close();
    onLeader("CREATE INDEX ON T (n) NOTUNIQUE");
    apply(false);

    assertThat(plan("SELECT id FROM T WHERE n = 3")).contains("FETCH FROM INDEX");
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 3")).containsExactly(3);
    replica.command("sql", "INSERT INTO T SET id = 8, n = 8").close();
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 8")).containsExactly(8);
    replica.commit();
    assertThat(replica.getSchema().getIndexByName("T[n]").countEntries()).isEqualTo(3);
  }

  /**
   * On a replica the leader refuses the transaction for the schema change, and the client retries it. What the new index refuses must not
   * turn that into a final answer: the retry can find the record that holds the key and not create another.
   */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aDuplicateInANewUniqueIndexIsRetryableOnAReplica(final boolean asLeader) throws Exception {
    startReplica();
    replica.begin();
    replica.command("sql", "INSERT INTO T SET id = 2, n = 3").close();
    onLeader("CREATE INDEX ON T (n) UNIQUE");
    apply(false);

    final TransactionContext tx = replica.getTransaction();
    assertThatThrownBy(() -> tx.commit1stPhase(asLeader))
        .isInstanceOf(asLeader ? DuplicatedKeyException.class : ConcurrentModificationException.class);
    assertThat(tx.isActive()).isFalse();
  }

  /**
   * One load brings an index and a constraint (issue #14770), and each keeps its own answer: a record that violates the constraint is
   * refused for good on every node, whatever the new index makes of it, and one that meets it is refused by the index alone, or stored.
   */
  @ParameterizedTest
  @CsvSource({ "50,false,VIOLATION", "50,true,VIOLATION", "3,false,DUPLICATE", "3,true,DUPLICATE", "5,true,STORED" })
  void anIndexAndAConstraintOfTheSameLoadKeepTheirAnswers(final int n, final boolean asLeader, final String outcome) throws Exception {
    startReplica();
    replica.begin();
    // the second record is a duplicate too when the first one violates the constraint
    replica.command("sql", "INSERT INTO T SET id = 2, n = " + n).close();
    if (outcome.equals("VIOLATION"))
      replica.command("sql", "INSERT INTO T SET id = 4, n = 3").close();
    onLeader("CREATE INDEX ON T (n) UNIQUE", "ALTER PROPERTY T.n MAX 10");
    apply(false);

    assertThat(replica.getSchema().getType("T").getProperty("n").getMax()).isEqualTo("10");
    assertThat(((TypeIndex) replica.getSchema().getIndexByName("T[n]")).isHiddenFromTransaction()).isTrue();
    final TransactionContext tx = replica.getTransaction();
    switch (outcome) {
    case "VIOLATION" -> assertThatThrownBy(() -> tx.commit1stPhase(asLeader)).isInstanceOf(ValidationException.class);
    case "DUPLICATE" -> assertThatThrownBy(() -> tx.commit1stPhase(asLeader))
        .isInstanceOf(asLeader ? DuplicatedKeyException.class : ConcurrentModificationException.class);
    default -> {
      replica.commit();
      assertThat(replica.getSchema().getIndexByName("T[n]").countEntries()).isEqualTo(3);
    }
    }
    assertThat(replica.isTransactionActive()).isFalse();
  }

  /** The locks were taken before the index existed: that its files are not among them is no fault of the caller. */
  @Test
  void aTransactionWithExplicitLocksIsRetryableOnAReplica() throws Exception {
    startReplica();
    replica.begin();
    replica.acquireLock().type("T").lock();
    replica.command("sql", "INSERT INTO T SET id = 2, n = 5").close();
    onLeader("CREATE INDEX ON T (n) NOTUNIQUE");
    apply(false);

    assertThatThrownBy(() -> replica.getTransaction().commit1stPhase(false)).isInstanceOf(ConcurrentModificationException.class);
  }

  /** A duplicate in an index that was there is the answer it has always been, whether or not another index is new. */
  @ParameterizedTest
  @ValueSource(strings = { "", "NOTUNIQUE", "UNIQUE" })
  void aDuplicateInAnIndexThatWasThereIsNotRetryable(final String newIndex) throws Exception {
    onLeader("CREATE INDEX ON T (id) UNIQUE");
    startReplica();
    replica.begin();
    replica.command("sql", "INSERT INTO T SET id = 3, n = 9").close();
    if (!newIndex.isEmpty()) {
      onLeader("CREATE INDEX ON T (n) " + newIndex);
      apply(false);
    }

    assertThatThrownBy(() -> replica.getTransaction().commit1stPhase(false)).isInstanceOf(DuplicatedKeyException.class);
  }

  /** From the announcement on, whatever the moment the transaction began and wrote at, it does not read an index that lacks its writes. */
  @Test
  void aTransactionThatBeginsWhileTheIndexIsBeingPublishedIsNotLeftOut() {
    startReplica();
    final int bucketId = replica.getSchema().getType("T").getBuckets(false).getFirst().getFileId();
    final TransactionManager manager = manager();

    replica.begin();
    replica.command("sql", "INSERT INTO T SET id = 2, n = 5").close();
    replica.command("sql", "INSERT INTO T SET id = 4, n = 5").close();
    final TransactionContext before = replica.getTransaction();

    manager.indexesBeingRegistered(Set.of("I"));
    assertThat(before.mayHideIndexes()).isTrue();
    assertThat(before.wroteToBucketBefore(bucketId, manager.getIndexRegisteredAt("I"))).isTrue();

    replica.begin();
    replica.command("sql", "INSERT INTO T SET id = 5, n = 5").close();
    replica.command("sql", "INSERT INTO T SET id = 6, n = 5").close();
    final TransactionContext during = replica.getTransaction();
    assertThat(during.mayHideIndexes()).as("its writes can be older than the publication").isTrue();
    assertThat(during.wroteToBucketBefore(bucketId, manager.getIndexRegisteredAt("I"))).isTrue();

    manager.indexesRegistered(Set.of("I"), "I"::equals);
    assertThat(during.mayHideIndexes()).isTrue();
    assertThat(during.wroteToBucketBefore(bucketId, manager.getIndexRegisteredAt("I"))).isTrue();
    replica.rollback();

    replica.begin();
    replica.command("sql", "INSERT INTO T SET id = 5, n = 5").close();
    replica.command("sql", "INSERT INTO T SET id = 6, n = 5").close();
    assertThat(replica.getTransaction().mayHideIndexes()).as("it began after").isFalse();
    assertThat(replica.getTransaction().wroteToBucketBefore(bucketId, manager.getIndexRegisteredAt("I"))).isFalse();
    replica.rollback();
    replica.rollback();
  }

  /**
   * A record keeps the type it was loaded with, which a load replaces (issue #16316): saved for the first time after the index arrived, it
   * was missed by the index, and by every reader of it once committed. {@code n} has a value already, {@code m} comes with the index.
   */
  @ParameterizedTest
  @CsvSource({ "n,NOTUNIQUE,false,false", "n,NOTUNIQUE,true,true", "n,UNIQUE,false,true", "n,UNIQUE,true,false", "n,NOTUNIQUE_HASH,false,false",
      "m,NOTUNIQUE,false,true", "m,NOTUNIQUE,true,false", "m,UNIQUE,false,false", "m,UNIQUE,true,true" })
  void aRecordLoadedBeforeTheIndexIsIndexedByItsUpdate(final String property, final String indexType, final boolean fullLoad,
      final boolean modifiedBefore) throws Exception {
    startReplica();
    replica.begin();
    final Document loaded = load(3);
    final MutableDocument modified = modifiedBefore ? loaded.modify() : null;
    createIndex(property, indexType);
    apply(fullLoad);

    (modified != null ? modified : loaded.modify()).set(property, 6).save();
    assertIndexed(property, 6, 3);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 3")).hasSize(property.equals("n") ? 0 : 1);
    // a second save is compared with what the first one queued
    loaded.modify().set(property, 7).save();
    assertThat(ids("sql", "SELECT id FROM T WHERE " + property + " = 6")).isEmpty();
    assertIndexed(property, 7, 3);

    replica.commit();
    assertThat(ids("sql", "SELECT id FROM T WHERE " + property + " = 6")).isEmpty();
    assertIndexed(property, 7, 3);
    assertIndexMatchesTheRecords(property);
  }

  @ParameterizedTest
  @CsvSource({ "NOTUNIQUE,false", "NOTUNIQUE,true", "UNIQUE,false", "UNIQUE,true" })
  void aRecordLoadedBeforeTheIndexLeavesItWhenDeleted(final String indexType, final boolean fullLoad) throws Exception {
    startReplica();
    replica.begin();
    final Document loaded = load(3);
    createIndex("n", indexType);
    apply(fullLoad);

    loaded.delete();
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 3")).isEmpty();
    assertThat(replica.lookupByKey("T", "n", 3).hasNext()).isFalse();
    replica.commit();
    assertThat(replica.lookupByKey("T", "n", 3).hasNext()).isFalse();
    assertIndexMatchesTheRecords("n");
  }

  /** The transaction began after the index arrived, so nothing refuses its commit for the schema change: only the save can index it. */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aRecordOfAnEarlierTransactionIsIndexed(final boolean fullLoad) throws Exception {
    startReplica();
    final Document loaded = load(3);
    final MutableDocument created = replica.newVertex("T").set("id", 2);
    createIndex("n", "UNIQUE");
    apply(fullLoad);

    replica.transaction(() -> {
      loaded.modify().set("n", 6).save();
      created.set("n", 5).save();
    }, false, 1);
    assertIndexed("n", 6, 3);
    assertIndexed("n", 5, 2);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 3")).isEmpty();
    assertIndexMatchesTheRecords("n");

    // what is assigned after the save is the commit's to index
    replica.begin();
    final MutableDocument again = loaded.modify();
    again.set("n", 7).save();
    again.set("n", 8);
    replica.commit();
    assertIndexed("n", 8, 3);
    assertIndexMatchesTheRecords("n");
  }

  @Test
  void aRecordLoadedBeforeAUniqueIndexCannotTakeAKeyOfIt() throws Exception {
    startReplica();
    final Document loaded = load(3);
    createIndex("n", "UNIQUE");
    apply(false);

    assertThatThrownBy(() -> replica.transaction(() -> loaded.modify().set("n", 1).save(), false, 1))
        .isInstanceOf(DuplicatedKeyException.class);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 1")).containsExactly(1);
  }

  /** The first save is owed an entry and the second queues one: refused, as where the index is created, and the retry can keep the record. */
  @Test
  void aRecordSavedOnBothSidesOfTheIndexIsRetryable() throws Exception {
    startReplica();
    replica.begin();
    final Document loaded = load(3);
    loaded.modify().set("n", 5).save();
    createIndex("n", "NOTUNIQUE");
    apply(false);

    loaded.modify().set("n", 6).save();
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 6")).containsExactly(3);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 5")).isEmpty();
    assertThatThrownBy(replica::commit).isInstanceOf(ConcurrentModificationException.class);

    replica.transaction(() -> loaded.modify().set("n", 6).save(), false, 1);
    assertIndexed("n", 6, 3);
    assertIndexMatchesTheRecords("n");
  }

  /** The index belongs to the super type, whose version the record's own type is bound to. */
  @Test
  void aRecordOfASubtypeIsIndexedByAnIndexOfTheSuperType() throws Exception {
    onLeader("CREATE VERTEX TYPE S EXTENDS T");
    leader.transaction(() -> onLeader("INSERT INTO S SET id = 4, n = 4"));
    startReplica();
    replica.begin();
    final Document loaded = load(4);
    createIndex("n", "NOTUNIQUE");
    apply(false);

    loaded.modify().set("n", 6).save();
    assertIndexed("n", 6, 4);
    replica.commit();
    assertIndexed("n", 6, 4);
    assertIndexMatchesTheRecords("n");
  }

  /** The record's type lists an index that is gone: with another one in its place, or none. */
  @ParameterizedTest
  @CsvSource({ "false,false", "false,true", "true,false", "true,true" })
  void aRecordLoadedBeforeAnIndexWasDroppedIsSaved(final boolean createdAgain, final boolean fullLoad) throws Exception {
    createIndex("n", "NOTUNIQUE");
    startReplica();
    replica.begin();
    final Document loaded = load(3);
    onLeader("DROP INDEX `T[n]`");
    if (createdAgain)
      createIndex("n", "NOTUNIQUE");
    apply(fullLoad);

    loaded.modify().set("n", 6).save();
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 6")).containsExactly(3);
    replica.commit();
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 6")).containsExactly(3);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 3")).isEmpty();
    if (createdAgain)
      assertIndexMatchesTheRecords("n");
  }

  /**
   * The index is on a property a module computes for it (issue #12592): the save has to compute it, or there is no key to index. Computed
   * for the type that has the bucket of the record, also when another bucket of the type went to another one.
   */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aRecordLoadedBeforeAnIndexOnADerivedPropertyIsIndexed(final boolean otherBucketMoved) throws Exception {
    startReplica();
    replica.getSchema().getEmbedded().setDerivedPropertiesProvider(
        type -> type.getIndexesByProperties("m").isEmpty() ? null : record -> record.set("m", record.getInteger("n") * 10));
    replica.begin();
    final Bucket first = replica.getSchema().getType("T").getBuckets(false).getFirst();
    final Document loaded = load(1).getIdentity().getBucketId() == first.getFileId() ? load(3) : load(1);
    assertThat(loaded.getIdentity().getBucketId()).isNotEqualTo(first.getFileId());
    final MutableDocument created = replica.newVertex("T").set("id", 2).set("n", 5);
    if (otherBucketMoved)
      onLeader("ALTER TYPE T BUCKET -" + first.getName(), "ALTER TYPE U BUCKET +" + first.getName());
    createIndex("m", "UNIQUE");
    apply(false);

    loaded.modify().set("n", 6).save();
    created.save(replica.getSchema().getBucketById(loaded.getIdentity().getBucketId()).getName());
    assertIndexed("m", 60, loaded.getInteger("id"));
    assertIndexed("m", 50, 2);
    replica.commit();
    assertIndexed("m", 60, loaded.getInteger("id"));
    assertIndexed("m", 50, 2);
    assertIndexMatchesTheRecords("m");
  }

  /** The bucket left its type with the record: no index covers it, neither the new one nor the one the record was in. */
  @Test
  void aRecordWhoseBucketLeftTheTypeIsSavedWithoutAnIndex() throws Exception {
    onLeader("CREATE INDEX ON T (n) NOTUNIQUE");
    startReplica();
    final Document loaded = load(3);
    onLeader("ALTER TYPE T BUCKET -" + replica.getSchema().getBucketById(loaded.getIdentity().getBucketId()).getName());
    apply(false);

    replica.transaction(() -> loaded.modify().set("n", 1).save(), false, 1);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 1")).containsExactly(1);
    assertIndexMatchesTheRecords("n");
  }

  /** On the node that runs the statement the type is changed in place, and the record sees the index. */
  @ParameterizedTest
  @CsvSource({ "n,NOTUNIQUE", "n,UNIQUE", "m,NOTUNIQUE", "m,UNIQUE" })
  void aRecordLoadedBeforeCreateIndexOnTheSameDatabaseIsIndexed(final String property, final String indexType) throws Exception {
    startReplica();
    replica.begin();
    final Document updated = load(3);
    final Document deleted = load(1);
    applyThread.submit(() -> {
      if (property.equals("m"))
        replica.command("sql", "CREATE PROPERTY T.m INTEGER").close();
      replica.command("sql", "CREATE INDEX ON T (" + property + ") " + indexType + " NULL_STRATEGY SKIP").close();
    }).get(2, TimeUnit.MINUTES);

    updated.modify().set(property, 6).save();
    deleted.delete();
    assertIndexed(property, 6, 3);
    assertThat(ids("sql", "SELECT id FROM T WHERE n = 1")).isEmpty();
    replica.commit();
    assertIndexed(property, 6, 3);
    assertIndexMatchesTheRecords(property);
  }

  private void createIndex(final String property, final String indexType) {
    if (property.equals("m"))
      onLeader("CREATE PROPERTY T.m INTEGER");
    onLeader("CREATE INDEX ON T (" + property + ") " + indexType + " NULL_STRATEGY SKIP");
  }

  private Document load(final int id) {
    for (final var records = replica.iterateType("T", true); records.hasNext(); ) {
      final Document record = records.next().asDocument();
      if (record.getInteger("id") == id)
        return record;
    }
    throw new IllegalStateException("No record " + id);
  }

  /** Asked through the index, which has to be the one the query uses. */
  private void assertIndexed(final String property, final int value, final int id) {
    assertThat(plan("SELECT id FROM T WHERE " + property + " = " + value)).contains("FETCH FROM INDEX");
    assertThat(ids("sql", "SELECT id FROM T WHERE " + property + " = " + value)).containsExactly(id);
    assertThat(replica.lookupByKey("T", property, value).next().asDocument().getInteger("id")).isEqualTo(id);
  }

  /** One entry for each record with a value, by a scan of the records. */
  private void assertIndexMatchesTheRecords(final String property) {
    long withValue = 0;
    for (final var records = replica.iterateType("T", true); records.hasNext(); )
      if (records.next().asDocument().get(property) != null)
        ++withValue;
    assertThat(replica.getSchema().getIndexByName("T[" + property + "]").countEntries()).isEqualTo(withValue);
  }

  private void startReplica() {
    leader.close();
    FileUtils.deleteRecursively(new File(REPLICA_PATH));
    try {
      FileUtils.copyDirectory(new File(LEADER_PATH), new File(REPLICA_PATH));
    } catch (final IOException e) {
      throw new IllegalStateException(e);
    }
    leader = (DatabaseInternal) new DatabaseFactory(LEADER_PATH).open();
    replica = (DatabaseInternal) new DatabaseFactory(REPLICA_PATH).open();
  }

  private void writeOnReplica() {
    replica.begin();
    replica.command("sql", "INSERT INTO T SET id = 2, n = 5, v = [0.5, 0.5]").close();
    replica.command("sql", "UPDATE T SET n = 6 WHERE id = 3").close();
  }

  private void onLeader(final String... statements) {
    for (final String statement : statements)
      leader.command("sql", statement).close();
  }

  /** Brings the replica to the schema of the leader, in one schema change, on another thread than the one with the transaction. */
  private void apply(final boolean fullLoad) throws Exception {
    applyThread.submit(() -> {
      applySchemaChange(fullLoad);
      return null;
    }).get(2, TimeUnit.MINUTES);
  }

  private void applySchemaChange(final boolean fullLoad) throws IOException {
    leader.getPageManager().waitAllPagesOfDatabaseAreFlushed(leader);

    final Set<Integer> held = fileIds(replica);
    for (final ComponentFile file : leader.getFileManager().getFiles())
      if (file != null && !held.contains(file.getFileId())) {
        final Path target = Path.of(REPLICA_PATH, new File(file.getFilePath()).getName());
        Files.copy(Path.of(file.getFilePath()), target, StandardCopyOption.REPLACE_EXISTING);
        replica.getFileManager().getOrCreateFile(file.getFileId(), replica.getDatabasePath() + File.separator + target.getFileName());
      }

    final Set<Integer> retired = new HashSet<>(held);
    retired.removeAll(fileIds(leader));

    final LocalSchema schema = replica.getSchema().getEmbedded();
    schema.update(leader.getSchema().getEmbedded().toJSON());
    if (fullLoad || !schema.loadIncremental(ComponentFile.MODE.READ_WRITE, retired, Set.of()))
      schema.load(ComponentFile.MODE.READ_WRITE, true, false, retired);

    for (final Integer fileId : retired) {
      replica.getPageManager().deleteFile(replica, fileId);
      replica.getFileManager().dropFile(fileId);
      schema.removeFile(fileId);
    }
  }

  private static Set<Integer> fileIds(final DatabaseInternal database) {
    final Set<Integer> ids = new HashSet<>();
    for (final ComponentFile file : database.getFileManager().getFiles())
      if (file != null)
        ids.add(file.getFileId());
    return ids;
  }

  private TransactionManager manager() {
    return replica.getTransactionManager();
  }

  private void assertReadsItsWrites() {
    for (final String language : new String[] { "sql", "opencypher" }) {
      assertThat(ids(language, byN(language, "= 5"))).as(language).containsExactly(2);
      assertThat(ids(language, byN(language, "= 6"))).as(language).containsExactly(3);
      assertThat(ids(language, byN(language, "= 3"))).as(language).isEmpty();
      assertThat(ids(language, byN(language, "> 0"))).as(language).containsExactlyInAnyOrder(1, 2, 3);
    }
  }

  private static String byN(final String language, final String condition) {
    return language.equals("sql") ? "SELECT id FROM T WHERE n " + condition : "MATCH (t:T) WHERE t.n " + condition + " RETURN t.id AS id";
  }

  private List<Integer> ids(final String language, final String query) {
    final List<Integer> ids = new ArrayList<>();
    try (final ResultSet rs = replica.query(language, query)) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").intValue());
    }
    return ids;
  }

  private String plan(final String sql) {
    try (final ResultSet rs = replica.query("sql", "EXPLAIN " + sql)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }
}
