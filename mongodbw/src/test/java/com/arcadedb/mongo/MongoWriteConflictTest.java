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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.network.binary.ServerIsNotTheLeaderException;
import com.arcadedb.schema.DocumentType;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoCredential;
import com.mongodb.MongoWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.bulk.BulkWriteResult;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.result.UpdateResult;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.mongodb.client.model.Filters.eq;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * A write that loses a race with another writer is run again by the server, as {@code mongod} does: a client sees a
 * {@code WriteConflict} (code 112) only inside a multi-document transaction, and a driver does not retry one outside it. The
 * expectation of every test is what {@code mongod} 7.0 answers to the same concurrent calls: no error, and the effect of every call.
 */
class MongoWriteConflictTest extends BaseMongoServerTest {
  private static final int THREADS = 8;
  private static final int PER_THREAD = 40;

  private MongoClient               client;
  private MongoCollection<Document> collection;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("MongoDB:com.arcadedb.mongo.MongoDBProtocolPlugin");
  }

  @BeforeEach
  @Override
  public void beginTest() {
    super.beginTest();
    getDatabase(0);
    client = new MongoClient(new ServerAddress("localhost", getServerMongoPort()),
        MongoCredential.createPlainCredential("root", getDatabaseName(), DEFAULT_PASSWORD_FOR_TESTS.toCharArray()),
        MongoClientOptions.builder().serverSelectionTimeout(5000).maxConnectionIdleTime(0).build());
    client.getDatabase(getDatabaseName()).createCollection("writes");
    collection = client.getDatabase(getDatabaseName()).getCollection("writes");
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    if (client != null)
      client.close();
    super.endTest();
  }

  /** The engine reports a conflict when the commit finds the page changed by another one: a listener that throws it stands for that. */
  @Test
  void aDeleteThatConflictsIsRunAgain() {
    insert("a", "b", "c");
    final AtomicInteger conflicts = new AtomicInteger();
    serverType().getEvents().registerListener((BeforeRecordDeleteListener) record -> {
      if (conflicts.getAndIncrement() == 0)
        throw new ConcurrentModificationException("simulated conflict");
      return true;
    });

    assertThat(collection.deleteOne(eq("name", "b")).getDeletedCount()).isEqualTo(1L);

    assertThat(conflicts.get()).as("the delete conflicted once and ran again").isEqualTo(2);
    assertThat(collection.countDocuments()).isEqualTo(2L);
    assertThat(collection.countDocuments(eq("name", "b"))).isZero();
  }

  @Test
  void anUpdateThatConflictsIsRunAgainAndAppliedOnce() {
    insert("a", "b", "c");
    final AtomicInteger seen = new AtomicInteger();
    // the third record is where the first attempt fails, after the first two were changed in the transaction it rolls back
    serverType().getEvents().registerListener((BeforeRecordUpdateListener) record -> {
      if (seen.incrementAndGet() == 3)
        throw new ConcurrentModificationException("simulated conflict");
      return true;
    });

    final UpdateResult result = collection.updateMany(new Document(), new Document("$inc", new Document("n", 1)));

    assertThat(result.getMatchedCount()).isEqualTo(3L);
    assertThat(result.getModifiedCount()).isEqualTo(3L);
    assertThat(collection.countDocuments(eq("n", 1))).as("every document changed once, not twice").isEqualTo(3L);
  }

  @Test
  void anUpsertThatConflictsIsRunAgainAndCreatesOneDocument() {
    final AtomicInteger conflicts = new AtomicInteger();
    serverType().getEvents().registerListener((BeforeRecordCreateListener) record -> {
      if (conflicts.getAndIncrement() == 0)
        throw new ConcurrentModificationException("simulated conflict");
      return true;
    });

    final UpdateResult result = collection.updateOne(eq("name", "new"), new Document("$set", new Document("v", 1)), new UpdateOptions().upsert(true));

    assertThat(result.getUpsertedId()).isNotNull();
    assertThat(collection.countDocuments()).isEqualTo(1L);
    assertThat(collection.countDocuments(eq("name", "new"))).isEqualTo(1L);
  }

  @Test
  void anInsertThatConflictsIsRunAgain() {
    final AtomicInteger conflicts = new AtomicInteger();
    serverType().getEvents().registerListener((BeforeRecordCreateListener) record -> {
      if (conflicts.getAndIncrement() == 0)
        throw new ConcurrentModificationException("simulated conflict");
      return true;
    });

    collection.insertMany(List.of(new Document("name", "a"), new Document("name", "b"), new Document("name", "c")));

    assertThat(collection.countDocuments()).isEqualTo(3L);
  }

  @Test
  void aConflictThatDoesNotGoAwayIsReportedAfterTheAttemptsAreSpent() {
    insert("a");
    // the shortest wait between the attempts: they are all spent in a moment
    getServerDatabase(0, getDatabaseName()).getConfiguration().setValue(GlobalConfiguration.TX_RETRY_DELAY, 1);
    final AtomicInteger attempts = new AtomicInteger();
    serverType().getEvents().registerListener((BeforeRecordUpdateListener) record -> {
      attempts.incrementAndGet();
      throw new ConcurrentModificationException("simulated conflict");
    });

    final MongoCommandException failure = catchThrowableOfType(MongoCommandException.class,
        () -> collection.updateOne(eq("name", "a"), new Document("$set", new Document("v", 1))));

    assertThat(failure).isNotNull();
    assertThat(failure.getErrorCode()).as("WriteConflict").isEqualTo(112);
    assertThat(attempts.get()).isEqualTo(MongoWriteConflicts.MAX_ATTEMPTS);
    assertThat(collection.countDocuments(eq("v", 1))).isZero();
  }

  /** A follower's refusal of leader-only work is a retryable failure for a client that can go to the leader, not for this node. */
  @Test
  void aRefusalThatHoldsOnThisNodeIsNotRunAgain() {
    insert("a");
    final AtomicInteger attempts = new AtomicInteger();
    serverType().getEvents().registerListener((BeforeRecordUpdateListener) record -> {
      attempts.incrementAndGet();
      throw new ServerIsNotTheLeaderException("simulated refusal", "leader:2424", true);
    });

    final MongoCommandException failure = catchThrowableOfType(MongoCommandException.class,
        () -> collection.updateOne(eq("name", "a"), new Document("$set", new Document("v", 1))));

    assertThat(failure).isNotNull();
    assertThat(failure.getErrorCode()).as("NotWritablePrimary").isEqualTo(10107);
    assertThat(attempts.get()).as("the refusal was not run again").isEqualTo(1);
  }

  /**
   * Two upserts of one command that each lose the creation of their document to another writer: the engine refuses each at the
   * commit with a duplicated key, which a listener throwing it once per document stands for. The second used to be reported as a
   * duplicate key (code 11000) although it is an upsert of a document that exists by then.
   */
  @Test
  void upsertsOfOneCommandThatEachLoseTheCreationOfTheirDocumentAreRunAgain() {
    final Set<Object> lost = ConcurrentHashMap.newKeySet();
    serverType().getEvents().registerListener((BeforeRecordCreateListener) record -> {
      final Object id = record.asDocument().get("_id");
      if (lost.add(id))
        throw new DuplicatedKeyException("writes[_id]", String.valueOf(id), null);
      return true;
    });

    final BulkWriteResult result = collection.bulkWrite(List.of(
        new UpdateOneModel<>(eq("_id", "first"), new Document("$set", new Document("v", 1)), new UpdateOptions().upsert(true)),
        new UpdateOneModel<>(eq("_id", "second"), new Document("$set", new Document("v", 1)), new UpdateOptions().upsert(true))));

    assertThat(result.getUpserts()).hasSize(2);
    assertThat(collection.countDocuments(eq("v", 1))).isEqualTo(2L);
  }

  /**
   * A duplicated key that is no lost race fails again the same way: it is given one more attempt, not the attempts of a conflict, and
   * is reported. The update runs as one transaction and then statement by statement, each with its one more attempt.
   */
  @Test
  void aGenuineDuplicatedKeyOfAnUpsertIsReportedAfterOneMoreAttempt() {
    final AtomicInteger attempts = new AtomicInteger();
    serverType().getEvents().registerListener((BeforeRecordCreateListener) record -> {
      attempts.incrementAndGet();
      throw new DuplicatedKeyException("writes[other]", "taken", null);
    });

    final MongoWriteException failure = catchThrowableOfType(MongoWriteException.class,
        () -> collection.updateOne(eq("_id", "new"), new Document("$set", new Document("v", 1)), new UpdateOptions().upsert(true)));

    assertThat(failure).isNotNull();
    assertThat(failure.getError().getCode()).as("DuplicateKey").isEqualTo(11000);
    assertThat(attempts.get()).as("two attempts of the command, two of its statement").isEqualTo(4);
    assertThat(collection.countDocuments()).isZero();
  }

  @Test
  void concurrentIncrementsOfOneDocumentAreAllApplied() throws Exception {
    collection.insertOne(new Document("_id", "counter").append("n", 0));

    final AtomicInteger failed = new AtomicInteger();
    runConcurrently(thread -> {
      for (int i = 0; i < PER_THREAD; i++)
        try {
          collection.updateOne(new Document("_id", "counter"), new Document("$inc", new Document("n", 1)));
        } catch (final RuntimeException e) {
          failed.incrementAndGet();
        }
      return null;
    });

    assertThat(failed.get()).as("calls answered with an error").isZero();
    assertThat(collection.find(new Document("_id", "counter")).first().get("n")).isEqualTo(THREADS * PER_THREAD);
  }

  @Test
  void concurrentUpsertsOfOneKeyCreateOneDocumentAndApplyEveryIncrement() throws Exception {
    final AtomicInteger failed = new AtomicInteger();
    runConcurrently(thread -> {
      for (int i = 0; i < PER_THREAD; i++)
        try {
          collection.updateOne(new Document("_id", "upserted"), new Document("$inc", new Document("n", 1)), new UpdateOptions().upsert(true));
        } catch (final RuntimeException e) {
          failed.incrementAndGet();
        }
      return null;
    });

    assertThat(failed.get()).as("calls answered with an error").isZero();
    assertThat(collection.countDocuments(new Document("_id", "upserted"))).isEqualTo(1);
    assertThat(collection.find(new Document("_id", "upserted")).first().get("n")).isEqualTo(THREADS * PER_THREAD);
  }

  /**
   * Upserts of a key no document has yet all miss it and all create it: the unique {@code _id} index lets one commit, and the others
   * must find its document and update it, as {@code mongod} does, where they used to be answered a duplicate key (code 11000). Each
   * round races on a key of its own, since only the first writers of a key can lose this way.
   */
  @Test
  void concurrentUpsertsOfAKeyNoDocumentHasYetNeverAnswerADuplicateKey() throws Exception {
    final int rounds = 60;
    final AtomicInteger failed = new AtomicInteger();
    final CyclicBarrier start = new CyclicBarrier(THREADS);
    runConcurrently(thread -> {
      for (int i = 0; i < rounds; i++) {
        start.await(60, TimeUnit.SECONDS);
        try {
          collection.updateOne(new Document("_id", "key" + i), new Document("$inc", new Document("n", 1)), new UpdateOptions().upsert(true));
        } catch (final RuntimeException e) {
          failed.incrementAndGet();
        }
      }
      return null;
    });

    assertThat(failed.get()).as("calls answered with an error").isZero();
    assertThat(collection.countDocuments()).isEqualTo(rounds);
    assertThat(collection.countDocuments(eq("n", THREADS))).as("keys every upsert was applied to").isEqualTo(rounds);
  }

  @Test
  void concurrentUpdateManyCallsOverTheSameDocumentsAreAllApplied() throws Exception {
    final List<Document> documents = new ArrayList<>();
    for (int i = 0; i < 100; i++)
      documents.add(new Document("_id", i).append("n", 0));
    collection.insertMany(documents);

    final int rounds = 5;
    final AtomicInteger failed = new AtomicInteger();
    runConcurrently(thread -> {
      for (int i = 0; i < rounds; i++)
        try {
          collection.updateMany(new Document(), new Document("$inc", new Document("n", 1)));
        } catch (final RuntimeException e) {
          failed.incrementAndGet();
        }
      return null;
    });

    assertThat(failed.get()).as("calls answered with an error").isZero();
    long total = 0;
    for (final Document document : collection.find())
      total += ((Number) document.get("n")).longValue();
    assertThat(total).isEqualTo(100L * THREADS * rounds);
  }

  private void insert(final String... names) {
    for (final String name : names)
      collection.insertOne(new Document("name", name));
  }

  private DocumentType serverType() {
    final Database database = getServerDatabase(0, getDatabaseName());
    return database.getSchema().getType("writes");
  }

  private void runConcurrently(final ThreadWork work) throws Exception {
    final ExecutorService executor = Executors.newFixedThreadPool(THREADS);
    try {
      final List<Future<Void>> futures = new ArrayList<>();
      for (int t = 0; t < THREADS; t++) {
        final int thread = t;
        futures.add(executor.submit(() -> work.run(thread)));
      }
      for (final Future<Void> future : futures)
        future.get(120, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }
  }

  @FunctionalInterface
  private interface ThreadWork {
    Void run(int thread) throws Exception;
  }
}
