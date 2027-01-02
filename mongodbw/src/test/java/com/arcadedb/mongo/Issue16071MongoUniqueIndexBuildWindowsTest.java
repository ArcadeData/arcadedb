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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityDatabaseUser.ACCESS;
import com.arcadedb.security.SecurityDatabaseUser.DATABASE_ACCESS;
import de.bwaldvogel.mongo.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.ConcurrentModificationException;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * Issue #16071: the windows around the build of a unique index of the MongoDB protocol on a collection that has subtypes. A write of a
 * subtype shares the lock of every collection it extends, and looks again at the keys once it holds them; the permission to build the
 * {@code _id} index is asked before its exclusive locks; what is remembered of a collection is not left to a type that takes its name;
 * an index dropped while the indexes are looked at is none.
 * <p>
 * The tests that need a build in progress hold its locks on the test thread, so a command that must wait for it parks, and one that
 * must not answers.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue16071MongoUniqueIndexBuildWindowsTest {
  private static final String PATH         = "target/databases/Issue16071MongoUniqueIndexBuildWindowsTest";
  // a bound for a hang, never a latency: a command that answers does so at once
  private static final long   HANG_SECONDS = 60L;

  private DatabaseFactory        factory;
  private Database               database;
  private MongoDBDatabaseWrapper wrapper;
  private ExecutorService        executor;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    wrapper = new MongoDBDatabaseWrapper(database, null, null);
    executor = Executors.newCachedThreadPool();
  }

  @AfterEach
  void tearDown() throws InterruptedException {
    // the commands that were parked on a lock go on once it is released: they end before the database they run on is dropped
    executor.shutdown();
    if (!executor.awaitTermination(HANG_SECONDS, TimeUnit.SECONDS))
      executor.shutdownNow();
    bind(null);
    while (database.isTransactionActive())
      database.rollback();
    // the locks are kept per database path: the next test starts afresh
    MongoDBCollectionWrapper.forgetIdIndexes(database);
    database.drop();
    factory.close();
  }

  /** The index of the parent is on the records of the subtype: its keys are corrected before a write of the subtype relies on it. */
  @Test
  void aWriteOfASubtypeCorrectsTheKeysOfTheCollectionItExtends() {
    insert("Base", new Document("_id", 1));
    database.command("sql", "CREATE DOCUMENT TYPE Derived EXTENDS Base");
    insert("Derived", new Document("_id", 2));
    // a record of the parent another protocol wrote while the index was built: it has no key, and only the parent says so
    withoutKeys("Base", () -> database.newDocument("Base").set("_id", 7).set("k", "sql").save());
    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Derived"))).isTrue();

    assertThatThrownBy(() -> insert("Derived", new Document("_id", 7))).isInstanceOf(DuplicatedKeyException.class);

    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Base"))).isTrue();
    assertThat(count("SELECT count(*) AS c FROM Base WHERE _id = 7")).isEqualTo(1);
  }

  /**
   * A write of a subtype that waited for the build of an index of its parent looks at the keys again once it has the locks: what it
   * saw before it waited says nothing of the records written during the build.
   */
  @Test
  @Timeout(120)
  void aWriteThatWaitedForTheBuildLooksAtTheKeysAgain() throws Exception {
    insert("Base", new Document("_id", 1).append("a", 1));
    command("createIndexes", "Base",
        new Document("indexes", List.of(new Document("key", new Document("a", 1)).append("name", "a_unique").append("unique", true))));
    database.command("sql", "CREATE DOCUMENT TYPE Derived EXTENDS Base");
    insert("Derived", new Document("_id", 2).append("a", 2));

    final ReentrantReadWriteLock baseLock = (ReentrantReadWriteLock) MongoDBCollectionWrapper.idIndexLock(database, "Base");
    final ReentrantReadWriteLock derivedLock = (ReentrantReadWriteLock) MongoDBCollectionWrapper.idIndexLock(database, "Derived");
    final Future<Integer> insert;
    final Future<Document> update;
    // a build of an index of the parent
    final List<Lock> build = MongoDBCollectionWrapper.lockToBuild(database, "Base");
    try {
      insert = executor.submit(() -> new MongoDBCollectionWrapper(database, "Derived").insertDocumentsCountingStored(
          List.of(new Document("_id", 7).append("a", 70))));
      update = executor.submit(() -> update("Derived", new Document("_id", 2), new Document("$set", new Document("a", 8))));
      awaitParked(2, baseLock, derivedLock);

      // what the build leaves when a record was written through SQL before the index was registered, and was not corrected: the
      // record has no key, and the collections the index is on are not marked as corrected
      withoutKeys("Base", () -> {
        database.newDocument("Base").set("_id", 7).set("a", 7).save();
        database.newDocument("Base").set("_id", 8).set("a", 8).save();
      });
      database.getSchema().getType("Derived").setCustomValue(MongoDBCollectionWrapper.KEYS_RECONCILED, null);
    } finally {
      MongoDBCollectionWrapper.unlock(build);
    }

    assertThat(failureOf(insert)).as("the _id of the record written during the build").isInstanceOf(DuplicatedKeyException.class);
    final Document updated = update.get(HANG_SECONDS, TimeUnit.SECONDS);
    assertThat(updated.get("writeErrors")).as("the unique value of the record written during the build").isNotNull();
    assertThat(count("SELECT count(*) AS c FROM Base WHERE _id = 7")).isEqualTo(1);
    assertThat(count("SELECT count(*) AS c FROM Base WHERE a = 8")).isEqualTo(1);
  }

  /** A subtype attached while the index of its parent is built is not one of those the build locked: its writes wait all the same. */
  @Test
  @Timeout(120)
  void aWriteOfASubtypeAttachedDuringTheBuildWaitsForIt() throws Exception {
    insert("Parent", new Document("_id", 1));
    final ReentrantReadWriteLock parentLock = (ReentrantReadWriteLock) MongoDBCollectionWrapper.idIndexLock(database, "Parent");
    final Future<Integer> insert;
    final Future<Document> delete;
    // the build began when the collection had no subtype
    final List<Lock> build = MongoDBCollectionWrapper.lockToBuild(database, "Parent");
    try {
      assertThat(build).hasSize(1);
      database.command("sql", "CREATE DOCUMENT TYPE Late EXTENDS Parent");

      insert = executor.submit(
          () -> new MongoDBCollectionWrapper(database, "Late").insertDocumentsCountingStored(List.of(new Document("_id", 2))));
      awaitAnsweredOrParked(insert, parentLock);
      assertThat(insert.isDone()).as("the insert of the new subtype went on during the build").isFalse();
      delete = executor.submit(() -> command("delete", "Late",
          new Document("deletes", List.of(new Document("q", new Document("_id", 99)).append("limit", 0)))));
      awaitParked(2, parentLock);
      assertThat(delete.isDone()).as("the delete of the new subtype went on during the build").isFalse();
    } finally {
      MongoDBCollectionWrapper.unlock(build);
    }
    assertThat(insert.get(HANG_SECONDS, TimeUnit.SECONDS)).isEqualTo(1);
    assertThat(delete.get(HANG_SECONDS, TimeUnit.SECONDS).get("n")).isEqualTo(0);
  }

  /**
   * A write that read what its collection extends before another protocol attached it to a parent holds the locks of what it read: it
   * reads again once it has them, and waits for the build of the parent.
   */
  @Test
  @Timeout(120)
  void aWriteReadsWhatItsCollectionExtendsAgainOnceItHasTheLocks() throws Exception {
    insert("Parent", new Document("_id", 1));
    insert("Solo", new Document("_id", 2));
    final ReentrantReadWriteLock parentLock = (ReentrantReadWriteLock) MongoDBCollectionWrapper.idIndexLock(database, "Parent");
    final ReentrantReadWriteLock soloLock = (ReentrantReadWriteLock) MongoDBCollectionWrapper.idIndexLock(database, "Solo");
    final Future<Integer> insert;

    parentLock.writeLock().lock();
    try {
      soloLock.writeLock().lock();
      try {
        insert = executor.submit(
            () -> new MongoDBCollectionWrapper(database, "Solo").insertDocumentsCountingStored(List.of(new Document("_id", 3))));
        // it read that Solo extends nothing, and waits for the lock of Solo alone
        awaitParked(1, soloLock);
        database.command("sql", "ALTER TYPE Solo SUPERTYPE +Parent");
      } finally {
        soloLock.writeLock().unlock();
      }
      awaitAnsweredOrParked(insert, parentLock);
      assertThat(insert.isDone()).as("the insert went on with the lock of its own collection only").isFalse();
    } finally {
      parentLock.writeLock().unlock();
    }
    assertThat(insert.get(HANG_SECONDS, TimeUnit.SECONDS)).isEqualTo(1);
    assertThat(MongoDBCollectionWrapper.writeLockNames(database, "Solo")).containsExactly("Parent", "Solo");
  }

  /** The locks are given back, all of them, by a write that fails and by one that ends. */
  @Test
  void aWriteLeavesNoLockBehind() {
    insert("Base", new Document("_id", 1));
    database.command("sql", "CREATE DOCUMENT TYPE Derived EXTENDS Base");
    insert("Derived", new Document("_id", 2));
    assertThatThrownBy(() -> insert("Derived", new Document("_id", 1))).isInstanceOf(DuplicatedKeyException.class);
    update("Derived", new Document("_id", 2), new Document("$set", new Document("k", "updated")));
    command("delete", "Derived", new Document("deletes", List.of(new Document("q", new Document("_id", 2)).append("limit", 1))));

    for (final String name : List.of("Base", "Derived")) {
      final ReentrantReadWriteLock lock = (ReentrantReadWriteLock) MongoDBCollectionWrapper.idIndexLock(database, name);
      assertThat(lock.getReadLockCount()).as(name).isZero();
      assertThat(lock.isWriteLocked()).as(name).isFalse();
    }
  }

  /**
   * Building the _id index is a schema change: a user who may not make one does not ask for the exclusive locks of the collection and
   * of its subtypes, which a write of a subtype holds shared here. The insert is answered as it was before, checked by hand.
   */
  @Test
  @Timeout(120)
  void anInsertOfAUserWhoMayNotBuildTheIdIndexDoesNotWaitForTheWritesOfTheSubtypes() throws Exception {
    plainWithSubtype();
    final ReentrantReadWriteLock plainLock = (ReentrantReadWriteLock) MongoDBCollectionWrapper.idIndexLock(database, "Plain");
    final ReentrantReadWriteLock childLock = (ReentrantReadWriteLock) MongoDBCollectionWrapper.idIndexLock(database, "PlainChild");

    // what a write of the subtype holds
    childLock.readLock().lock();
    try {
      final Future<Integer> insert = executor.submit(() -> as(user(ACCESS.READ_RECORD, ACCESS.CREATE_RECORD),
          () -> new MongoDBCollectionWrapper(database, "Plain").insertDocumentsCountingStored(List.of(new Document("_id", 100)))));
      awaitAnsweredOrParked(insert, plainLock, childLock);
      assertThat(insert.isDone()).as("the insert asked for the exclusive locks of an index its user may not build").isTrue();
      assertThat(insert.get()).isEqualTo(1);

      final Future<Integer> duplicate = executor.submit(() -> as(user(ACCESS.READ_RECORD, ACCESS.CREATE_RECORD),
          () -> new MongoDBCollectionWrapper(database, "Plain").insertDocumentsCountingStored(List.of(new Document("_id", 100)))));
      awaitAnsweredOrParked(duplicate, plainLock, childLock);
      assertThat(failureOf(duplicate)).as("checked by hand").isInstanceOf(DuplicatedKeyException.class);
    } finally {
      childLock.readLock().unlock();
    }
    assertThat(MongoDBCollectionWrapper.hasUniqueIdIndex(database.getSchema().getType("Plain"))).isFalse();

    // a user who may build it does
    insert("Plain", new Document("_id", 101));
    assertThat(MongoDBCollectionWrapper.hasUniqueIdIndex(database.getSchema().getType("Plain"))).isTrue();
  }

  @Test
  @Timeout(120)
  void anUpsertOfAUserWhoMayNotBuildTheIdIndexDoesNotWaitForTheWritesOfTheSubtypes() throws Exception {
    plainWithSubtype();
    final ReentrantReadWriteLock plainLock = (ReentrantReadWriteLock) MongoDBCollectionWrapper.idIndexLock(database, "Plain");
    final ReentrantReadWriteLock childLock = (ReentrantReadWriteLock) MongoDBCollectionWrapper.idIndexLock(database, "PlainChild");

    childLock.readLock().lock();
    try {
      final Future<Document> upsert = executor.submit(() -> as(user(ACCESS.READ_RECORD, ACCESS.UPDATE_RECORD, ACCESS.CREATE_RECORD),
          () -> command("update", "Plain", new Document("updates", List.of(
              new Document("q", new Document("_id", 200)).append("u", new Document("$set", new Document("k", "upserted")))
                  .append("upsert", true))))));
      awaitAnsweredOrParked(upsert, plainLock, childLock);
      assertThat(upsert.isDone()).as("the upsert asked for the exclusive locks of an index its user may not build").isTrue();
      assertThat(upsert.get().get("upserted")).isNotNull();
    } finally {
      childLock.readLock().unlock();
    }
    assertThat(MongoDBCollectionWrapper.hasUniqueIdIndex(database.getSchema().getType("Plain"))).isFalse();
    assertThat(count("SELECT count(*) AS c FROM Plain WHERE _id = 200")).isEqualTo(1);
  }

  /** A correction that failed is put off for the type it failed on, not for the one SQL creates with its name afterwards. */
  @Test
  void aTypeCreatedAgainWithSqlDoesNotWaitForTheCorrectionOfTheOneDropped() {
    insert("Again", new Document("_id", 1));
    withoutKeys("Again", () -> database.newDocument("Again").set("_id", 1).set("k", "duplicate").save());
    failingTheCorrection(() -> insert("Again", new Document("_id", 2)));
    insert("Again", new Document("_id", 3));
    assertThat(database.getSchema().getType("Again").getCustomValue(MongoDBCollectionWrapper.KEYS_RECONCILED)).as(
        "the correction that failed is put off").isNull();

    // the new type inherits its _id index: nothing is built for it, so nothing corrects its keys but the write that finds them unmarked
    insert("Base", new Document("_id", 100));
    database.command("sql", "DROP TYPE Again UNSAFE");
    database.command("sql", "CREATE DOCUMENT TYPE Again EXTENDS Base");
    withoutKeys("Again", () -> database.newDocument("Again").set("_id", 9).set("k", "sql").save());

    insert("Again", new Document("_id", 10));

    assertThat(MongoDBCollectionWrapper.areKeysMarked(database.getSchema().getType("Again"))).as(
        "the new type waited for the correction of the one dropped").isTrue();
    assertThatThrownBy(() -> insert("Again", new Document("_id", 9))).isInstanceOf(DuplicatedKeyException.class);
  }

  /** So is the _id index that could not be built: the type created again with SQL holds no duplicate, and gets its index. */
  @Test
  void aTypeCreatedAgainWithSqlGetsTheIdIndexTheOneDroppedCouldNotHave() {
    database.command("sql", "CREATE DOCUMENT TYPE Twice");
    database.transaction(() -> {
      database.newDocument("Twice").set("_id", 1).save();
      database.newDocument("Twice").set("_id", 1).save();
    });
    insert("Twice", new Document("_id", 2));
    assertThat(MongoDBCollectionWrapper.hasUniqueIdIndex(database.getSchema().getType("Twice"))).as("it holds duplicates").isFalse();
    assertThat(MongoDBCollectionWrapper.idIndexReady(database, "Twice")).as("not built again on every insert").isTrue();

    database.command("sql", "DROP TYPE Twice UNSAFE");
    database.command("sql", "CREATE DOCUMENT TYPE Twice");
    assertThat(MongoDBCollectionWrapper.idIndexReady(database, "Twice")).isFalse();
    insert("Twice", new Document("_id", 1));

    assertThat(MongoDBCollectionWrapper.hasUniqueIdIndex(database.getSchema().getType("Twice"))).isTrue();
    assertThatThrownBy(() -> insert("Twice", new Document("_id", 1))).isInstanceOf(DuplicatedKeyException.class);
  }

  /** The indexes are looked at outside the lock of the schema: one dropped in the middle is none, and not the failure of the insert. */
  @Test
  void anIndexDroppedWhileTheInsertLooksAtTheIndexesIsNone() {
    insert("Dropping", new Document("_id", 1));
    final DocumentType type = database.getSchema().getType("Dropping");
    // what the insert read before the drop
    final List<TypeIndex> read = new ArrayList<>(type.getAllIndexes(false));
    assertThat(read).hasSize(1);
    assertThat(MongoDBCollectionWrapper.idIndexReady(database, type, read)).isTrue();

    database.getSchema().dropIndex(read.getFirst().getName());

    assertThat(read.getFirst().isDropped()).as("the scan still reaches the dropped index").isTrue();
    assertThat(MongoDBCollectionWrapper.idIndexReady(database, type, read)).isFalse();
    assertThat(MongoKeys.uniquePropertyOf(read.getFirst())).isNull();

    // and the next insert builds it again
    insert("Dropping", new Document("_id", 2));
    assertThatThrownBy(() -> insert("Dropping", new Document("_id", 2))).isInstanceOf(DuplicatedKeyException.class);
  }

  /** A collection with records written through SQL, so with no _id index, and a subtype. */
  private void plainWithSubtype() {
    database.command("sql", "CREATE DOCUMENT TYPE Plain");
    database.command("sql", "CREATE DOCUMENT TYPE PlainChild EXTENDS Plain");
    database.transaction(() -> {
      for (int k = 1; k <= 10; k++)
        database.newDocument("Plain").set("_id", k).save();
    });
    assertThat(MongoDBCollectionWrapper.idIndexReady(database, "Plain")).isFalse();
  }

  /** Runs a transaction whose writes keep no key, on a collection nobody checked the keys of since. */
  private void withoutKeys(final String collection, final Runnable writes) {
    database.getSchema().getType(collection).setCustomValue(MongoDBCollectionWrapper.KEYS_RECONCILED, null);
    database.getSchema().getEmbedded().setDerivedPropertiesProvider(null);
    try {
      database.transaction(writes::run);
    } finally {
      MongoKeys.keepOnEveryWrite(database);
    }
  }

  /** Runs {@code work}, failing the correction of the keys it runs when it logs its first warning, as a write conflict would. */
  private static void failingTheCorrection(final Runnable work) {
    final Thread caller = Thread.currentThread();
    final boolean[] failed = { false };
    final Logger previous = LogManager.instance().getLogger();
    LogManager.instance().setLogger(new Logger() {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6,
          final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12,
          final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
        log(requester, level, message, exception, context, new Object[0]);
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object... args) {
        if (Thread.currentThread() != caller || level != Level.WARNING || requester != MongoDBCollectionWrapper.class || failed[0])
          return;
        failed[0] = true;
        throw new ConcurrentModificationException("a conflict that passes");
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
    assertThat(failed[0]).as("the correction ran and was failed").isTrue();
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

  private int count(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next().<Number>getProperty("c").intValue();
    }
  }

  private static Throwable failureOf(final Future<?> answer) throws Exception {
    try {
      answer.get(HANG_SECONDS, TimeUnit.SECONDS);
    } catch (final ExecutionException e) {
      return e.getCause();
    }
    return null;
  }

  /** Waits until {@code threads} commands wait for the locks: the test holds them, so a command that asks for one queues. */
  private static void awaitParked(final int threads, final ReentrantReadWriteLock... locks) {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(HANG_SECONDS);
    while (queued(locks) < threads) {
      if (System.nanoTime() - deadline > 0L)
        fail("the commands did not queue for the locks");
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1L));
    }
  }

  /** Waits until the command answered or parked on a lock the test holds. */
  private static void awaitAnsweredOrParked(final Future<?> answer, final ReentrantReadWriteLock... locks) {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(HANG_SECONDS);
    while (!answer.isDone() && queued(locks) == 0) {
      if (System.nanoTime() - deadline > 0L)
        fail("the command neither answered nor queued for a lock");
      LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1L));
    }
  }

  private static int queued(final ReentrantReadWriteLock[] locks) {
    int queued = 0;
    for (final ReentrantReadWriteLock lock : locks)
      queued += lock.getQueueLength();
    return queued;
  }

  private <T> T as(final SecurityDatabaseUser user, final Callable<T> work) throws Exception {
    bind(user);
    try {
      return work.call();
    } finally {
      bind(null);
    }
  }

  private void bind(final SecurityDatabaseUser user) {
    DatabaseContext.INSTANCE.init((DatabaseInternal) database).setCurrentUser(user);
  }

  private static SecurityDatabaseUser user(final ACCESS first, final ACCESS... more) {
    return new RecordUser(EnumSet.of(first, more));
  }

  /** A user granted the record accesses it is given, and no change of the schema. */
  private record RecordUser(Set<ACCESS> records) implements SecurityDatabaseUser {
    @Override
    public String getName() {
      return "limited";
    }

    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return false;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return records.contains(access);
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return records.contains(access);
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }
}
