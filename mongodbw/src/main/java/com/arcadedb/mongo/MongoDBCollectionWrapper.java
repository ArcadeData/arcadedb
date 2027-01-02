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

import com.arcadedb.database.Binary;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.OwnTransaction;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.TimeSeriesType;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.TypeIndexBuilder;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.MongoDatabase;
import de.bwaldvogel.mongo.backend.ArrayFilters;
import de.bwaldvogel.mongo.backend.Index;
import de.bwaldvogel.mongo.backend.QueryParameters;
import de.bwaldvogel.mongo.backend.QueryResult;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.bson.ObjectId;
import de.bwaldvogel.mongo.exception.MongoServerError;
import de.bwaldvogel.mongo.oplog.Oplog;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiPredicate;
import java.util.logging.Level;
import java.util.stream.Stream;

public class MongoDBCollectionWrapper implements MongoCollection<Long> {
  /** The records a key backfill updates per transaction. */
  static final int BACKFILL_BATCH = 10_000;

  private static final Map<String, ReadWriteLock> ID_INDEX_LOCKS = new ConcurrentHashMap<>();

  /**
   * What the plugin remembers of a collection besides its lock, by the key of the lock. It is remembered of one type: a type dropped
   * through another protocol, which does not pass by {@link #forgetIdIndex}, leaves nothing to the one created with its name afterwards
   * (issue #16071).
   */
  private static final Map<String, TypeState> TYPE_STATES = new ConcurrentHashMap<>();

  /** What is remembered of one type, which it does not keep in memory once the schema has dropped it. */
  private static final class TypeState {
    private final WeakReference<DocumentType> type;

    /**
     * The {@code _id} index could not be built (the collection holds duplicates): it stays on the by-hand check, instead of retrying a
     * failing full build, under the exclusive lock, on every insert.
     */
    volatile boolean idIndexGaveUp;

    volatile boolean slowPathLogged;

    /**
     * The unique indexes of the single text form built by 26.12.1 could not be replaced with the multikey ones (the documents hold
     * duplicates under it, or parallel arrays): the collection keeps the indexes it has, instead of retrying a failing build, under
     * the exclusive lock, on every insert. A {@code createIndexes} of the index tries again.
     */
    volatile boolean multikeyUpgradeGaveUp;

    /**
     * The {@link System#nanoTime()} {@link #reconcileKeys} failed at, {@code null} when it did not: the collection is not scanned again
     * on every write, but once {@link #keysReconcileRetryMs} have passed, because most failures (a write conflict, a lock) do.
     */
    volatile Long keysReconcileFailedAt;

    TypeState(final DocumentType type) {
      this.type = new WeakReference<>(type);
    }
  }

  /**
   * The custom value of a type whose stored records have been through {@link #reconcileKeys}: the properties of the key indexes there
   * were when it began, so an index built since, of the type or of one it extends, is never taken for corrected. Kept with the type in
   * the schema, so the scan runs once for an index and once for the whole cluster.
   */
  static final String KEYS_RECONCILED = "mongodbKeysReconciled";

  /** Not final for the tests only. */
  static volatile long keysReconcileRetryMs = TimeUnit.MINUTES.toMillis(10);

  private final Database database;
  //  private final int      collectionId;
  private final String   collectionName;
  private final UUID     uuid = UUID.randomUUID();

  protected MongoDBCollectionWrapper(final Database database, final String collectionName) {
    this.database = database;
    this.collectionName = collectionName;
    //this.collectionId = database.getSchema().getType(collectionName).getBuckets(false).get(0).getId();
    // an insert leaves the keys of the unique indexes to the engine
    MongoKeys.keepOnEveryWrite(database);
  }

//  protected Document getDocument(final Long aLong) {
//    final com.arcadedb.database.Document record = (com.arcadedb.database.Document) database.lookupByRID(new RID(database, collectionId, aLong), true);
//
//    final Document result = new Document();
//
//    for (String p : record.getPropertyNames())
//      result.put(p, record.get(p));
//
//    return result;
//  }

  @Override
  public UUID getUuid() {
    return uuid;
  }

  @Override
  public MongoDatabase getDatabase() {
    return null;
  }

  @Override
  public String getDatabaseName() {
    return database.getName();
  }

  @Override
  public String getFullName() {
    return null;
  }

  @Override
  public String getCollectionName() {
    return collectionName;
  }

  @Override
  public void addIndex(final Index<Long> index) {
    // TODO
  }

  @Override
  public void dropIndex(final String s) {
    // TODO

  }

  @Override
  public void renameTo(final MongoDatabase mongoDatabase, final String s) {
    // TODO
  }

  @Override
  public void addDocument(final Document document) {
    // TODO
  }

  @Override
  public void addDocuments(Stream<Document> documents) {
    MongoCollection.super.addDocuments(documents);
  }

  @Override
  public void removeDocument(final Document document) {
    // TODO
  }

  @Override
  public void addDocumentIfMissing(Document document) {
    MongoCollection.super.addDocumentIfMissing(document);
  }

  @Override
  public Iterable<Document> queryAll() {
    return MongoCollection.super.queryAll();
  }

  /**
   * Every document of the collection, read and converted as the stream is consumed: an aggregation over a big collection holds the
   * documents its stages keep, not the whole collection. The stream releases the cursor when its last document is taken or when it is
   * closed, so a caller that stops early closes it.
   */
  @Override
  public Stream<Document> queryAllAsStream() {
    return openCursor(new QueryParameters(new Document(), 0, 0), null).stream();
  }

  @Override
  public Iterable<Document> handleQuery(Document query) {
    return MongoCollection.super.handleQuery(query);
  }

  @Override
  public Stream<Document> handleQueryAsStream(Document query) {
    return MongoCollection.super.handleQueryAsStream(query);
  }

  @Override
  public QueryResult handleQuery(Document query, int numberToSkip, int limit) {
    return MongoCollection.super.handleQuery(query, numberToSkip, limit);
  }

  @Override
  public QueryResult handleQuery(final QueryParameters queryParameters) {
    // an OP_QUERY answers every document in the one reply: the cursor is drained, and closed with the last row. The documents the
    // answer keeps are counted against the heap limits while it is built
    final OperationHeapLimit heap = MongoResultHeap.of(database, "MongoDB query result");
    final MongoFindCursor cursor = openCursor(queryParameters, null);
    try {
      final List<Document> documents = new ArrayList<>();
      final Iterator<Document> rows = cursor.documents();
      while (rows.hasNext()) {
        final Document document = rows.next();
        documents.add(document);
        MongoResultHeap.add(heap, documents.size(), document);
      }
      return new QueryResult(documents);
    } finally {
      // the list is the answer by now: the limits count what a query buffers, not a reply on its way out
      heap.release();
      cursor.close();
    }
  }

  /**
   * The documents a query selects, as a cursor that reads and converts them one batch at a time. The caller owns it: it must
   * {@link MongoFindCursor#close() close} it, unless it is drained, which releases it too.
   *
   * @param projection applied to every document the cursor answers, or {@code null}
   */
  MongoFindCursor openCursor(final QueryParameters queryParameters, final MongoProjection projection) {
    int numberToReturn = queryParameters.getLimit();
    if (numberToReturn < 0)
      numberToReturn = -numberToReturn;

    final int numberToSkip = queryParameters.getNumberToSkip();

    final Document queryObject = queryParameters.getQuerySelector();

    Document query = null;
    Document orderBy = null;
    if (queryObject != null) {
      if (queryObject.containsKey("query")) {
        query = (Document) queryObject.get("query");
      } else if (queryObject.containsKey("$query")) {
        query = (Document) queryObject.get("$query");
      } else {
        query = queryObject;
      }

      orderBy = (Document) queryObject.remove("$orderBy");
    }

    // built first: building it refuses a malformed filter, as mongod does whether or not the collection holds a document (#12074)
    final MongoFilter filter = new MongoFilter(database, query);
    // so is an invalid sort
    final MongoSortOrder sortOrder = orderBy != null && !orderBy.isEmpty() ? new MongoSortOrder(orderBy) : null;
    if (this.count() == 0)
      return MongoFindCursor.empty();

    return this.queryDocuments(filter, sortOrder, numberToSkip, numberToReturn, projection);
  }

  @Override
  public void insertDocuments(final List<Document> list) {
    insertDocumentsCountingStored(list);
  }

  /**
   * {@link #insertDocuments(List)}, answering how many documents the engine stored: the {@code n} an {@code insert} replies. A
   * document a {@code BeforeRecordCreateListener} vetoed is not stored and is not counted (issue #9974).
   */
  int insertDocumentsCountingStored(final List<Document> list) {
    // before the locks of the unique indexes are taken
    checkAccess(database, collectionName, SecurityDatabaseUser.ACCESS.CREATE_RECORD);

    // Inserts share the locks; only the creation of the _id index (the first insert) takes the exclusive one, so no transaction
    // ever runs against an index that is being built
    final MongoWriteLocks locks = MongoWriteLocks.acquire(database, collectionName, true);
    try {
      // a duplicated key of an insert is the client's: it is reported, never run again
      return MongoWriteConflicts.retry(database, locks, false, () -> insertInTransaction(list));
    } finally {
      locks.release();
    }
  }

  private int insertInTransaction(final List<Document> list) {
    final DocumentType type = database.getSchema().getType(collectionName);
    // a type whose unique index could not be built (it already holds duplicates) is checked by hand
    final boolean checkByHand = !MongoKeys.isIdKeyIndexed(type);
    if (checkByHand && logsSlowPath(database, type))
      LogManager.instance().log(this, Level.WARNING,
          "Collection '%s' has no unique index on _id: every insert checks the _id with a query, which is slow on a big collection", null,
          collectionName);

    // The insert's OWN transaction, nested in whatever the caller holds: an ArcadeDB nested transaction is independent, not a
    // savepoint, and the commit pops it. Asking database.isTransactionActive() afterwards answers for the CALLER's, which a
    // rollback guarded by it used to discard on the successful path (issue #9977).
    final OwnTransaction tx = OwnTransaction.begin((DatabaseInternal) database);
    try {
      int stored = 0;
      for (final Document d : list) {
        // like mongod, a document without an _id is given one, as its first field: its key is what makes it unique
        final Document document = d.containsKey("_id") ? d : withGeneratedId(d);
        if (checkByHand)
          checkIdIsFree(document.get("_id"));

        final MutableDocument record = database.newDocument(collectionName);
        for (final Map.Entry<String, Object> p : document.entrySet()) {
          MongoKeys.checkNotKey(p.getKey());
          record.set(p.getKey(), MongoBsonValues.toStored(p.getKey(), p.getValue()));
        }

        // the engine writes the keys of the unique indexes as it stores the record (issue #12592)
        if (MongoKeys.save(record))
          ++stored;
      }

      tx.commit();
      return stored;
    } finally {
      // a failed insert (a duplicated _id, a constraint) must not leave its transaction open on this thread
      tx.rollbackIfMine();
    }
  }

  private static Document withGeneratedId(final Document document) {
    final Document withId = new Document("_id", new ObjectId());
    withId.putAll(document);
    return withId;
  }

  /**
   * Best effort, not a uniqueness guarantee: a check followed by an insert, with no lock against other writers, so two
   * concurrent inserts of the same {@code _id} can both pass. It is only the fallback for a collection whose unique index could
   * not be built because it already holds duplicates.
   */
  private void checkIdIsFree(final Object id) {
    // on the _id itself, not on its key: no record of a type without the index is given one
    final MongoFilter sameId = new MongoFilter(database, new Document("_id", new Document("$eq", id)));
    for (final RID rid : sameId.select(database, collectionName, id != null ? 1 : 0))
      // a null _id also matches the records without one, which another protocol can write
      if (id != null || rid.asDocument().has("_id"))
        throw new DuplicatedKeyException(collectionName + "[_id]", String.valueOf(id), rid);
  }

  private static String idIndexKey(final Database database, final String collectionName) {
    return database.getDatabasePath() + "/" + collectionName;
  }

  /**
   * What is remembered of {@code type}, {@code null} for nothing: asked on every write. What was remembered of a type that had its name
   * is of no use to it, and is let go.
   */
  private static TypeState stateOf(final Database database, final DocumentType type) {
    final String key = idIndexKey(database, type.getName());
    final TypeState state = TYPE_STATES.get(key);
    if (state == null)
      return null;
    if (state.type.get() == type) // NOPMD: identity is the point
      return state;
    TYPE_STATES.remove(key, state);
    return null;
  }

  /** What is remembered of {@code type}, to write to. */
  private static TypeState stateFor(final Database database, final DocumentType type) {
    return TYPE_STATES.compute(idIndexKey(database, type.getName()),
        (key, state) -> state != null && state.type.get() == type ? state : new TypeState(type)); // NOPMD: identity is the point
  }

  /** Whether this is the first insert of the collection that checks the {@code _id} by hand, the one that says so in the log. */
  private static boolean logsSlowPath(final Database database, final DocumentType type) {
    final TypeState known = stateOf(database, type);
    if (known != null && known.slowPathLogged)
      return false;
    final TypeState state = stateFor(database, type);
    synchronized (state) {
      if (state.slowPathLogged)
        return false;
      state.slowPathLogged = true;
      return true;
    }
  }

  /**
   * {@link #forgetIdIndex} for every collection of a database that is dropped.
   */
  static void forgetIdIndexes(final Database database) {
    final String prefix = database.getDatabasePath() + "/";
    ID_INDEX_LOCKS.keySet().removeIf(key -> key.startsWith(prefix));
    TYPE_STATES.keySet().removeIf(key -> key.startsWith(prefix));
  }

  /**
   * Forgets what is kept per collection (the lock, the failed build): called when the collection is dropped, so the maps do not
   * grow with every collection ever touched and a recreated collection starts afresh.
   */
  static void forgetIdIndex(final Database database, final String collectionName) {
    final String key = idIndexKey(database, collectionName);
    ID_INDEX_LOCKS.remove(key);
    TYPE_STATES.remove(key);
  }

  /**
   * The lock guarding the unique indexes of one collection of one database: shared by the writes that rely on them, exclusive for
   * whoever creates one (and fills in the keys it is built on). An index is on the records of the subtypes too, so a write shares the
   * locks of every collection its own extends as well ({@link MongoWriteLocks}). The registry keeps one entry per name asked for, so
   * only a collection that exists (or the caller is about to create) is asked for.
   */
  static ReadWriteLock idIndexLock(final Database database, final String collectionName) {
    return ID_INDEX_LOCKS.computeIfAbsent(idIndexKey(database, collectionName), k -> new ReentrantReadWriteLock());
  }

  /**
   * The names of the locks a write of a collection shares, in the order every lock is taken in: its own and the ones of the types it
   * extends, whose unique indexes are on its records. One name, and nothing sorted, for the collection that extends none.
   */
  static List<String> writeLockNames(final Database database, final String collectionName) {
    final DocumentType type = database.getSchema().getTypeOrNull(collectionName);
    if (type == null || type.getSuperTypes().isEmpty())
      return List.of(collectionName);
    final Set<String> names = new TreeSet<>();
    addWithSuperTypes(type, names);
    return new ArrayList<>(names);
  }

  private static void addWithSuperTypes(final DocumentType type, final Set<String> names) {
    if (names.add(type.getName()))
      for (final DocumentType superType : type.getSuperTypes())
        addWithSuperTypes(superType, names);
  }

  /**
   * Takes the exclusive locks to build a unique index of a collection: its own and the ones of its subtypes, whose records the index is
   * on too, so no write of theirs relies on it before the keys are corrected. The own one is what keeps out the writes of a subtype
   * attached since the build began, which share it ({@link #writeLockNames}); the ones of the subtypes there were are taken with it
   * all the same. Always in the order of the names, and the caller holds no lock of a collection: two builds do not wait for each
   * other, nor does a build for a write. Released with {@link #unlock}.
   */
  static List<Lock> lockToBuild(final Database database, final String collectionName) {
    final Set<String> names = new TreeSet<>();
    names.add(collectionName);
    final DocumentType type = database.getSchema().getTypeOrNull(collectionName);
    if (type != null)
      for (final DocumentType covered : withSubTypes(type))
        names.add(covered.getName());
    final List<Lock> locks = new ArrayList<>(names.size());
    for (final String name : names) {
      final Lock lock = idIndexLock(database, name).writeLock();
      lock.lock();
      locks.add(lock);
    }
    return locks;
  }

  static void unlock(final List<Lock> locks) {
    for (final Lock lock : locks)
      lock.unlock();
  }

  /**
   * Whether a lock is kept for the collection: a read of what the registry holds, for the tests.
   */
  static boolean hasIdIndexLock(final Database database, final String collectionName) {
    return ID_INDEX_LOCKS.containsKey(idIndexKey(database, collectionName));
  }

  /**
   * Refuses a user who may not {@code access} the records of a collection. A write command asks it first: before it takes the lock
   * of the unique indexes and before it reads a record, where the engine asks it when a record is saved. A collection that does not
   * exist is not refused here (creating it is a schema change, checked where it is made), nor is a call with no user bound.
   */
  static void checkAccess(final Database database, final String collectionName, final SecurityDatabaseUser.ACCESS access) {
    SecurityHelper.checkAccessOnType((DatabaseInternal) database, database.getSchema().getTypeOrNull(collectionName), access);
  }

  /**
   * Creates the {@code _id} index under the exclusive locks, for an insert or an upsert that found none: the caller holds no lock of a
   * collection, and runs its own transaction afterwards.
   * <p>
   * Building an index is a schema change, and the permission is asked before the exclusive locks are: a user who may not build it
   * does not make the writes of the collection and of its subtypes wait for a build that cannot be (issue #16071). The write goes on
   * without the index, as it does when the build fails.
   *
   * @return false when the caller may not build the index: nothing was locked and nothing was tried
   */
  static boolean ensureIdIndexLocked(final Database database, final String collectionName) {
    if (!mayUpdateSchema(database))
      return false;
    final List<Lock> build = lockToBuild(database, collectionName);
    try {
      ensureIdIndex(database, collectionName);
    } finally {
      unlock(build);
    }
    return true;
  }

  private static boolean mayUpdateSchema(final Database database) {
    try {
      ((DatabaseInternal) database).checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
      return true;
    } catch (final RuntimeException e) {
      // also a database that takes no write now: the write of the command itself is what reports it
      return false;
    }
  }

  /**
   * Whether the {@code _id} index exists, or could not be built, and no unique index of the single text form built by 26.12.1 is
   * left to replace with its multikey form: the cheap check of the insert path.
   */
  static boolean idIndexReady(final Database database, final String collectionName) {
    final DocumentType type = database.getSchema().getType(collectionName);
    return idIndexReady(database, type, type.getAllIndexes(false));
  }

  /**
   * {@link #idIndexReady(Database, String)} over {@code indexes}, the indexes of {@code type} as they were when the caller read them:
   * nothing keeps another protocol from dropping one meanwhile, and one that is gone is none.
   */
  static boolean idIndexReady(final Database database, final DocumentType type, final Collection<TypeIndex> indexes) {
    // asked on every insert: one pass over the indexes, no field list decoded
    boolean idKeyIndex = false;
    boolean singleTextKeyIndex = false;
    for (final TypeIndex index : indexes) {
      final String indexed = MongoKeys.uniquePropertyOf(index);
      if (indexed == null)
        continue;
      if (MongoKeys.ID_KEY.equals(indexed))
        idKeyIndex = true;
      else if (MongoKeys.isKeyProperty(indexed) && !MongoKeys.isMultikeyProperty(indexed))
        singleTextKeyIndex = true;
    }
    final TypeState state = stateOf(database, type);
    return (idKeyIndex || state != null && state.idIndexGaveUp || inheritsIdKeyIndex(type)) && (!singleTextKeyIndex
        || state != null && state.multikeyUpgradeGaveUp);
  }

  private static boolean idKeyIndexReady(final Database database, final String collectionName) {
    final DocumentType type = database.getSchema().getType(collectionName);
    final TypeState state = stateOf(database, type);
    return state != null && state.idIndexGaveUp || MongoKeys.hasIdKeyIndex(type) || inheritsIdKeyIndex(type);
  }

  /**
   * Whether a subtype has nothing to build, because the index on the key of the {@code _id} it inherits is on its records: not while it
   * has the one on the plain {@code _id} built before #12073, which has to go.
   */
  private static boolean inheritsIdKeyIndex(final DocumentType type) {
    return MongoKeys.isIdKeyIndexed(type) && findUniqueIdIndex(type) == null;
  }

  /**
   * MongoDB guarantees the {@code _id} of a collection is unique through an index every collection has. ArcadeDB has no implicit
   * one, so the plugin creates it when the first document arrives: a unique index on the derived key of the {@code _id}
   * ({@link MongoKeys}), which tells the kinds of {@code _id} apart where an index on the {@code _id} itself converted every key to
   * one type and made {@code 1} and {@code "1"} the same key (issue #12073). A collection that already holds documents (written
   * before #12073, or through another protocol) gets the keys of its documents first, and loses the unique index on the plain
   * {@code _id} the plugin built before. A collection that holds duplicated {@code _id} values cannot get the index: it is left
   * without and {@link #insertDocuments} checks by hand instead. The unique indexes of {@code createIndexes} of the single text form
   * built by 26.12.1 are replaced with their multikey form here too ({@link #ensureUniqueKeyIndex}). The caller must hold the
   * exclusive lock.
   */
  static void ensureIdIndex(final Database database, final String collectionName) {
    if (!idKeyIndexReady(database, collectionName))
      ensureIdKeyIndex(database, collectionName);
    if (!idIndexReady(database, collectionName))
      upgradeSingleTextKeyIndexes(database, collectionName);
  }

  /**
   * Replaces every unique index of {@code createIndexes} of the single text form with its multikey form. One that cannot be replaced
   * stays as it was, and the collection is not tried again on every insert.
   */
  private static void upgradeSingleTextKeyIndexes(final Database database, final String collectionName) {
    final List<MongoKeys.UniqueKey> singleText = new ArrayList<>();
    for (final MongoKeys.UniqueKey key : MongoKeys.uniquePaths(database.getSchema().getType(collectionName)))
      if (!key.multikey())
        singleText.add(key);
    LogManager.instance().log(MongoDBCollectionWrapper.class, Level.INFO,
        "Replacing %d unique index(es) of collection '%s' with ones that key each element of an array: writes to it wait until it is done",
        null, singleText.size(), collectionName);
    boolean gaveUp = false;
    for (final MongoKeys.UniqueKey key : singleText)
      if (!ensureUniqueKeyIndex(database, collectionName, key.paths()))
        gaveUp = true;
    if (gaveUp)
      stateFor(database, database.getSchema().getType(collectionName)).multikeyUpgradeGaveUp = true;
  }

  private static void ensureIdKeyIndex(final Database database, final String collectionName) {
    if (database.countType(collectionName, false) > 0) {
      LogManager.instance().log(MongoDBCollectionWrapper.class, Level.INFO,
          "Building the unique index on _id of the existing collection '%s': writes to it wait until it is done", null, collectionName);
      backfillKeys(database, collectionName, MongoKeys.ID_KEY, null);
    }

    try {
      createKeyIndex(database, collectionName, MongoKeys.ID_KEY);
    } catch (final RuntimeException e) {
      // only duplicates are permanent: any other failure (a timeout, a lock) may well succeed on the next insert
      if (ErrorCategory.of(e) == ErrorCategory.DUPLICATED_KEY)
        stateFor(database, database.getSchema().getType(collectionName)).idIndexGaveUp = true;
      LogManager.instance().log(MongoDBCollectionWrapper.class, Level.WARNING,
          "Cannot create the unique index on _id of collection '%s': duplicates of _id will be checked on insert (%s)", null,
          collectionName, e.getMessage());
      return;
    }

    // the unique index on the plain _id compares its keys as one type: it would refuse "1" next to 1
    final TypeIndex legacy = findUniqueIdIndex(database.getSchema().getType(collectionName));
    if (legacy != null)
      database.getSchema().dropIndex(legacy.getName());

    reconcileKeys(database, collectionName);
  }

  /**
   * The unique index of a {@code createIndexes} on the fields {@code paths}, on the list of their multikey keys
   * ({@link MongoKeys#multikeyPropertyOf}) keyed by item: the keys of the records that exist are written, then the index is built,
   * then the indexes it replaces are dropped: the one on the single text key of the same fields built by 26.12.1, which takes an
   * array as one value, and the one the plugin built on the plain fields before #12073, which would go on refusing {@code 1} next to
   * {@code "1"}. An index that already exists costs nothing, as on mongod: the engine keeps the keys of the records written since. The
   * caller must hold the exclusive lock.
   * <p>
   * A build that fails is the client's error, as on mongod (documents that hold duplicates, parallel arrays), unless the fields have
   * the single text index: that one is left working as it did, so a {@code createIndexes} an application issues at every start does
   * not start failing on documents it accepted, and the failure is logged.
   *
   * @return false when the single text index of the fields stays, because the documents cannot have the multikey one
   */
  static boolean ensureUniqueKeyIndex(final Database database, final String collectionName, final String[] paths) {
    final String property = MongoKeys.multikeyPropertyOf(paths);
    final String indexProperty = MongoKeys.multikeyIndexPropertyOf(paths);
    final String singleText = MongoKeys.propertyOf(paths);
    final boolean hasSingleText = !keyIndexNames(database, collectionName, singleText).isEmpty();
    final boolean missing = keyIndexNames(database, collectionName, indexProperty).isEmpty();
    if (missing) {
      try {
        if (database.countType(collectionName, false) > 0)
          backfillKeys(database, collectionName, property, paths);
        createKeyIndex(database, collectionName, indexProperty);
      } catch (final MongoServerError e) {
        // the documents hold parallel arrays: permanent
        if (!hasSingleText)
          throw e;
        return !keptSingleTextIndex(collectionName, paths, e, true);
      } catch (final RuntimeException e) {
        if (!hasSingleText)
          throw e;
        return !keptSingleTextIndex(collectionName, paths, e, ErrorCategory.of(e) == ErrorCategory.DUPLICATED_KEY);
      }
    }
    if (hasSingleText)
      retireKeyProperty(database, collectionName, singleText);
    dropLegacyUniqueIndexes(database, database.getSchema().getType(collectionName), paths);
    if (missing)
      reconcileKeys(database, collectionName);
    return true;
  }

  /**
   * Logs that the single text index of {@code paths} stays, and answers whether it stays for good ({@code permanent}: the documents
   * cannot have the multikey index), rather than until the next attempt.
   */
  private static boolean keptSingleTextIndex(final String collectionName, final String[] paths, final RuntimeException e,
      final boolean permanent) {
    LogManager.instance().log(MongoDBCollectionWrapper.class, Level.WARNING,
        "Cannot replace the unique index on %s of collection '%s' with one that keys each element of an array: the index keeps taking an array as one value (%s)",
        null, Arrays.toString(paths), collectionName, e.getMessage());
    return permanent;
  }

  /**
   * Drops the indexes on a key property the plugin no longer keeps, then takes the property off the records that hold it, in
   * transactions of {@link #BACKFILL_BATCH} records as the backfill writes them.
   */
  private static void retireKeyProperty(final Database database, final String collectionName, final String property) {
    for (final String name : keyIndexNames(database, collectionName, property))
      database.getSchema().dropIndex(name);

    final List<RID> batch = new ArrayList<>(BACKFILL_BATCH);
    final Iterator<Record> scan = database.iterateType(collectionName, true);
    while (scan.hasNext()) {
      batch.add(scan.next().getIdentity());
      if (batch.size() == BACKFILL_BATCH || !scan.hasNext()) {
        final OwnTransaction tx = OwnTransaction.begin((DatabaseInternal) database);
        try {
          for (final RID rid : batch) {
            final MutableDocument record = loadStored((DatabaseInternal) database, rid);
            if (record.has(property)) {
              record.remove(property);
              ((DatabaseInternal) database).updateRecordWithoutEvents(record);
            }
          }
          tx.commit();
        } finally {
          tx.rollbackIfMine();
        }
        batch.clear();
      }
    }
  }

  /**
   * Drops the unique indexes {@code createIndexes} built on the plain fields before #12073: on exactly these fields, none of them
   * declared, so that the keys were read as strings (a unique index on a declared field is the application's own, and compares what
   * its type says).
   */
  private static void dropLegacyUniqueIndexes(final Database database, final DocumentType type, final String[] paths) {
    final List<String> legacy = new ArrayList<>();
    for (final TypeIndex index : type.getAllIndexes(false))
      if (index.isUnique() && index.getPropertyNames().equals(Arrays.asList(paths)) && !hasDeclaredProperty(type, paths))
        legacy.add(index.getName());
    for (final String name : legacy)
      database.getSchema().dropIndex(name);
  }

  private static boolean hasDeclaredProperty(final DocumentType type, final String[] paths) {
    for (final String path : paths)
      if (type.getPolymorphicPropertyIfExists(path) != null)
        return true;
    return false;
  }

  /**
   * Builds the unique index on a derived key property; a failed build (a duplicate) leaves no partial index behind. Only an index
   * this call created is dropped on failure: one that already existed on the property is left as it was.
   * <p>
   * The mark of {@link #reconcileKeys} goes before the index is built, from the subtypes too since the index is on their records: it can
   * name an index on the same property that was dropped, and records written since. The type is marked again when the caller corrects
   * the keys after. A server that stops in between corrects them on the next write. An index that fails gives the type its mark back,
   * and not the subtypes: their own indexes are under other locks.
   */
  static void createKeyIndex(final Database database, final String collectionName, final String property) {
    final List<String> before = keyIndexNames(database, collectionName, property);
    final DocumentType type = database.getSchema().getType(collectionName);
    final Object marked = type.getCustomValue(KEYS_RECONCILED);
    for (final DocumentType covered : withSubTypes(type))
      if (covered.getCustomValue(KEYS_RECONCILED) != null)
        covered.setCustomValue(KEYS_RECONCILED, null);
    try {
      final TypeIndexBuilder builder = database.getSchema().buildTypeIndex(collectionName, new String[] { property });
      builder.withType(Schema.INDEX_TYPE.LSM_TREE);
      builder.withUnique(true);
      builder.withIgnoreIfExists(true);
      builder.withDefaultKeyTypesForUndeclaredProperties(new Type[] { Type.STRING });
      builder.create();
    } catch (final RuntimeException e) {
      for (final String name : keyIndexNames(database, collectionName, property))
        if (!before.contains(name))
          database.getSchema().dropIndex(name);
      if (marked != null)
        type.setCustomValue(KEYS_RECONCILED, marked);
      throw e;
    }
  }

  private static List<String> keyIndexNames(final Database database, final String collectionName, final String property) {
    final List<String> names = new ArrayList<>();
    for (final TypeIndex index : database.getSchema().getType(collectionName).getAllIndexes(false))
      if (index.getPropertyNames().size() == 1 && property.equals(index.getPropertyNames().getFirst()))
        names.add(index.getName());
    return names;
  }

  /**
   * Writes a derived key on every record of a collection, in transactions of {@link #BACKFILL_BATCH} records: the key of the
   * {@code _id} ({@code paths == null}, not for a record without one) or the key of {@code paths}, the list of its multikey keys
   * when {@code property} is a {@link MongoKeys#isMultikeyProperty list key property}. Each batch is its OWN
   * transaction, committed before the index is built on the keys whatever transaction the caller holds (issue #9977). The caller
   * holds the exclusive lock, so no write of the plugin runs meanwhile. One scan of the buckets feeds the batches, so the memory
   * held is one batch of RIDs whatever the size of the collection.
   */
  static void backfillKeys(final Database database, final String collectionName, final String property, final String[] paths) {
    final List<RID> batch = new ArrayList<>(BACKFILL_BATCH);
    final Iterator<Record> scan = database.iterateType(collectionName, true);
    while (scan.hasNext()) {
      batch.add(scan.next().getIdentity());
      if (batch.size() == BACKFILL_BATCH || !scan.hasNext()) {
        writeKeys(database, batch, property, paths);
        batch.clear();
      }
    }
  }

  private static void writeKeys(final Database database, final List<RID> rids, final String property, final String[] paths) {
    final boolean multikey = MongoKeys.isMultikeyProperty(property);
    final OwnTransaction tx = OwnTransaction.begin((DatabaseInternal) database);
    try {
      for (final RID rid : rids) {
        // as in the correction of the keys: only this key changes, the ones of the other indexes are not this build's to compute or refuse
        final MutableDocument record = loadStored((DatabaseInternal) database, rid);
        final Object key;
        if (paths == null) {
          if (!record.has("_id")) {
            // a key left from when the record had one
            if (record.has(property)) {
              record.remove(property);
              ((DatabaseInternal) database).updateRecordWithoutEvents(record);
            }
            continue;
          }
          key = MongoKeys.key(MongoDBToSqlTranslator.convertIdToMongoDB(record.get("_id")));
        } else if (multikey)
          key = MongoKeys.keys(MongoDBToSqlTranslator.convertDocumentToMongoDB(record), paths);
        else
          key = MongoKeys.key(MongoDBToSqlTranslator.convertDocumentToMongoDB(record), paths);
        // a record that has its key is not written again: what a retry after a failed build (or an interrupted one) costs is the scan
        if (!key.equals(record.get(property)))
          ((DatabaseInternal) database).updateRecordWithoutEvents(record.set(property, key));
      }
      tx.commit();
    } finally {
      tx.rollbackIfMine();
    }
  }

  /**
   * {@link #reconcileKeys} of a collection that has not been through it. The caller holds no lock of a collection. A read does not ask
   * it: it would write. It is left to a later command when this one runs on an HA follower, or for a user who may not update the schema
   * or read and update every record of the collection, those of the subtypes included.
   */
  static void reconcileKeysIfNeeded(final Database database, final String collectionName) {
    if (!isToReconcile(database, collectionName))
      return;
    final ReadWriteLock lock = idIndexLock(database, collectionName);
    lock.writeLock().lock();
    try {
      if (!areKeysReconciled(database, collectionName))
        reconcileKeys(database, collectionName);
    } finally {
      lock.writeLock().unlock();
    }
  }

  /**
   * Whether the keys of a collection are to be corrected, and this command may: the cheap check of every write command, asked of the
   * collection and of each one it extends once it shares their locks ({@link MongoWriteLocks}).
   */
  static boolean isToReconcile(final Database database, final String collectionName) {
    return !areKeysReconciled(database, collectionName) && mayReconcileKeys(database, collectionName);
  }

  private static boolean mayReconcileKeys(final Database database, final String collectionName) {
    if (!((DatabaseInternal) database).isLeader())
      return false;
    try {
      ((DatabaseInternal) database).checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS.UPDATE_SCHEMA);
      final DocumentType type = database.getSchema().getType(collectionName);
      SecurityHelper.checkReadOnTypeAndSubTypes((DatabaseInternal) database, type);
      for (final int bucketId : type.getBucketIds(true))
        ((DatabaseInternal) database).checkPermissionsOnFile(bucketId, SecurityDatabaseUser.ACCESS.UPDATE_RECORD);
      return true;
    } catch (final RuntimeException e) {
      // also a database that takes no write now: the write of the command itself is what reports it
      return false;
    }
  }

  /** Whether the keys of every unique index on the records of {@code type}, inherited ones included, have been corrected. */
  static boolean areKeysMarked(final DocumentType type) {
    return type.getCustomValue(KEYS_RECONCILED) instanceof Collection<?> corrected && MongoKeys.areKeyIndexesIn(type, corrected);
  }

  /** Whether there is nothing to correct in the collection, or nothing to try now. */
  private static boolean areKeysReconciled(final Database database, final String collectionName) {
    final DocumentType type = database.getSchema().getTypeOrNull(collectionName);
    if (type == null || areKeysMarked(type) || MongoKeys.keysOf(type) == null)
      return true;
    final TypeState state = stateOf(database, type);
    final Long failedAt = state != null ? state.keysReconcileFailedAt : null;
    return failedAt != null && System.nanoTime() - failedAt < TimeUnit.MILLISECONDS.toNanos(keysReconcileRetryMs);
  }

  /**
   * Brings the keys of the records stored in a collection to what their content gives, once (issue #12592): the engine keeps them on
   * every write since the index exists, but a record another protocol wrote before (between the backfill and the end of the build of the
   * index, or on a release up to 26.12.1, where only this plugin wrote the keys) has none, or the ones of the values it had. A record
   * that is right is only read. The caller must hold the exclusive lock.
   * <p>
   * The gap let such a record take the {@code _id} (or the unique value) of another one: the one written last cannot have the key, so
   * it stays out of that index, and is logged for somebody to resolve. So is a record that cannot have a key at all (parallel arrays).
   * Never fails the command that asked for it.
   * <p>
   * The records are read without the read listeners: one they hide is corrected too, since the collection is not scanned again. Nothing
   * of a record is handed out.
   */
  private static void reconcileKeys(final Database database, final String collectionName) {
    // the type the records are read of is the one marked, whatever takes its name meanwhile
    final DocumentType type = database.getSchema().getTypeOrNull(collectionName);
    if (type == null)
      return;
    final List<String> indexed = MongoKeys.keyIndexProperties(type);
    try {
      List<RID> refused = new ArrayList<>();
      final List<RID> batch = new ArrayList<>(BACKFILL_BATCH);
      for (final Bucket bucket : type.getBuckets(true)) {
        final int bucketId = bucket.getFileId();
        final List<RID> refusedOfBucket = refused;
        ((LocalBucket) bucket).forEachRecordPosition(position -> {
          batch.add(new RID(bucketId, position));
          if (batch.size() == BACKFILL_BATCH) {
            reconcileKeysOf(database, batch, MongoKeys.TypeKeys::update, refusedOfBucket);
            batch.clear();
          }
        });
      }
      reconcileKeysOf(database, batch, MongoKeys.TypeKeys::update, refused);

      // A key was refused because another record holds it. When it is an old key of that record (two records that exchanged their _id
      // hold the key of each other), it has to go before either can have its own: nobody keeps a wrong one
      for (int from = 0; from < refused.size(); from += BACKFILL_BATCH)
        reconcileKeysOf(database, refused.subList(from, Math.min(from + BACKFILL_BATCH, refused.size())), MongoKeys.TypeKeys::removeWrong,
            new ArrayList<>());
      // what is still refused after a whole round is a value two records have, or a record that cannot have the keys
      for (int before = Integer.MAX_VALUE; !refused.isEmpty() && refused.size() < before; ) {
        before = refused.size();
        final List<RID> again = new ArrayList<>();
        for (final RID rid : refused)
          reconcileKeysOf(database, List.of(rid), MongoKeys.TypeKeys::update, again);
        refused = again;
      }
      if (!refused.isEmpty())
        reconcileKeyByKey(database, collectionName, refused);

      // not the subtypes, whose records were read too: an index of theirs built meanwhile, under their own lock, is not in the scan
      if (isCurrentType(database, type) && !indexed.equals(type.getCustomValue(KEYS_RECONCILED)))
        type.setCustomValue(KEYS_RECONCILED, indexed);
      final TypeState state = stateOf(database, type);
      if (state != null)
        state.keysReconcileFailedAt = null;
    } catch (final RuntimeException e) {
      // what this user may not do another one may, and a type replaced meanwhile says nothing of the one that has its name now
      if (ErrorCategory.of(e) == ErrorCategory.SECURITY || !isCurrentType(database, type))
        return;
      stateFor(database, type).keysReconcileFailedAt = System.nanoTime();
      LogManager.instance().log(MongoDBCollectionWrapper.class, Level.WARNING,
          "Cannot check the keys of the unique indexes of collection '%s': a record written through another protocol before this release may not be found by its _id until a later write tries again (%s)",
          null, collectionName, e.getMessage());
    }
  }

  /** {@code type} and every type under it, each once. */
  private static Set<DocumentType> withSubTypes(final DocumentType type) {
    final Set<DocumentType> types = new LinkedHashSet<>();
    addWithSubTypes(type, types);
    return types;
  }

  private static void addWithSubTypes(final DocumentType type, final Set<DocumentType> types) {
    if (types.add(type))
      for (final DocumentType subType : type.getSubTypes())
        addWithSubTypes(subType, types);
  }

  /** Whether {@code type} is still in the schema, rather than dropped, or replaced by another type of the same name. */
  private static boolean isCurrentType(final Database database, final DocumentType type) {
    return database.getSchema().getTypeOrNull(type.getName()) == type; // NOPMD: identity is the point
  }

  /**
   * Gives each record that cannot have all its keys the ones it can have, each in a transaction of its own, and logs the records left
   * without one, apart for the two reasons there are.
   */
  private static void reconcileKeyByKey(final Database database, final String collectionName, final List<RID> rids) {
    final Set<RID> duplicated = new LinkedHashSet<>();
    final Set<RID> invalid = new LinkedHashSet<>();
    for (final RID rid : rids) {
      final MongoKeys.TypeKeys keys = MongoKeys.keysOf(database.getSchema().getTypeByBucketId(rid.getBucketId()));
      if (keys != null)
        for (final MongoKeys.TypeKeys key : keys.each())
          try {
            writeKeysOf(database, List.of(rid), (all, record) -> key.update(record));
          } catch (final RuntimeException e) {
            if (!isRefusedKey(e))
              throw e;
            (ErrorCategory.of(e) == ErrorCategory.DUPLICATED_KEY ? duplicated : invalid).add(rid);
          }
    }
    if (!duplicated.isEmpty())
      LogManager.instance().log(MongoDBCollectionWrapper.class, Level.WARNING,
          "%d record(s) of collection '%s' hold an _id or a unique value another record has: the MongoDB protocol does not find them by it until they are changed or deleted (%s)",
          null, duplicated.size(), collectionName, firstOf(duplicated));
    if (!invalid.isEmpty())
      LogManager.instance().log(MongoDBCollectionWrapper.class, Level.WARNING,
          "%d record(s) of collection '%s' cannot have the key of a unique index (parallel arrays, or a content the type refuses): the index does not cover them until they are changed or deleted (%s)",
          null, invalid.size(), collectionName, firstOf(invalid));
  }

  private static List<RID> firstOf(final Set<RID> rids) {
    return rids.stream().limit(10).toList();
  }

  /** Whether {@code e} says that a record cannot have its keys, rather than that they could not be written now. */
  private static boolean isRefusedKey(final RuntimeException e) {
    if (e instanceof MongoServerError)
      return true;
    final ErrorCategory category = ErrorCategory.of(e);
    return category == ErrorCategory.DUPLICATED_KEY || category == ErrorCategory.VALIDATION;
  }

  /**
   * Applies {@code change} to the keys of {@code rids} in one transaction or, when a record cannot have its own, each in one, adding those
   * to {@code refused}.
   */
  private static void reconcileKeysOf(final Database database, final List<RID> rids,
      final BiPredicate<MongoKeys.TypeKeys, MutableDocument> change, final List<RID> refused) {
    try {
      writeKeysOf(database, rids, change);
    } catch (final RuntimeException e) {
      if (!isRefusedKey(e))
        throw e;
      if (rids.size() == 1)
        refused.add(rids.getFirst());
      else
        for (final RID rid : rids)
          reconcileKeysOf(database, List.of(rid), change, refused);
    }
  }

  /**
   * Writes the records whose keys {@code change} changes, in one transaction. No event is fired: nothing a listener or a trigger of the
   * application looks at changes, and none of them can refuse the keys. The read listeners are not asked either: what they make of a
   * record (a field decrypted) would be stored in place of what the record holds, with no update listener to turn it back.
   */
  private static void writeKeysOf(final Database database, final List<RID> rids,
      final BiPredicate<MongoKeys.TypeKeys, MutableDocument> change) {
    MongoWriteConflicts.retry(database, null, false, () -> {
      final OwnTransaction tx = OwnTransaction.begin((DatabaseInternal) database);
      try {
        for (final RID rid : rids) {
          final MutableDocument record;
          try {
            record = loadStored((DatabaseInternal) database, rid);
          } catch (final RecordNotFoundException e) {
            continue;
          }
          final MongoKeys.TypeKeys keys = MongoKeys.keysOf(record.getType());
          if (keys != null && change.test(keys, record))
            ((DatabaseInternal) database).updateRecordWithoutEvents(record);
        }
        tx.commit();
        return null;
      } finally {
        tx.rollbackIfMine();
      }
    });
  }

  /**
   * The record as it is stored, to be modified: {@code rid.asDocument().modify()} without the read listeners, neither those that hide it
   * nor those that change it. The caller is in a transaction of its own that has not touched the record.
   */
  private static MutableDocument loadStored(final DatabaseInternal database, final RID rid) {
    final LocalSchema schema = database.getSchema().getEmbedded();
    final LocalBucket bucket = schema.getBucketById(rid.getBucketId(), false);
    if (bucket == null)
      throw new RecordNotFoundException("Record " + rid + " not found", rid);
    database.checkPermissionsOnFile(rid.getBucketId(), SecurityDatabaseUser.ACCESS.READ_RECORD);
    final DocumentType type = schema.getTypeByBucketId(rid.getBucketId());
    if (type instanceof VertexType)
      // modify() pins the page of a vertex, and reads the vertex again through the listeners unless the transaction holds it already
      try {
        bucket.fetchPageInTransaction(rid);
      } catch (final IOException e) {
        throw new DatabaseOperationException("Cannot read record " + rid, e);
      }
    final Binary stored = bucket.getRecordWithoutEvents(rid);
    if (stored == null)
      throw new RecordNotFoundException("Record " + rid + " not found", rid);
    final DatabaseInternal instance = database.getWrappedDatabaseInstance();
    return instance.getRecordFactory().newImmutableRecord(instance, type, rid, stored.copyOfContent(), null).asDocument().modify();
  }

  /**
   * The unique index on the plain {@code _id} this plugin built before #12073.
   */
  private static TypeIndex findUniqueIdIndex(final DocumentType type) {
    for (final TypeIndex index : type.getAllIndexes(false))
      // asked on every insert of a subtype, next to the DDL of the other protocols: an index that is being dropped is none
      if ("_id".equals(MongoKeys.uniquePropertyOf(index)))
        return index;
    return null;
  }

  /**
   * Whether the collection has the unique index of its {@code _id}, the one on its derived key or the one built before #12073.
   */
  static boolean hasUniqueIdIndex(final DocumentType type) {
    return MongoKeys.hasIdKeyIndex(type) || findUniqueIdIndex(type) != null;
  }

  @Override
  public List<Document> insertDocuments(final List<Document> list, final boolean b) {
    return null;
  }

  @Override
  public Document updateDocuments(final Document document, final Document document1, final ArrayFilters filters, final boolean b, final boolean b1,
      final Oplog opLog) {
    return null;
  }

  @Override
  public int deleteDocuments(final Document document, final int limit) {
    return 0;
  }

  @Override
  public int deleteDocuments(final Document document, final int i, final Oplog oplog) {
    return 0;
  }

  @Override
  public Document handleDistinct(final Document document) {
    return null;
  }

  @Override
  public Document getStats() {
    return null;
  }

  @Override
  public Document validate() {
    throw new UnsupportedOperationException();
  }

  @Override
  public Document findAndModify(final Document document) {
    return null;
  }

  /**
   * The library's interface answers an int: the count is clamped to it, never wrapped (issue #11449). The {@code count} command reads
   * {@link #countDocuments} instead, which answers the whole count.
   */
  @Override
  public int count(final Document document, final int skip, final int limit) {
    return clampToInt(countDocuments(document, skip, limit));
  }

  /**
   * The documents {@code document} matches, past {@code skip} and up to {@code limit}, as a long: a type holds more documents than an
   * int counts (issue #11449).
   */
  long countDocuments(final Document document, final long skip, final long limit) {
    // The count command's own default for an unspecified limit is -1 (MongoDBDatabaseWrapper#countCollection), so
    // limit <= 0 here means "no limit" - deliberately, not incidentally lining up with an explicit limit: 0.
    final MongoFilter filter = new MongoFilter(database, document);
    long counted = 0;

    if (filter.isEmpty()) {
      // Without a filter every document of the type matches: skip and limit are arithmetic on the type's O(1) counter, the same
      // documents find() iterates (not those of its subtypes), with no record read and no bound narrowed to an int as SQL SKIP/LIMIT do
      counted = Math.max(0L, database.countType(collectionName, false) - Math.max(0L, skip));
      if (limit > 0)
        counted = Math.min(counted, limit);
    } else {
      // the documents are tested one by one: the skipped matches are not counted, the scan stops at the limit
      final long[] skipped = { 0L };
      final long[] matched = { 0L };
      // every matching row, not only those with an identity: a sample of a TIMESERIES type has none (issue #10442)
      filter.scanMatchingRows(database, collectionName, row -> {
        if (skipped[0] < skip) {
          skipped[0]++;
          return true;
        }
        matched[0]++;
        return limit <= 0 || matched[0] < limit;
      });
      counted = matched[0];
    }

    return counted;
  }

  @Override
  public boolean isEmpty() {
    return MongoCollection.super.isEmpty();
  }

  @Override
  public int count() {
    return clampToInt(database.countType(getCollectionName(), false));
  }

  private static int clampToInt(final long count) {
    return (int) Math.min(Integer.MAX_VALUE, count);
  }

  @Override
  public int getNumIndexes() {
    return 0;
  }

  @Override
  public List<Index<Long>> getIndexes() {
    return null;
  }

  @Override
  public void drop() {
    database.getSchema().dropType(collectionName);
    forgetIdIndex(database, collectionName);
  }

  /**
   * The documents of a query, read and converted as the cursor is consumed.
   *
   * @param sortOrder the order of the answer, or {@code null} for the order the documents are read in
   */
  private MongoFindCursor queryDocuments(final MongoFilter filter, final MongoSortOrder sortOrder, final int numberToSkip,
      final int numberToReturn, final MongoProjection projection) {
    // a TIMESERIES type keeps its samples in its own engine, not in its buckets: the scan would answer no document while the
    // count answers the samples, so it is read with SQL, which serves them (issue #10442)
    if (filter.isEmpty() && !(database.getSchema().getTypeOrNull(collectionName) instanceof TimeSeriesType)) {
      // SCAN
      final Iterator<?> records = database.iterateType(collectionName, false);
      if (sortOrder == null)
        return new MongoFindCursor(records, null, numberToSkip, numberToReturn, projection);
      return sorted(sortOrder, numberToSkip, numberToReturn, records, projection);
    }

    // EXECUTE A SQL QUERY. A filter the SQL cannot answer exactly (see MongoFilter) is applied to the rows the query returns, in the
    // order it returns them, so skip and limit count the matches
    final Map<String, Object> params = new HashMap<>();
    final StringBuilder sql = new StringBuilder("select from ").append(Identifier.quote(collectionName));

    filter.appendCandidateWhere(sql, params, database.getSchema().getTypeOrNull(collectionName));

    final ResultSet rs = database.query("SQL", sql.toString(), params);
    // the cursor owns the result set once it exists: a sort reads every row at once and is done with it
    boolean handedOver = false;
    try {
      final Iterator<?> rows = filter.isEmpty() ? rs : new FilteredIterator(rs, filter);
      if (sortOrder == null) {
        final MongoFindCursor cursor = new MongoFindCursor(rows, rs, numberToSkip, numberToReturn, projection);
        handedOver = true;
        return cursor;
      }
      return sorted(sortOrder, numberToSkip, numberToReturn, rows, projection);
    } finally {
      if (!handedOver)
        rs.close();
    }
  }

  /**
   * The cursor over the rows in the order of a sort, which is known only once every row is read. The rows it holds are counted
   * against the heap limits for as long as the cursor is open: closing the cursor gives them back.
   */
  private MongoFindCursor sorted(final MongoSortOrder sortOrder, final int numberToSkip, final int numberToReturn, final Iterator<?> rows,
      final MongoProjection projection) {
    final OperationHeapLimit heap = MongoResultHeap.of(database, "MongoDB sort");
    final List<Object> result = new ArrayList<>();
    try {
      fillSorted(sortOrder, numberToSkip, numberToReturn, result, rows, heap);
    } catch (final RuntimeException | Error e) {
      heap.release();
      throw e;
    }
    return new MongoFindCursor(result.iterator(), heap::release, 0L, 0L, projection);
  }

  /**
   * Answers the matching rows in the BSON order of the sort, then skips and limits (issue #12069). SQL {@code ORDER BY} cannot be used:
   * it coerces across types and sees an array as one value, so it answers another order and paginates over other documents. With a
   * limit only the first {@code skip + limit} documents of the order are held, and only those are converted to a reply document: the
   * others are placed by the few properties the sort reads, and the ones answered are converted as the cursor serves them.
   *
   * @param result receives the rows, or the converted documents when every match was converted to be placed
   * @param heap   what every row or document the sort holds is charged to: the sort fails when it holds more than the limits allow
   */
  private static void fillSorted(final MongoSortOrder sortOrder, final int numberToSkip, final int numberToReturn, final List<Object> result,
      final Iterator<?> rows, final OperationHeapLimit heap) {
    final int skip = Math.max(numberToSkip, 0);
    if (numberToReturn > 0) {
      final int kept = (int) Math.min(Integer.MAX_VALUE, (long) skip + numberToReturn);
      final MongoSortOrder.TopEntries<Object> top = new MongoSortOrder.TopEntries<>(sortOrder, kept);
      long position = 0;
      long held = 0;
      while (rows.hasNext()) {
        final Object row = rows.next();
        final Object[] keys = sortOrder.keyOf(MongoDBToSqlTranslator.toMatchDocument(propertiesOf(row), sortOrder.properties()));
        if (top.accepts(keys)) {
          final MongoSortOrder.Entry<Object> evicted = top.offer(new MongoSortOrder.Entry<>(keys, position, row));
          if (evicted == null)
            heap.add(++held, row);
          else if (evicted.value != row)
            // the buffer keeps what it held, with a better row in the place of the worst: the charge follows the rows it retains
            heap.replace(evicted.value, row);
        }
        ++position;
      }
      final List<MongoSortOrder.Entry<Object>> sorted = top.sorted();
      for (int i = skip; i < sorted.size(); i++)
        result.add(sorted.get(i).value);
    } else {
      // every match is answered: each is converted once, and its keys read off the reply document. Known cost: without a limit
      // every match is held before the sort (mongod would spill to disk past 100MB), as the SQL ORDER BY this replaces held them,
      // under the same limits
      final List<MongoSortOrder.Entry<Document>> entries = new ArrayList<>();
      while (rows.hasNext()) {
        final Document document = MongoFindCursor.toDocument(rows.next());
        entries.add(new MongoSortOrder.Entry<>(sortOrder.keyOf(document), 0, document));
        MongoResultHeap.add(heap, entries.size(), document);
      }
      sortOrder.sort(entries);
      for (int i = skip; i < entries.size(); i++)
        result.add(entries.get(i).value);
    }
  }

  private static Map<String, Object> propertiesOf(final Object row) {
    if (row instanceof Result result)
      return result.toPropertyMap(false);
    if (row instanceof com.arcadedb.database.Document document)
      return document.toMap(false);
    throw new IllegalArgumentException("Object not supported: " + (row != null ? row.getClass().getName() : null));
  }

  // com.arcadedb.database.Document is spelled out in full below: its simple name is the one of the MongoDB Document imported here
  /**
   * The rows (or records) of an iterator that match a filter.
   */
  private static final class FilteredIterator implements Iterator<Object> {
    private final Iterator<?> rows;
    private final MongoFilter filter;
    private       Object      next;

    FilteredIterator(final Iterator<?> rows, final MongoFilter filter) {
      this.rows = rows;
      this.filter = filter;
    }

    @Override
    public boolean hasNext() {
      while (next == null && rows.hasNext()) {
        final Object candidate = rows.next();
        final boolean matches;
        if (candidate instanceof Result row)
          matches = filter.matchesRow(row);
        else if (candidate instanceof com.arcadedb.database.Document document)
          matches = filter.matches(document);
        else
          throw new IllegalArgumentException("Object not supported: " + (candidate != null ? candidate.getClass().getName() : null));
        if (matches)
          next = candidate;
      }
      return next != null;
    }

    @Override
    public Object next() {
      if (!hasNext())
        throw new NoSuchElementException();
      final Object result = next;
      next = null;
      return result;
    }
  }
}
