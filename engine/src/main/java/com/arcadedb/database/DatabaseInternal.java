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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.database.async.AsyncQuiesce;
import com.arcadedb.engine.Dictionary;
import com.arcadedb.engine.FileManager;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.PageManager;
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.engine.WALFileFactory;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseIsReopeningException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphEngine;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.columnar.ColumnarIndexManager;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.optimizer.statistics.GraphStatisticsCache;
import com.arcadedb.query.opencypher.query.CypherPlanCache;
import com.arcadedb.query.opencypher.query.CypherStatementCache;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.parser.ExecutionPlanCache;
import com.arcadedb.query.sql.parser.StatementCache;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.serializer.BinarySerializer;
import com.arcadedb.utility.CallableNoReturn;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

import java.io.IOException;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.logging.Level;

/**
 * Internal API, do not use as an end user.
 */
@ExcludeFromJacocoGeneratedReport
public interface DatabaseInternal extends Database {
  enum CALLBACK_EVENT {
    TX_AFTER_WAL_WRITE, DB_NOT_CLOSED, DB_AFTER_OPEN,
    /**
     * Fired on the thread that closes (or drops) the database, as the first step of the close, before anything is torn down. For what
     * runs in the background on behalf of the database and has to stop with it (the jobs of {@code apoc.periodic.submit}). A callback
     * that throws is logged and does not stop the close.
     */
    DB_CLOSING,
    /**
     * Fired on the thread that ran a schema mutation, as the LAST step of the outermost
     * {@code LocalSchema.recordFileChanges} frame, still under the database write lock: the change is applied, its
     * files are registered or dropped and {@code schema.json} is saved, and nothing else happens before the lock is
     * released. Exists for tests that need to check the file set and the schema file agree before any other thread
     * can observe them (issue #7457). A callback must not wait for another thread to take the database lock, and it
     * must not throw: the change is applied and saved by the time it runs, so a throw would report as failed a DDL
     * that fully succeeded. "Saved" has the one exception every schema save has: a DDL run by a thread with a
     * transaction open has its save postponed to the commit, so at that moment the file still predates the change.
     */
    SCHEMA_AFTER_FILE_CHANGES
  }

  /**
   * The record a graph reference names - an adjacency entry, the endpoint of an edge - looked up without reading it, like
   * {@code lookupByRID(rid, false)}, and marked as reached through the graph (issue #11713), with the mark of a walk that begins
   * now: see {@link #lookupThroughGraph(RID, char)}.
   */
  default Record lookupThroughGraph(final RID rid) {
    return lookupThroughGraph(rid, graphWalkMark());
  }

  /**
   * The record a graph reference names, looked up without reading it and marked with {@code walkMark}, the mark of the walk that
   * read the reference (issue #11713). A walk reads the reference, and the record only when somebody reads a property of it: a
   * transaction that commits in between can delete both, and the record is then gone by the time it is read. Marked, its read
   * answers that case with a retryable {@link com.arcadedb.exception.ConcurrentModificationException}, and so does this lookup when
   * it reads the record at once (REPEATABLE_READ). A reference that was dangling already, and a record looked up by a caller that
   * named the RID itself, keep answering {@link com.arcadedb.exception.RecordNotFoundException}: see
   * {@link ImmutableDocument#missingGraphRecord}.
   */
  default Record lookupThroughGraph(final RID rid, final char walkMark) {
    final Record record;
    try {
      record = lookupByRID(rid, false);
    } catch (final RecordNotFoundException e) {
      throw ImmutableDocument.missingGraphRecord(this, rid, walkMark, e);
    }
    if (record instanceof ImmutableDocument document)
      document.markReachedThroughGraph(walkMark);
    return record;
  }

  /**
   * The mark of a graph walk that begins now ({@link ImmutableDocument#commitMark}): the commits published when the outermost open
   * transaction began, which no reference it reads can predate, or the commits published now for a walk with no transaction.
   * Taken once per walk and handed to {@link #lookupThroughGraph(RID, char)} for every reference it reads.
   */
  default char graphWalkMark() {
    final TransactionContext tx = outermostActiveTransaction();
    return ImmutableDocument.commitMark(tx != null ? tx.getPublishedCommitsAtBegin() : getTransactionManager().getPublishedCommits());
  }

  /**
   * The outermost transaction open on this thread, or null. A walk and the read of what it handed out are judged against it, and
   * against it alone, whatever transaction is nested in it at either moment: it began before any of them, and it counts every
   * commit nested in it since (see {@link TransactionContext#getNestedPublications()}), so the mark and the commits discounted
   * from it share one baseline (issue #11713).
   */
  default TransactionContext outermostActiveTransaction() {
    final DatabaseContext.DatabaseContextTL current = DatabaseContext.INSTANCE.getContextIfExists(getDatabasePath());
    if (current == null)
      return null;
    for (final TransactionContext tx : current.transactions)
      if (tx.isActive())
        return tx;
    return null;
  }

  /**
   * The statements begun in the transactions open on this thread, nested ones included (see
   * {@link TransactionContext#getStatementsBegun()}): a statement run in a transaction nested in another is a statement of the
   * outermost one too, which is the one the openCypher transaction clock belongs to (issue #15389). 0 without a transaction.
   */
  default int statementsBegunInTransaction() {
    final DatabaseContext.DatabaseContextTL current = DatabaseContext.INSTANCE.getContextIfExists(getDatabasePath());
    if (current == null)
      return 0;
    int begun = 0;
    for (final TransactionContext tx : current.transactions)
      if (tx.isActive())
        begun += tx.getStatementsBegun();
    return begun;
  }

  default TransactionContext getTransaction() {
    final TransactionContext tx = getTransactionIfExists();
    if (tx == null)
      throw new TransactionException("Transaction not started on current thread");
    return tx;
  }

  long getSize();

  TransactionContext getTransactionIfExists();

  MutableEmbeddedDocument newEmbeddedDocument(EmbeddedModifier modifier, String typeName);

  DatabaseInternal getEmbedded();

  /**
   * Closes the database with drop semantics but without removing its files, leaving their deletion to the
   * caller. Only the embedded instance supports it: reach it through {@link #getEmbedded()}, as the wrappers
   * reject it the way they reject {@code drop()} and {@code close()}.
   */
  default void closeForDrop() {
    throw new UnsupportedOperationException("Only an embedded database instance can be closed for drop");
  }

  /**
   * Closes the database because the same database is about to be reopened under its name: an operation still holding
   * this handle is refused with the retryable {@link DatabaseIsReopeningException} instead of the permanent
   * {@link DatabaseIsClosedException} (issue #8199). Only the embedded instance supports it, like {@link #closeForDrop()}.
   */
  default void closeForReopen() {
    throw new UnsupportedOperationException("Only an embedded database instance can be closed for reopen");
  }

  DatabaseContext.DatabaseContextTL getContext();

  FileManager getFileManager();

  RecordFactory getRecordFactory();

  BinarySerializer getSerializer();

  /**
   * The dictionary the serializer resolves property names through, refused like {@link #getSchema()} once the database is
   * closed. Unlike {@link #getSchema()} it does not make sure the calling thread has a transaction context: the serializer
   * asks for the dictionary on every property it reads, and a property read of a record already loaded needs no context,
   * while looking it up costs a thread-local and a map read per property (#12356). What a read reaches beyond the record's
   * own bytes (an external value, a linked record) goes through {@link #getSchema()} or a lookup, which still set it up.
   */
  default Dictionary getDictionary() {
    return getSchema().getDictionary();
  }

  PageManager getPageManager();

  DatabaseInternal getWrappedDatabaseInstance();

  /**
   * Unwraps a database to its underlying instance (e.g., ServerDatabase → LocalDatabase).
   * Ensures consistent identity regardless of wrapper layers.
   */
  static Database unwrap(final Database database) {
    if (database instanceof DatabaseInternal) {
      final DatabaseInternal internal = ((DatabaseInternal) database).getWrappedDatabaseInstance();
      if (internal != null && internal != database)
        return unwrap(internal);
    }
    return database;
  }

  Map<String, Object> getWrappers();

  void setWrapper(final String name, final Object instance);

  void checkPermissionsOnDatabase(SecurityDatabaseUser.DATABASE_ACCESS access);

  void checkPermissionsOnFile(int fileId, SecurityDatabaseUser.ACCESS access);

  /**
   * Per-type equivalent of {@link #checkPermissionsOnFile(int, SecurityDatabaseUser.ACCESS)} for a type that owns
   * no bucket to check a file id against (a TimeSeries type: its data lives in its own engine, not a
   * {@code LocalBucket}).
   */
  void checkPermissionsOnType(String typeName, SecurityDatabaseUser.ACCESS access);

  boolean checkTransactionIsActive(boolean createTx);

  boolean isAsyncProcessing();

  /**
   * Barrier against the asynchronous executor: returns only once every task already submitted has run <b>and</b> the
   * batch transaction each worker keeps open across {@link com.arcadedb.GlobalConfiguration#ASYNC_TX_BATCH_SIZE} tasks
   * has been committed. Does nothing - and in particular does not start the executor - on a database that never used
   * it.
   * <p>
   * This is what a caller that needs to <i>read</i> what the async side wrote has to use. Polling
   * {@link #isAsyncProcessing()} instead is not equivalent, and that was the bug of issue #6281: the predicate answers
   * about TASKS, and the tasks of a batch are all long finished while their records are still uncommitted, so an index
   * built on the strength of a {@code false} there was built over a bucket that did not contain them yet.
   *
   * @throws com.arcadedb.exception.NeedRetryException when called from one of the executor's OWN worker threads - a
   *     command dispatched with {@code awaitResponse=false}, for instance. The wait cannot be satisfied from inside
   *     the thing it waits for, so it is refused rather than deadlocked on; run the command synchronously instead.
   */
  void waitForAsyncCompletion();

  /**
   * The barrier above <b>held open</b>: returns once every async worker has committed its batch <i>and parked</i>, and
   * keeps them parked until the returned handle is closed (issue #6303, item 2).
   * <p>
   * {@link #waitForAsyncCompletion()} answers about the past and nothing else - the instant it returns a worker may
   * take the next task and write a record. That is enough for a caller that only has to READ what the async side
   * wrote; it is not enough for one that SCANS while it builds something out of the scan, because a record written
   * during the scan is missed by it and, having been saved before the index existed, staged no entry for it either.
   * Every scan-based index build therefore holds this instead.
   * <p>
   * <b>The cost, because it is not small and callers hold this for their whole build.</b> While the quiescence is
   * held every worker of the database is parked, so a task queued behind the park - a plain
   * {@code async().createRecord(...)} from an unrelated caller - waits for the build, and once that worker's bounded
   * queue fills, the backpressure in {@code scheduleTask} reaches the SUBMITTING thread too. On a long build (a
   * sorted build that spills to disk, say) that is the database's whole asynchronous ingestion path stalled for the
   * duration. It is the right trade and not an oversight: the alternative is the silently incomplete index of
   * #6281, and releasing the workers between the index's registration and the scan does not help - a record written
   * in that window would then be indexed twice, once by its own staged operation and once by the scan. A build is
   * also not something to run on a database at peak write load, which this makes true rather than merely advisable.
   *
   * @return a handle to close when the scan is done. Never null; a database that never used the async API gets one
   *     that does nothing.
   *
   * @throws com.arcadedb.exception.NeedRetryException when called from one of the executor's own worker threads, or
   *     when a worker does not park in time.
   */
  AsyncQuiesce quiesceAsync();

  long getResultSetLimit();

  long getReadTimeout();

  void registerCallback(CALLBACK_EVENT event, Callable<Void> callback);

  void unregisterCallback(CALLBACK_EVENT event, Callable<Void> callback);

  void executeCallbacks(CALLBACK_EVENT event) throws IOException;

  GraphEngine getGraphEngine();

  TransactionManager getTransactionManager();

  /** The owner of the columnar projections of this database, one per embedded database whatever wrapper is asked. */
  ColumnarIndexManager getColumnarIndexManager();

  void createRecord(MutableDocument record);

  void createRecord(Record record, String bucketName);

  /**
   * Creates the record without taking the database read lock, dispatching the before/after-create listeners itself.
   *
   * @return {@code true} when the record was created, {@code false} when a before-create listener vetoed it (the record is then
   * left without an identity)
   */
  boolean createRecordNoLock(Record record, String bucketName, boolean discardRecordAfter);

  /**
   * Creates the record exactly as {@link #createRecord(Record, String)} does, under the database read lock, but answers what the
   * engine answered, which {@link #createRecord(Record, String)} and {@link MutableDocument#save()} throw away. A caller that COUNTS
   * creations - the integer a protocol replies - must use this one (or {@link MutableDocument#saveReportingVeto()}), or a create a
   * listener vetoed is counted as done (issue #9974). The create-side twin of {@link #deleteRecordReportingVeto(Record)}.
   *
   * @param bucketName the bucket to create the record in, {@code null} for the one the type selects
   *
   * @return {@code true} when the record was created, {@code false} when a before-create listener vetoed it. Every other refusal
   * (a constraint, a permission, a duplicated key, a read-only database) is thrown, as by {@link #createRecord(Record, String)}.
   */
  default boolean createRecordReportingVeto(final Record record, final String bucketName) {
    return executeInReadLock(() -> createRecordNoLock(record, bucketName, false));
  }

  /**
   * Emergency repair: recreates {@code record} at {@code position} in {@code bucket}, i.e. at the exact RID a
   * deleted record used to hold, so existing references to that RID stay valid. Behind {@code RESTORE
   * DOCUMENT/VERTEX/EDGE} and {@link GraphEngine#restoreVertexAt}.
   * <p>
   * {@link com.arcadedb.engine.LocalBucket#restoreRecordAtPosition} performs only the physical page write, exactly
   * like bucket-level create/delete. Everything a create folds on top of that page write - the transaction's cached
   * bucket record-count delta that {@code count(*)} reads (#6069), the transaction record cache, and the record's
   * index entries (#6120) - is the caller's job, and having each RESTORE call site do it by hand is how both of
   * those were missed. It lives here, next to {@code createRecordNoLock}, so there is one place to forget.
   * <p>
   * Follows {@code createRecordNoLock}'s transaction contract: it joins the caller's transaction, and on a database
   * with {@code setAutoTransaction(true)} it wraps itself in an implicit one rather than throwing - RESTORE must not
   * be the one statement that behaves differently from an INSERT for those callers. {@code record} must not already
   * be persistent.
   * <p>
   * Since #6127 the parity is complete: default values, {@code validate()} and the create events (database-level and
   * per-type) all apply, so a restored record is indistinguishable from one an INSERT at the same RID would have
   * produced. Restoring past a type's constraints used to be allowed on the grounds that an emergency repair must
   * never be blocked, but the record it produced could not be UPDATEd afterwards ({@code updateRecord} validates too)
   * and no consistency pass ever flagged it - {@code CHECK DATABASE} is structural and does not read schema
   * constraints. The one intentional difference from {@code createRecordNoLock}: a {@code beforeCreate} listener that
   * vetoes raises here instead of returning quietly, because a repair that reports success without writing the record
   * is the one outcome this call must never produce. Everything above runs inside the same read lock as the write, so
   * a listener - arbitrary user code - cannot run against a database an {@code executeInWriteLock} caller
   * ({@code drop()}, {@code close()}) is free to close underneath it, and the occupied-slot check comes first so that
   * the likeliest mistake with this call is not masked by the record's own constraints.
   *
   * @return the RID the record was restored at, always {@code bucket}'s file id at {@code position}
   *
   * @throws ValidationException        if {@code record} violates its type's constraints
   * @throws DatabaseOperationException if a {@code beforeCreate} listener vetoed the restore
   */
  RID restoreRecord(Record record, LocalBucket bucket, long position);

  void updateRecord(Record record);

  /**
   * Updates the record exactly as {@link #updateRecord(Record)} does, but answers what the engine answered, which
   * {@link #updateRecord(Record)} and {@link MutableDocument#save()} throw away. A caller that COUNTS updates must use this one (or
   * {@link MutableDocument#saveReportingVeto()}), or an update a listener vetoed is counted as done (issue #9974).
   *
   * @return {@code true} when the update was applied (in a transaction: queued for the commit), {@code false} when a before-update
   * listener vetoed it or this transaction has already deleted the record (#7149). Every other refusal is thrown, as by
   * {@link #updateRecord(Record)}.
   */
  boolean updateRecordReportingVeto(Record record);

  /**
   * Updates the record exactly as {@link #updateRecord(Record)} does - validation, indexes, the {@code updateRecord}
   * statistic, the deferral to the commit - but without firing the before/after-update listeners, the database's or the
   * type's. Reserved to the engine's own bookkeeping on a record whose properties it does not change: the edge list head
   * pointers a vertex carries, rewritten when the vertex gets its first edge of a direction or a new head segment (issue
   * #10207). Announced as an update, that write fired a vertex's UPDATE triggers on an edge creation now and then, and a
   * BEFORE UPDATE veto on it dropped the pointer, leaving the new edge an orphan no traversal of the vertex reached.
   */
  void updateRecordWithoutEvents(Record record);

  /**
   * Writes an updated record to its page now, and nothing else: no validation, no events, no statistics. The building
   * block the commit uses to flush the updates it deferred, which were validated, announced and counted when they were
   * made. To UPDATE a record, use {@link #updateRecordReportingVeto(Record)} or
   * {@link #updateRecordWithEventsNoLock(Record, boolean)}.
   */
  void updateRecordNoLock(Record record, boolean discardRecordAfter);

  /**
   * Updates the record exactly as {@link #updateRecordReportingVeto(Record)} does - preconditions, validation, the
   * before/after-update listeners, the {@code updateRecord} statistic - but without the database read lock and writing
   * the record to its page now, inside the caller's transaction, instead of queueing it for the commit. The update
   * sibling of {@link #createRecordNoLock} and {@link #deleteRecordNoLock}, used the same way by the asynchronous update
   * task (issue #9987).
   *
   * @return {@code true} when the update was applied, {@code false} when a before-update listener vetoed it
   */
  boolean updateRecordWithEventsNoLock(Record record, boolean discardRecordAfter);

  /**
   * Deletes the record without taking the database read lock, dispatching the before/after-delete listeners itself.
   *
   * @return {@code true} when the record was deleted, {@code false} when a before-delete listener vetoed it. The
   * asynchronous delete task relies on this to skip its success callback on a veto without dispatching the listeners
   * a second time (issue #7003).
   */
  boolean deleteRecordNoLock(Record record);

  /**
   * Deletes the record exactly as {@link #deleteRecord(Record)} does, under the database read lock, but answers what the engine
   * answered, which {@link #deleteRecord(Record)} and {@link Record#delete()} (both {@code void}) throw away. A caller that
   * COUNTS deletions - the integer a protocol replies - must use this one, or a delete a listener vetoed is counted as done
   * (issue #9837).
   *
   * @return {@code true} when the record was deleted, {@code false} when a before-delete listener vetoed it. Every other refusal
   * (a permission, a conflict, a read-only database) is thrown, as by {@link #deleteRecord(Record)}.
   */
  default boolean deleteRecordReportingVeto(final Record record) {
    return executeInReadLock(() -> deleteRecordNoLock(record));
  }

  /**
   * Deletes an edge record the way {@code edge.delete()} does - index cleanup, external values, delete events and
   * the graph disconnection - except that it does NOT disconnect the edge from the endpoint vertex named by
   * {@code skipEndpoint}.
   * <p>
   * #5760: for {@code GraphEngine.deleteVertex}, which passes the vertex it is deleting. That vertex's edge lists
   * are dropped in their entirety a moment later, so removing each edge from them one at a time - a chain walk, a
   * chunk anchor, a compaction and a write-back per edge - is pure waste. See
   * {@link com.arcadedb.graph.GraphEngine#deleteEdge(Edge, RID, Vertex.DIRECTION)} for the contract, including why a
   * self-loop skips both sides and why the self-side READ is untouched.
   * <p>
   * #9779: also for the edge-list iterators' {@code remove()}, which pass the direction of the list they walk and take
   * the entry out of it themselves.
   *
   * @param skipDirection the one list of {@code skipEndpoint} to leave alone, or {@code null} for both of them
   * @return false when a before-delete listener vetoed the delete, so nothing was deleted or disconnected
   */
  boolean deleteEdgeSkippingEndpoint(Edge edge, RID skipEndpoint, Vertex.DIRECTION skipDirection);

  Record invokeAfterReadEvents(Record record);

  /**
   * Adds records read without going through {@link #lookupByRID(RID, boolean)}, which counts its own, to the
   * {@code readRecord} statistic: a bucket scan builds its records straight from the page and reports them here, once per
   * batch (issue #8312).
   */
  default void countRecordsRead(final long count) {
    // NO STATISTICS TO UPDATE BY DEFAULT: ONLY THE LOCAL DATABASE KEEPS THEM
  }

  /**
   * A counter that moves whenever this database may have changed: a record created, updated or deleted, a write
   * transaction committed, a replicated or recovered transaction applied, or a command executed. Only its movement
   * means anything - compare two reads, never the value itself. A reader that memoizes a query result across calls (the per-record LET subquery cache, issue
   * #8400) invalidates on any change, so a caller who updates the database while still iterating the query sees
   * the update on the next row instead of a result computed before it.
   *
   * @return the current counter, or {@code -1} when this implementation does not track modifications, in which case
   * a caller must not memoize anything that depends on database content
   */
  default long getModificationCount() {
    return -1L;
  }

  void kill();

  DocumentIndexer getIndexer();

  WALFileFactory getWALFileFactory();

  StatementCache getStatementCache();

  ExecutionPlanCache getExecutionPlanCache();

  CypherStatementCache getCypherStatementCache();

  CypherPlanCache getCypherPlanCache();

  GraphStatisticsCache getGraphStatisticsCache();

  <RET> RET recordFileChanges(final Callable<Object> callback);

  /**
   * Whether this database limits the size of its schema document, see {@link #refuseSchemaDocumentSize}. An embedded database does
   * not: it writes the document to its own directory only.
   */
  default boolean limitsSchemaDocumentSize() {
    return false;
  }

  /**
   * Asked inside a {@link #recordFileChanges} frame before the schema change is applied. A replicated database sends the document to
   * the other nodes in one entry, whose size has a maximum.
   *
   * @param size       the size of the schema document, in bytes
   * @param growth     the bytes the change adds to it, negative when it removes some
   * @param sizeBefore the size of the document when the outermost frame started: a change that does not exceed it does not grow it
   * @param publishes  whether the frame is the outermost one, the one that publishes the change
   *
   * @return why the change is refused, or {@code null} to let it run
   */
  default String refuseSchemaDocumentSize(final long size, final long growth, final long sizeBefore, final boolean publishes) {
    return null;
  }

  /**
   * Refuses, before a single file is moved, a schema change that renames component files when this database could not
   * publish the renames (issue #9762). A type rename moves its files inside the {@link #recordFileChanges} frame that publishes
   * them (issue #15037), so a refusal of that frame finds nothing moved either: this check answers the common refusal before the
   * rename drains the flush queue and opens the frame. Nothing to refuse on an embedded database; a replicated one refuses on a
   * node that is not the leader, and when a peer could not decode the renames.
   */
  default void checkFileRenamesCanBePublished() {
  }

  /**
   * Runs a schema change that renames component files, from the first file it moves to the publication of the renames, or
   * their undoing. A replicated database marks its copy for the whole run (issue #14585): a node that dies after a file moved and
   * before the entry that publishes the move is committed restarts with files under names the cluster never heard of. A type
   * rename moves its files inside the {@link #recordFileChanges} frame that publishes them (issue #15037), and the mark still
   * brackets the whole run, the frame included. Nothing to mark on an embedded database.
   */
  default void runFileRenames(final Runnable renames) {
    renames.run();
  }

  /**
   * Asks the node that owns the schema to create a type that a statement running here needs and this node may not create itself
   * (issue #10067). A replica runs a write in the transaction its client opened rather than forwarding it (issue #10040), and a
   * statement that names a label no type exists for yet creates that type while it executes: a schema change only the leader may
   * make. The leader creates it on the statement's behalf and this node applies it before returning, so the statement goes on and
   * its DATA stays in the client's transaction. The schema is not transactional anywhere: a ROLLBACK does not take the type back.
   * <p>
   * Called by the type builder, before it takes the schema write lock, for a type that does not exist here. Nothing to do on an
   * embedded database, and on a replicated one outside a client's transaction, where the refusal of a schema change stands.
   *
   * @param typeName        the type the statement needs
   * @param createStatement the {@code CREATE ... TYPE} statement, in SQL, that makes it; a supplier, so that it is built only by a
   *                        database that is going to send it. It answers {@code null} for a description that has no SQL form, and
   *                        then nothing is sent
   *
   * @return true when the type now exists here (the builder then reads it), false when this database does not create types that
   * way and the builder goes on as it always did
   */
  default boolean createMissingTypeOnTheLeader(final String typeName, final Supplier<String> createStatement) {
    return false;
  }

  long getLastUpdatedOn();

  long getLastUsedOn();

  long getOpenedOn();

  /**
   * Saves the configuration. Under Raft HA this replicates EVERY setting this node holds in memory and its
   * {@code configuration.json} does not, including one a concurrent statement put in force and has not submitted yet:
   * a caller that changed one setting saves it with {@link #saveConfiguration(String)} instead (issue #9959).
   */
  void saveConfiguration() throws IOException;

  /**
   * Saves the configuration after the setting {@code key} (as stored, {@code arcadedb.} prefix included) changed. Under
   * Raft HA only that setting is replicated, never another change this node holds in memory and has not saved yet,
   * such as one a concurrent statement is still about to submit (issue #9959). Elsewhere the same as
   * {@link #saveConfiguration()}. A database that wraps another must forward this method, not inherit the default: the
   * default would turn the keyed save back into the whole-difference one.
   */
  default void saveConfiguration(final String key) throws IOException {
    saveConfiguration();
  }

  /**
   * Saves the configuration after {@code change} stored its value (issue #10108). Under Raft HA the entry replicated is the
   * one captured when the change stored the value, so it names that setting with the value that change set, never a value
   * another statement on the same setting stored meanwhile (issue #9959 settled the name, this settles the value). Elsewhere
   * the same as {@link #saveConfiguration()}. Not defaulted: a database that wraps another has to forward it, and an
   * inherited default would turn the save back into one that reads the value at submit time.
   */
  void saveConfiguration(LocalDatabase.SettingChange change) throws IOException;

  Map<String, Object> alignToReplicas();

  SecurityManager getSecurity();

  /**
   * Executes an operation after having locked files.
   */
  <RET> RET executeLockingFiles(Collection<Integer> fileIds, Callable<RET> callable);

  @Override
  default void setDataEncryption(DataEncryption encryption) {
    getSerializer().setDataEncryption(encryption);
  }

  /**
   * Returns the {@link DataEncryption} configured via {@link #setDataEncryption}, or null if none is configured.
   * Used by components that persist data outside the normal record/page path (e.g. {@code
   * GraphAnalyticalViewCSRPersistence}, issue #6583) so that opting into encryption for a database's records also
   * covers side files derived from that data, rather than only the pages the serializer itself writes.
   */
  default DataEncryption getDataEncryption() {
    return getSerializer().getDataEncryption();
  }

  /**
   * Returns true if writes against this database are forwarded to a replication layer
   * (e.g. Raft). Components that capture WAL bytes for replication (like {@link com.arcadedb.graph.GraphBatch})
   * must keep the WAL on for committed transactions when this is true, otherwise the
   * replica nodes will silently miss the changes.
   */
  default boolean isReplicated() {
    return false;
  }

  /**
   * How this database takes part in a commit over linked databases (issue #15819) when its commits go through a replication layer, or null
   * when they do not.
   */
  default LinkedCommit.Replication getLinkedCommitReplication() {
    return null;
  }

  /**
   * Refuses a link to another database (issue #15819) while a node of the cluster runs a version that would misread the records that use it.
   */
  default void checkDatabaseLinksCanBeCreated() {
    // NOT REPLICATED: ONLY THIS NODE READS THEM
  }

  /**
   * Whether a sealed TimeSeries block may record the granularity it was downsampled to, in a record a build before issue #12669
   * cannot read. A replicated database ships the sealed files to its peers, so it answers {@code true} only once every one of them
   * reads the record.
   */
  default boolean canWriteDownsampledGranularity() {
    return true;
  }

  /**
   * Whether a new index may keep every digit of its DATETIME_MICROS and DATETIME_NANOS keys under a setting with which a build before
   * issue #16039 cut them to milliseconds. Every node of a cluster writes to the index, so a replicated database answers {@code true}
   * only once each of them keeps the digits.
   */
  default boolean canKeepSubMillisKeys() {
    return true;
  }

  /**
   * The configuration the replication layer sizes its entries against: where engine code that must fit its work into
   * one replicated entry reads the cap from, as {@code GlobalConfiguration.maxReplicatedRaftEntrySize(...)} and the
   * sealed-store helpers next to it (issue #9430).
   * <p>
   * Not {@link #getConfiguration()}: a database's configuration falls back to the JVM-global values, not to the
   * server's, while the replication layer enforces the cap from the server's. A cap set only in
   * {@code config/server-configuration.json} was therefore enforced at submit and invisible to the engine, which
   * kept producing entries sized for the default. The default answers the database's own configuration, which is
   * right for a database nothing replicates; a replicated wrapper overrides it with the configuration its
   * replication layer was built from.
   */
  default ContextConfiguration getReplicationConfiguration() {
    return getConfiguration();
  }

  /**
   * Runs index compaction, wrapping it in HA replication if this is a Raft leader.
   * The default (standalone) implementation just calls the compaction directly.
   * The HA override captures new files and page content, then replicates them to followers.
   */
  default boolean runWithCompactionReplication(final Callable<Boolean> compaction) throws IOException, InterruptedException {
    try {
      return compaction.call();
    } catch (final IOException | InterruptedException e) {
      throw e;
    } catch (final RuntimeException e) {
      throw e;
    } catch (final Exception e) {
      throw new IOException("Compaction failed", e);
    }
  }

  /**
   * Runs what a compaction persists of its swap on this node - the schema save, the drop of a file it replaced - once the
   * cluster accepted the entry that publishes the compaction, or at once when no replicated compaction runs on this thread,
   * which is always the case standalone (issue #11240). A leader that persisted first and then crashed, or lost the entry
   * to a leadership change, held a layout no other node had, and its index silently missed what the next leader wrote into
   * the files it had replaced. Deferred, the local files stay as the cluster knows them until the entry is in the log.
   *
   * <p>
   * A failure of {@code action} is reported to the caller of the replicated compaction, which then keeps the entry
   * replayable and skips what follows it. Run at once, it is logged and does not propagate: the swap is already in memory and
   * serving, and an exception here would leave the compaction half undone. An action that depends on an earlier one checks
   * for itself whether that one failed (a dropped file the schema on disk still names, say).
   *
   * @param droppedFileId the id of the file {@code action} drops, which the publishing entry announces to the other nodes
   *                      although this node keeps it until then, or -1 when the action drops no file
   * @param action        what to persist
   */
  default void runOnceCompactionIsPublished(final int droppedFileId, final CallableNoReturn action) {
    try {
      action.call();
    } catch (final Error e) {
      throw e;
    } catch (final Throwable e) {
      LogManager.instance().log(this, Level.SEVERE, "Error on persisting the compaction of database '%s'", e, getName());
    }
  }

  /**
   * Hands the commit lock the calling thread holds on {@code fileId}, a file the compaction running on this thread has just
   * created, to that compaction, which releases it once the entry publishing the compaction is accepted or the compaction
   * fails (issue #12236). Until that entry is applied no other node has the file, so a commit that wrote into it and reached
   * the log first shipped pages every other node skipped, and the next commit on those pages was refused cluster-wide as a
   * WAL version gap. Held, the lock makes such a commit wait for the entry instead. Standalone, and outside a replicated
   * compaction, nothing takes the lock over.
   *
   * @param fileId the file the caller locked and created
   *
   * @return true when the lock was taken over and the caller must not release it, false when the caller releases it
   */
  default boolean keepLockedUntilCompactionIsPublished(final int fileId) {
    return false;
  }

  /**
   * Tells the compaction running on this thread that it takes the page count of an existing file back to {@code pages} before it
   * appends to it, discarding pages an earlier compaction wrote and never published (issue #16394). A replicated compaction ships what
   * it appended from the page count it found when it started: without this it would leave out the pages written again below that count.
   * Nothing to do standalone.
   *
   * @param fileId the file the compaction appends to
   * @param pages  the page count it starts from
   */
  default void compactionRollsBackPagesOf(final int fileId, final int pages) {
    // nothing is shipped
  }

  /**
   * Returns true if this node is the current leader (or always true when not replicated, i.e. standalone).
   * Used by engine-internal background work (e.g. the TimeSeries maintenance scheduler) to keep
   * destructive maintenance leader-only without a compile dependency on the HA module.
   */
  default boolean isLeader() {
    return true;
  }

  /**
   * The leadership session this node is in, for work that must stop once this node no longer leads in the term it started in
   * (issue #14339: a {@code TRUNCATE TYPE} deleting in batches while the next leader rebuilds the indexes it dropped). Two reads that
   * answer the same value were taken while this node led in one term, and losing the leadership then winning it back changes the value.
   *
   * @return 0 when the database is not replicated; under HA the Raft term while this node leads, -1 when it does not lead or the term
   * cannot be read
   */
  default long getLeadershipTerm() {
    return 0L;
  }

  /**
   * A {@code TRUNCATE TYPE} on this node ended its claim with definitions of indexes it dropped and could not create again, and that a
   * retry can create (issue #14339). Nothing on a database of its own, whose next open creates them; on the leader of a cluster, queues
   * the run that creates them, which skipped them while the truncate held them.
   */
  default void pendingIndexRebuildsLeftByATruncate() {
    // nothing to queue: a database that is not the leader of a cluster has no run that creates them, and its next open creates them
  }

  /**
   * True when this node is a follower of a cluster, so the engine-internal background work that writes replicated or derived
   * state (a periodic materialized view refresh, TimeSeries maintenance, an analytical view's persisted certificate, a vector
   * index compaction) must leave it to the leader, whose results the follower receives.
   * <p>
   * The one form of that test that cannot be written dead (issues #6948, #11021, #11031). A component that captured its database
   * at schema load holds the raw {@code LocalDatabase}: it is built before the server wraps the database for HA and never sees
   * the wrapper, so its own {@link #isReplicated()} is the default {@code false} forever, and a guard
   * {@code isReplicated() && !isLeader()} written against it never fires. This resolves the instance the node is CURRENTLY
   * served through, on every call, following {@link #getWrappedDatabaseInstance()} to the instance that answers for itself (the
   * replicated wrapper does), so a promotion or a demotion is seen at the next call.
   */
  default boolean isFollower() {
    DatabaseInternal current = this;
    // A server handle wraps the local database, which points at the replicated wrapper: two hops at most, bounded anyway
    for (int hop = 0; hop < 4; hop++) {
      final DatabaseInternal next = current.getWrappedDatabaseInstance();
      if (next == null || next == current)
        break;
      current = next;
    }
    return current.isReplicated() && !current.isLeader();
  }

  /**
   * Registers the post-mutation bytes of a TimeSeries sealed-store file so the HA layer can ship them
   * to followers as part of the current compaction/maintenance replication unit. No-op when standalone:
   * the sealed store is a node-local derived artifact that does not need replication outside HA.
   * Only meaningful while a {@link #runWithCompactionReplication(Callable)} session is active on the
   * calling thread; the buffered blobs are drained and embedded in the SCHEMA_ENTRY shipped at the end
   * of that session.
   *
   * @param typeName     the TimeSeries type owning the shard
   * @param shardIndex   the shard index whose sealed store changed
   * @param sealedFileName the sealed-store file name (relative to the database directory)
   * @param sealedBytes  the full content of the sealed-store file after the mutation
   */
  default void recordTimeSeriesSealedChange(final String typeName, final int shardIndex, final String sealedFileName,
      final byte[] sealedBytes) {
    // no-op: standalone databases do not replicate the sealed store
  }

  /**
   * Gets a global variable value by name.
   * <p>
   * <b>Not replicated in an HA cluster.</b> Global variables are per-node state: under Raft replication
   * ({@code RaftReplicatedDatabase}) every accessor here - this one included - delegates straight to the local
   * node's own {@link LocalDatabase}, with no Raft consensus or replication involved. A value set on one node is
   * invisible to every other node, including after a failover (issue #6560).
   * @param name Variable name (with or without $ prefix)
   * @return The variable value, or null if not set
   */
  Object getGlobalVariable(String name);

  /**
   * Sets a global variable. Setting to null removes the variable.
   * <p>
   * <b>Not replicated in an HA cluster</b> - see {@link #getGlobalVariable(String)}.
   * @param name Variable name (with or without $ prefix)
   * @param value The value to set, or null to remove
   * @return The previous value, or null
   */
  Object setGlobalVariable(String name, Object value);

  /**
   * Atomically sets a global variable only if it is not already set. Unlike calling
   * {@link #getGlobalVariable(String)} followed by {@link #setGlobalVariable(String, Object)}, this check-and-set
   * happens as one operation, so two callers racing on the same name on the SAME node cannot both observe "absent"
   * and both write.
   * <p>
   * <b>Not a cluster-wide distributed lock.</b> The atomicity above is per-node only - see
   * {@link #getGlobalVariable(String)} for why. A caller reaching different nodes of an HA cluster (e.g. two
   * Redis-wire clients connected to different nodes, or the same client across a failover) can each observe
   * "absent" and each believe they won a lock acquired with e.g. Redis {@code SET k v NX}: every node keeps its
   * own independent copy, so two nodes granting the same "lock" simultaneously is expected behavior today, not a
   * bug in this method. Do not rely on this as a real distributed lock in an HA deployment; that would need global
   * variables replicated through Raft, which this method does not do (issue #6560).
   * <p>
   * The default falls back to a non-atomic get-then-set for implementations (e.g. test doubles) that do not need
   * the atomicity guarantee; {@link LocalDatabase} overrides it with a genuinely atomic (per-node) implementation.
   * @param name Variable name (with or without $ prefix)
   * @param value The value to set
   * @return The existing value if the variable was already set (value left untouched), or null if it was absent
   * (value was set)
   */
  default Object setGlobalVariableIfAbsent(final String name, final Object value) {
    final Object existing = getGlobalVariable(name);
    if (existing != null)
      return existing;
    setGlobalVariable(name, value);
    return null;
  }

  /**
   * Atomically sets a global variable only if it is already set. Unlike calling
   * {@link #getGlobalVariable(String)} followed by {@link #setGlobalVariable(String, Object)}, this check-and-set
   * happens as one operation - the counterpart to {@link #setGlobalVariableIfAbsent(String, Object)} (e.g. Redis
   * {@code SET k v XX}).
   * <p>
   * <b>Not replicated in an HA cluster</b> - see {@link #setGlobalVariableIfAbsent(String, Object)}: the atomicity
   * this method gives is per-node only, and different nodes of an HA cluster keep independent copies of the
   * variable.
   * <p>
   * The default falls back to a non-atomic get-then-set for implementations (e.g. test doubles) that do not need
   * the atomicity guarantee; {@link LocalDatabase} overrides it with a genuinely atomic (per-node) implementation.
   * @param name Variable name (with or without $ prefix)
   * @param value The value to set
   * @return The previous value if the variable was set (value was replaced), or null if it was absent (value left
   * untouched)
   */
  default Object setGlobalVariableIfPresent(final String name, final Object value) {
    final Object existing = getGlobalVariable(name);
    if (existing == null)
      return null;
    setGlobalVariable(name, value);
    return existing;
  }

  /**
   * Atomically replaces a global variable with a value computed from its current one, the read-modify-write
   * counterpart of {@link #setGlobalVariableIfAbsent(String, Object)}'s check-and-set.
   * <p>
   * The read, the computation and the write happen as ONE operation, so two callers incrementing the same counter
   * on the same node cannot both read the same value and both write their own successor - which is exactly how a
   * Redis {@code INCR} built out of a get followed by a set loses updates under concurrency (issue #7776). A CAS
   * plus a retry loop would reach the same result; a single {@code compute} is preferred because it has no retry to
   * get wrong and no ABA window, at the cost of running {@code remapping} while the map's bin is held - which is
   * why {@code remapping} must be short, side-effect free, and must not touch this database's variables again.
   * <p>
   * {@code remapping} is called with the current value, or {@code null} when the variable is absent; returning
   * {@code null} removes it, exactly as {@link #setGlobalVariable(String, Object)} does. An exception thrown out of
   * it propagates to the caller and leaves the variable unchanged - which is what lets a caller reject a value it
   * cannot operate on (a Redis {@code INCR} of a non-numeric string) from inside the computation.
   * <p>
   * <b>Not replicated in an HA cluster</b> - see {@link #setGlobalVariableIfAbsent(String, Object)}: the atomicity
   * is per-node only.
   * <p>
   * The default falls back to a non-atomic get-compute-set for implementations (e.g. test doubles) that do not need
   * the atomicity guarantee; {@link LocalDatabase} overrides it with a genuinely atomic (per-node) implementation.
   *
   * @param name      Variable name (with or without $ prefix)
   * @param remapping computes the new value from the current one (which may be {@code null})
   *
   * @return the value {@code remapping} returned, i.e. the variable's new value
   */
  default Object computeGlobalVariable(final String name, final UnaryOperator<Object> remapping) {
    final Object updated = remapping.apply(getGlobalVariable(name));
    setGlobalVariable(name, updated);
    return updated;
  }

  /**
   * Gets all global variables as an unmodifiable map.
   * <p>
   * <b>Not replicated in an HA cluster</b> - see {@link #getGlobalVariable(String)}. Each entry is this node's
   * own local value, not a cluster-wide view.
   * @return Map of variable name to value
   */
  Map<String, Object> getGlobalVariables();

  /**
   * The map that holds the global variables, keyed by the exact names it holds, for a key space that is not SQL's: the Redis
   * wrapper stores its database-backed keys here (issue #10790). The accessors above speak SQL - they strip one leading
   * {@code $} and refuse the names SQL reserves ({@link SQLQueryEngine#RESERVED_VARIABLE_NAMES}) - so a
   * Redis key {@code $k} was the key {@code k} and a key {@code parent} could not be written at all. Through this map every key is
   * the client's own: what SQL can name as {@code $k} it still reads, and a name SQL reserves stays the context's
   * ({@link #getGlobalVariable} answers it absent).
   * <p>
   * A raw store: the caller owns its keys, nothing here validates them. Like every {@code ConcurrentHashMap} it refuses a
   * {@code null} key or value with a {@code NullPointerException}, so a removal is a {@code remove}, never a {@code put} of
   * {@code null} as {@link #setGlobalVariable} accepts.
   * <p>
   * Raw, but not open: a write through this map asks the permission and is held to the size limit of {@link GlobalVariableStore}
   * like one through the accessors above.
   * <p>
   * <b>Not replicated in an HA cluster</b> - see {@link #getGlobalVariable(String)}.
   */
  GlobalVariableStore getGlobalVariableStore();
}
