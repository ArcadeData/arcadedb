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
import com.arcadedb.database.async.DatabaseAsyncExecutor;
import com.arcadedb.database.async.NewEdgeCallback;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.ErrorRecordCallback;
import com.arcadedb.engine.WALFile;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.select.Select;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

import java.util.Map;
import java.util.concurrent.Callable;

@ExcludeFromJacocoGeneratedReport
public interface Database extends BasicDatabase {
  /**
   * Transaction isolation levels. ArcadeDB implements isolation with page-level MVCC (optimistic locking on the
   * page version): only WRITE-WRITE conflicts on the same page are detected, surfacing at commit as a retryable
   * {@link com.arcadedb.exception.ConcurrentModificationException}. There is NO read-set validation at commit, so
   * under BOTH levels write skew and phantom reads are possible (see {@code TransactionIsolationContractTest},
   * which pins this contract).
   * <ul>
   * <li>{@code READ_COMMITTED} (default): every read fetches the most recently committed version of the page. A
   * reader can observe pages published by transactions that committed after this one began, and a concurrent
   * multi-page commit being published may be observed partially (some of its pages already visible, others not
   * yet).</li>
   * <li>{@code REPEATABLE_READ}: pages read by the transaction are cached in the transaction context and re-read
   * from there, giving repeatable reads at the page level. The cache is unbounded: a transaction that scans a
   * large portion of the database retains every visited page in RAM until commit or rollback. The record counter of
   * a bucket behind {@code count(*)} and {@code countType()} is read the same way: the first count of a bucket in the
   * transaction is kept, plus the transaction's own changes, so a count repeats too.</li>
   * </ul>
   * NEITHER LEVEL IS A SNAPSHOT (issue #10712). A page is pinned when it is first read, not when the transaction
   * begins, so a scan of a type, which reads its pages one after the other, can see some pages of a concurrent
   * multi-page commit and not the others at both levels: a type that only ever holds whole commits of N records can
   * be scanned at a count that is not a multiple of N. A count and a scan of the same type pin at different moments
   * and can disagree inside one {@code REPEATABLE_READ} transaction. A reader that needs one committed state of a
   * whole type has to exclude the writers for the duration of the read ({@code LOCK TYPE}).
   */
  enum TRANSACTION_ISOLATION_LEVEL {
    READ_COMMITTED, REPEATABLE_READ
  }

  enum READ_CONSISTENCY {
    EVENTUAL, READ_YOUR_WRITES, LINEARIZABLE
  }

  ContextConfiguration getConfiguration();

  ComponentFile.MODE getMode();

  DatabaseAsyncExecutor async();

  /**
   * Return the current username if the database supports security. If used embedded, ArcadeDB does not provide a
   * security model. If you want to use database
   * security, use ArcadeDB server.
   */
  String getCurrentUserName();

  Select select();

  /**
   * Returns a new {@link GraphBatch.Builder} for high-performance batch graph operations.
   * Configure batch size, edge list sizes, WAL, and other options, then call
   * {@link GraphBatch.Builder#build()} to create the {@link GraphBatch} instance.
   *
   * @return A new builder for configuring and creating a {@link GraphBatch} instance
   */
  GraphBatch.Builder batch();

  /**
   * Executes a command by specifying the language and arguments in a map.
   *
   * @param language      The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql",
   *                      "mongo", etc.)
   * @param query         The command to be interpreted in the specified language as a string
   * @param configuration Configuration to use. When executed from a server, the server configuration is used. If
   *                      null, an empty configuration will be used
   * @param args          Arguments to pass to the command as a map of name/values.
   * @return The {@link ResultSet} object containing the result of the operation if succeeded, otherwise a runtime
   * exception is thrown
   */
  ResultSet command(String language, String query, ContextConfiguration configuration, Map<String, Object> args);

  @Deprecated
  ResultSet execute(String language, String script, Map<String, Object> args);

  /**
   * Returns true if a transaction is started automatically for all non-idempotent operation in the database.
   */
  boolean isAutoTransaction();

  void setAutoTransaction(boolean autoTransaction);

  /**
   * Rolls back all the nested transactions if any.
   */
  void rollbackAllNested();

  /**
   * Scans the records contained in all the buckets defined by a type. This operation scans in sequence each bucket
   * looking for documents, vertices and edges.
   * For each record found a call to #DocumentCallback.onRecord is invoked. If the callback returns false, the scan
   * is terminated, otherwise it continues to
   * the next record.
   *
   * A record the running transaction has updated is handed over as that transaction holds it, the same instance its commit writes:
   * a change made to it, or a {@code reload()}, acts on the pending update.
   *
   * @param typeName    The name of the type
   * @param polymorphic true if the records of all the subtypes must be included, otherwise only the records strictly
   *                   contained in the #typeName
   *                    will be scanned
   * @param callback    Callback to handle the loaded record document. Returns false to interrupt the scan operation,
   *                   otherwise true to continue till the end
   */
  void scanType(String typeName, boolean polymorphic, DocumentCallback callback);

  /**
   * Scans the records contained in all the buckets defined by a type. This operation scans in sequence each bucket
   * looking for documents, vertices and edges.
   * For each record found a call to #DocumentCallback.onRecord is invoked. If the callback returns false, the scan
   * is terminated, otherwise it continues to
   * the next record.
   *
   * A record the running transaction has updated is handed over as that transaction holds it, the same instance its commit writes:
   * a change made to it, or a {@code reload()}, acts on the pending update.
   *
   * @param typeName            The name of the type
   * @param polymorphic         true if the records of all the subtypes must be included, otherwise only the records
   *                            strictly contained in the #typeName
   *                            will be scanned
   * @param callback            Callback to handle the loaded record document. Returns false to interrupt the scan
   *                            operation, otherwise true to continue till the end
   * @param errorRecordCallback Callback used in case of error during the scan
   */
  void scanType(String typeName, boolean polymorphic, DocumentCallback callback,
                ErrorRecordCallback errorRecordCallback);

  /**
   * Scans the records contained in the specified bucket. This operation scans in sequence each bucket.
   * For each record found a call to #RecordCallback.onRecord is invoked. If the callback returns false, the scan is
   * terminated, otherwise it continues to
   * the next record.
   *
   * A record the running transaction has updated is handed over as that transaction holds it, the same instance its commit writes:
   * a change made to it, or a {@code reload()}, acts on the pending update.
   *
   * @param bucketName The name of the bucket
   * @param callback   Callback to handle the loaded record document. Returns false to interrupt the scan operation,
   *                   otherwise true to continue till the end
   */
  void scanBucket(String bucketName, RecordCallback callback);

  /**
   * Scans the records contained in the specified bucket. This operation scans in sequence each bucket.
   * For each record found a call to #RecordCallback.onRecord is invoked. If the callback returns false, the scan is
   * terminated, otherwise it continues to
   * the next record.
   *
   * A record the running transaction has updated is handed over as that transaction holds it, the same instance its commit writes:
   * a change made to it, or a {@code reload()}, acts on the pending update.
   *
   * @param bucketName          The name of the bucket
   * @param callback            Callback to handle the loaded record document. Returns false to interrupt the scan
   *                            operation, otherwise true to continue till the end
   * @param errorRecordCallback Callback used in case of error during the scan
   */
  void scanBucket(String bucketName, RecordCallback callback, ErrorRecordCallback errorRecordCallback);

  /**
   * Looks up for records of a specific type by a key and value. This operation requires an index to be created
   * against the property used in the key.
   *
   * @param type     Type name
   * @param keyName  Name of the property defined in the index to use
   * @param keyValue Value to look for in the index
   * @return A cursor containing the records found if any
   * @throws IllegalArgumentException If an index is not defined on the `type.keyName` property, or it is still being built
   * @throws IndexException If a concurrent DDL dropped or rebuilt the index while it was read: the lookup is
   *                         answered whole or not at all, never short (issue #9811). Read again
   */
  IndexCursor lookupByKey(String type, String keyName, Object keyValue);

  /**
   * Looks up for records of a specific type by a set of keys and values. This operation requires an index to be
   * created against the properties used in the key.
   *
   * @param type      Type name
   * @param keyNames  Names of the property defined in the index to use
   * @param keyValues Values to look for in the index
   * @return A cursor containing the records found if any
   * @throws IllegalArgumentException If an index is not defined on the `type.keyNames` property, or it is still being built
   * @throws IndexException If a concurrent DDL dropped or rebuilt the index while it was read: the lookup is
   *                         answered whole or not at all, never short (issue #9811). Read again
   */
  IndexCursor lookupByKey(String type, String[] keyNames, Object[] keyValues);

  /**
   * Creates a new edge between two vertices specifying the key/value pairs to lookup for both source and destination
   * vertices. The direction of the edge is from source
   * to destination. This API is useful for bulk import of edges.
   *
   * @param sourceVertexType           Source vertex type name
   * @param sourceVertexKeyNames       Source vertex keys
   * @param sourceVertexKeyValues      Source vertex values
   * @param destinationVertexType      Destination vertex type name
   * @param destinationVertexKeyNames  Destination vertex keys
   * @param destinationVertexKeyValues Source vertex values
   * @param createVertexIfNotExist     True to create vertices if the lookup did not find the vertices. This is valid
   *                                  for both source and destination vertices.
   *                                   In case the vertices are implicitly created, only the properties specified in
   *                                   keys and values will be set
   * @param edgeType                   Type of the edge to create. The type must be defined in the schema beforehand
   * @param bidirectional              True to create a bidirectional edge. Using bidirectional edges is always the
   *                                   recommended setting, unless advanced
   *                                   fine-tuning on performances
   * @param properties                 Initial properties to set to the new edge as a variable argument array with
   *                                   key/value pairs
   * @return The new edge. The edge is already persistent in the current transaction.
   * @see DatabaseAsyncExecutor#newEdgeByKeys(String, String, Object, String, String, Object, boolean, String, boolean, boolean, NewEdgeCallback, Object...)
   * @see #newEdgeByKeys(Vertex, String, String[], Object[], boolean, String, boolean, Object...)
   */
  Edge newEdgeByKeys(String sourceVertexType, String[] sourceVertexKeyNames, Object[] sourceVertexKeyValues,
                     String destinationVertexType, String[] destinationVertexKeyNames,
                     Object[] destinationVertexKeyValues,
                     boolean createVertexIfNotExist, String edgeType, boolean bidirectional, Object... properties);

  /**
   * Creates a new edge between two vertices specifying the source vertex instance and the key/value pairs to lookup
   * for the destination vertices. The direction
   * of the edge is from source to destination. This API is useful for bulk import of edges.
   *
   * @param sourceVertex               Source vertex instance
   * @param destinationVertexType      Destination vertex type name
   * @param destinationVertexKeyNames  Destination vertex keys
   * @param destinationVertexKeyValues Source vertex values
   * @param createVertexIfNotExist     True to create the destination vertex if the lookup did not find the
   *                                   destination vertex.
   *                                   In case the destination vertex is implicitly created, only the properties
   *                                   specified in keys and values will be set
   * @param edgeType                   Type of the edge to create. The type must be defined in the schema beforehand
   * @param bidirectional              True to create a bidirectional edge. Using bidirectional edges is always the
   *                                   recommended setting, unless advanced
   *                                   fine-tuning on performances
   * @param properties                 Initial properties to set to the new edge as a variable argument array with
   *                                   key/value pairs
   * @return The new edge. The edge is already persistent in the current transaction.
   * @see DatabaseAsyncExecutor#newEdgeByKeys(String, String, Object, String, String, Object, boolean, String, boolean, boolean, NewEdgeCallback, Object...)
   * @see #newEdgeByKeys(String, String[], Object[], String, String[], Object[], boolean, String, boolean, Object...)
   */
  Edge newEdgeByKeys(Vertex sourceVertex, String destinationVertexType, String[] destinationVertexKeyNames,
                     Object[] destinationVertexKeyValues, boolean createVertexIfNotExist, String edgeType,
                     boolean bidirectional,
                     Object... properties);

  /**
   * Returns the query engine by language name.
   *
   * @param language Language name
   * @return Query engine implementation if available, otherwise null
   */
  QueryEngine getQueryEngine(String language);

  /**
   * Returns the database schema.
   */
  Schema getSchema();

  /**
   * Returns the record events listeners interface to manage listeners.
   */
  RecordEvents getEvents();

  /**
   * Executes an operation in database read (shared) lock.
   */
  <RET> RET executeInReadLock(Callable<RET> callable);

  /**
   * Executes an operation in database write (exclusive) lock.
   */
  <RET> RET executeInWriteLock(Callable<RET> callable);

  /**
   * If enabled, writes the writes to the database are immediately available in queries and lookup.
   *
   * @return true if "ready your write" setting is enabled, otherwise false.
   */
  boolean isReadYourWrites();

  /**
   * Tells to the database writes must be immediately available for following reads and lookup. Disable this setting
   * to speedup massive insertion workloads.
   *
   * @param value set to true to enable the "ready your write" setting, otherwise false.
   * @return Current Database instance to execute setter methods in chain.
   */
  Database setReadYourWrites(boolean value);

  /**
   * Sets the transaction isolation level between the available ones, see {@link TRANSACTION_ISOLATION_LEVEL}:
   * <ul>
   *   <li><b>READ_COMMITTED</b></li>
   *   <li><b>REPEATABLE_READ</b></li>
   * </ul>
   *
   * @param level The isolation level
   * @return Current Database instance to execute setter methods in chain.
   */
  Database setTransactionIsolationLevel(TRANSACTION_ISOLATION_LEVEL level);

  /**
   * returns the transaction isolation level between the available ones, see {@link TRANSACTION_ISOLATION_LEVEL}:
   * <ul>
   *   <li><b>READ_COMMITTED</b></li>
   *   <li><b>REPEATABLE_READ</b></li>
   * </ul>
   *
   * @return Current isolation level.
   */

  TRANSACTION_ISOLATION_LEVEL getTransactionIsolationLevel();

  /**
   * Changes the settings about using the WAL (Write Ahead Log - Transaction Journal) for transactions. By default,
   * the WAL is enabled and preserve the database
   * in case of crash. Disabling the WAL is not recommended unless initial importing of the database or bulk loading.
   * <p>
   * The setting is database-wide: it applies to the transactions of every thread, like
   * {@link #setReadYourWrites(boolean)}. A thread that needs a setting of its own, e.g. a bulk loader running beside
   * other writers, sets it on its transaction instead ({@code getTransaction().setUseWAL()} on the embedded database),
   * which wins over this one for that thread until changed. Until this is called, the {@code arcadedb.txWAL}
   * configuration applies.
   *
   * @param useWAL true to use the WAL, otherwise false
   * @return Current Database instance to execute setter methods in chain.
   */
  Database setUseWAL(boolean useWAL);

  /**
   * Sets the WAL (Write Ahead Log - Transaction Journal) flush strategy.
   * <p>
   * The setting is database-wide: it applies to the transactions of every thread, like
   * {@link #setReadYourWrites(boolean)}. A thread that needs a strategy of its own sets it on its transaction instead
   * ({@code getTransaction().setWALFlush()} on the embedded database), which wins over this one for that thread until
   * changed. Until this is called, the {@code arcadedb.txWalFlush} configuration applies.
   *
   * @param flush The new value contained in the enum: `NO` (no flush), `YES_NOMETADATA` (flush only data, no
   *              metadata), `YES_FULL` (full flush)
   * @return Current Database instance to execute setter methods in chain.
   * @see DatabaseAsyncExecutor#setTransactionSync(WALFile.FlushType)
   */
  Database setWALFlush(WALFile.FlushType flush);

  /**
   * Returns the asynchronous flush setting. If enabled, modified pages in transactions are flushed to disk by using
   * an asynchronous thread. This is the default
   * behaviour. While the WAL (Write Ahead Log - Transaction Journal) is always written synchronously to avoid data
   * loss in case of crash, the actual data pages
   * write can be deferred because the updated information to save is contained also in the WAL and will be restored
   * in case of crash.
   *
   * @return true if asynchronous flush setting is enabled, otherwise false
   * @see #setAsyncFlush(boolean)
   */
  boolean isAsyncFlush();

  /**
   * Changes the default asynchronous flush setting. If enabled, modified pages in transactions are flushed to disk
   * by using an asynchronous thread. This is the default
   * behaviour. While the WAL (Write Ahead Log - Transaction Journal) is always written synchronously to avoid data
   * loss in case of crash, the actual data pages
   * write can be deferred because the updated information to save is contained also in the WAL and will be restored
   * in case of crash.
   * <p>
   * The setting is database-wide: it applies to the transactions of every thread. A thread that needs a setting of its
   * own sets it on its transaction instead ({@code getTransaction().setAsyncFlush()} on the embedded database), which
   * wins over this one for that thread until changed.
   *
   * @return Current Database instance to execute setter methods in chain.
   * @see #isAsyncFlush()
   */
  Database setAsyncFlush(boolean value);

  /**
   * Sets data encryption to be used by the database.<br>
   * THIS MUST BE DONE BEFORE WRITING ANY DATA TO THE DATABASE.
   *
   * @param encryption implementation of DataEncryption
   * @see DefaultDataEncryption
   */
  void setDataEncryption(DataEncryption encryption);
}
