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
package com.arcadedb.database.async;

import com.arcadedb.database.Database;
import com.arcadedb.database.DocumentCallback;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.engine.ErrorRecordCallback;
import com.arcadedb.engine.WALFile;
import com.arcadedb.engine.timeseries.TimeSeriesRowSource;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

import java.util.Map;

/**
 * Asynchronous executor returned by {@link Database#async()}. Use this interface to execute operations against the database in asynchronous way and in parallel,
 * based on the configured executor threads. ArcadeDB will optimize the execution on the available cores.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 **/
@ExcludeFromJacocoGeneratedReport
public interface DatabaseAsyncExecutor {
  /**
   * Waits for the completion of all the pending tasks: the ones submitted before this call, and the ones those tasks
   * schedule in turn. Tasks other threads submit while it waits are not guaranteed to be waited for, so a steady producer
   * cannot keep it from returning, and neither can the tasks that producer's tasks schedule: this call returns after a bounded
   * number of passes whenever the tasks it answers for are a finite set, whatever any other thread submits meanwhile.
   * <p>
   * A task scheduled from the callbacks of {@link #onOk(OkCallback)} and {@link #onError(ErrorCallback)} counts as submitted by
   * another thread: those callbacks answer for a whole batch, not for one task.
   * <p>
   * When no other thread and no executor-wide callback submits work, the executor is idle by the time this returns:
   * {@link #isProcessing()} asked right after it answers {@code false}.
   * <p>
   * It cannot be called from one of the executor's own worker threads (a task, a record callback, the callbacks of
   * {@link #onOk(OkCallback)} and {@link #onError(ErrorCallback)}): the wait would be for a queue that only the calling
   * thread drains, so it is refused with a {@link NeedRetryException}.
   *
   * @throws NeedRetryException when called from one of the executor's own worker threads
   */
  void waitCompletion();

  /**
   * Waits for the completion of all the pending tasks, as {@link #waitCompletion()} does, and is refused from one of the
   * executor's own worker threads the same way: with a timeout the wait would always last the whole timeout and answer
   * {@code false}.
   *
   * @param timeout timeout in milliseconds
   *
   * @return true if returns before the timeout expires or any interruptions, otherwise false
   *
   * @throws NeedRetryException when called from one of the executor's own worker threads
   */
  boolean waitCompletion(long timeout);

  /**
   * Schedules the execution of a query as an idempotent (read only) command by specifying the language and an optional variable array of arguments.
   *
   * @param language The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query    The command to be interpreted in the specified language as a string
   * @param callback Callback to manage the query result
   * @param args     (optional) Arguments to pass to the command as a variable length array
   */
  void query(String language, String query, AsyncResultsetCallback callback, Object... args);

  /**
   * Schedules the execution of a query as an idempotent (read only) command by specifying the language and arguments in a map.
   *
   * @param language The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query    The command to be interpreted in the specified language as a string
   * @param callback Callback to manage the query result
   * @param args     Arguments to pass to the command as a map of name/values
   */
  void query(String language, String query, AsyncResultsetCallback callback, Map<String, Object> args);

  /**
   * Schedules the execution of a command by specifying the language and an optional variable array of arguments.
   * See {@link AsyncResultsetCallback} for what its {@code onComplete}/{@code onError} actually guarantee - in
   * particular, a command may be silently re-executed if a periodic batch commit needs to retry it, and
   * {@code onError} fires in addition to an {@code onComplete} already received only if every retry is
   * exhausted, never on a retry that succeeds.
   *
   * @param language The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query    The command to be interpreted in the specified language as a string
   * @param callback Callback to manage the command result
   * @param args     (optional) Arguments to pass to the command as a variable length array
   */
  void command(String language, String query, AsyncResultsetCallback callback, Object... args);

  /**
   * Schedules the execution of a command by specifying the language and arguments in a map.
   * See {@link AsyncResultsetCallback} for what its {@code onComplete}/{@code onError} actually guarantee - in
   * particular, a command may be silently re-executed if a periodic batch commit needs to retry it, and
   * {@code onError} fires in addition to an {@code onComplete} already received only if every retry is
   * exhausted, never on a retry that succeeds.
   *
   * @param language The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query    The command to be interpreted in the specified language as a string
   * @param callback Callback to manage the command result
   * @param args     Arguments to pass to the command as a map of name/values
   */
  void command(String language, String query, AsyncResultsetCallback callback, Map<String, Object> args);

  /**
   * Schedules the scan of the records contained in all the buckets defined by a type, looking for documents, vertices and edges. Each bucket is scanned by
   * the async worker that owns it and the workers run concurrently, so the callback can be invoked from several threads at the same time.
   * For each record found a call to #DocumentCallback.onRecord is invoked. If the callback returns false, the scan of the whole type is terminated (a record
   * another worker is delivering at that moment is still delivered), otherwise it continues to the next record.
   * <p>
   * If a bucket's own scan fails (I/O error, corruption - as opposed to a per-record error, which is instead routed
   * to {@code errorRecordCallback} in the overload below), every other bucket is still scanned to completion and the
   * failure is then rethrown from this call (wrapped in {@link com.arcadedb.exception.DatabaseOperationException} for
   * a {@code RuntimeException}, raw for an {@code Error}) rather than being silently swallowed (issue #6467).
   *
   * @param typeName    The name of the type
   * @param polymorphic true if the records of all the subtypes must be included, otherwise only the records strictly contained in the #typeName
   *                    will be scanned
   * @param callback    Callback to handle the loaded record document. Returns false to interrupt the scan operation, otherwise true to continue till the end
   */
  void scanType(String typeName, boolean polymorphic, DocumentCallback callback);

  /**
   * Schedules the scan of the records contained in all the buckets defined by a type, looking for documents, vertices and edges. Each bucket is scanned by
   * the async worker that owns it and the workers run concurrently, so the callback can be invoked from several threads at the same time.
   * For each record found a call to #DocumentCallback.onRecord is invoked. If the callback returns false, the scan of the whole type is terminated (a record
   * another worker is delivering at that moment is still delivered), otherwise it continues to the next record.
   * <p>
   * If a bucket's own scan fails (I/O error, corruption - as opposed to a per-record error, which is instead routed
   * to {@code errorRecordCallback}), every other bucket is still scanned to completion and the failure is then
   * rethrown from this call (wrapped in {@link com.arcadedb.exception.DatabaseOperationException} for a
   * {@code RuntimeException}, raw for an {@code Error}) rather than being silently swallowed (issue #6467).
   *
   * @param typeName            The name of the type
   * @param polymorphic         true if the records of all the subtypes must be included, otherwise only the records strictly contained in the #typeName
   *                            will be scanned
   * @param callback            Callback to handle the loaded record document. Returns false to interrupt the scan operation, otherwise true to continue till the end
   * @param errorRecordCallback Callback used in case of a per-record error during the scan
   */
  void scanType(String typeName, boolean polymorphic, DocumentCallback callback, ErrorRecordCallback errorRecordCallback);

  /**
   * Schedules the request to execute a lambda in the transaction scope. In case an exception is thrown inside the lambda method, the transaction is rolled back.
   *
   * @param txBlock Transaction lambda to execute
   */
  void transaction(Database.TransactionScope txBlock);

  /**
   * Schedules the request to execute a lambda in the transaction scope. In case an exception is thrown inside the lambda method, the transaction is rolled back.
   * The difference with the method {@link #transaction(Database.TransactionScope)} is that in case the NeedRetryException exception is thrown, the
   * * transaction is re-executed for a number of retries.
   *
   * @param txBlock Transaction lambda to execute
   * @param retries Number of retries in case the NeedRetryException exception is thrown
   */
  void transaction(Database.TransactionScope txBlock, int retries);

  /**
   * Schedules the request to execute a lambda in the transaction scope. In case an exception is thrown inside the lambda method, the transaction is rolled back.
   * The difference with the method {@link #transaction(Database.TransactionScope)} is that in case the NeedRetryException exception is thrown, the
   * transaction is re-executed for a number of retries.
   *
   * @param txBlock Transaction lambda to execute
   * @param retries Number of retries in case the NeedRetryException exception is thrown
   * @param ok      Callback executed in case the transaction is committed
   * @param error   Callback executed in case of error after the transaction is rolled back
   */
  void transaction(Database.TransactionScope txBlock, int retries, OkCallback ok, ErrorCallback error);

  /**
   * Schedules the request to execute a lambda in the transaction scope. In case an exception is thrown inside the lambda method, the transaction is rolled back.
   * The difference with the method {@link #transaction(Database.TransactionScope)} is that in case the NeedRetryException exception is thrown, the
   * transaction is re-executed for a number of retries. The slot parameter is useful to avoid concurrency in particular use cases.
   *
   * @param txBlock Transaction lambda to execute
   * @param retries Number of retries in case the NeedRetryException exception is thrown
   * @param ok      Callback executed in case the transaction is committed
   * @param error   Callback executed in case of error after the transaction is rolled back
   * @param slot    slot number to execute the transaction
   */
  void transaction(Database.TransactionScope txBlock, int retries, OkCallback ok, ErrorCallback error, int slot);

  /**
   * Schedules the request to create a record. If the record is created successfully, the callback @{@link NewRecordCallback} is executed.
   * <p>
   * The callback fires as soon as the create is applied to the worker's current batch transaction, which is not yet
   * durable: a later task in the same still-open batch can fail and roll the whole batch back, discarding this
   * record even though the callback already fired (issue #6470). Register {@link #onOk(OkCallback)} (or call
   * {@link #waitCompletion()}) for a signal that fires only once the batch has actually committed.
   * <p>
   * A create a {@code BeforeRecordCreateListener} vetoed is not an error and created nothing: neither the callback nor the error
   * callback fires for it, exactly as for an asynchronous delete a {@code BeforeRecordDeleteListener} vetoed (issue #9974).
   *
   * @param record            Record to create
   * @param newRecordCallback Callback invoked after the record has been applied to the current batch
   */
  void createRecord(MutableDocument record, NewRecordCallback newRecordCallback);

  /**
   * Schedules the request to create a record. If the record is created successfully, the callback @{@link NewRecordCallback} is executed.
   * <p>
   * See {@link #createRecord(MutableDocument, NewRecordCallback)} for when the callback fires relative to durability.
   *
   * @param record            Record to create
   * @param newRecordCallback Callback invoked after the record has been applied to the current batch
   * @param errorCallback     Callback invoked in case of error
   */
  void createRecord(MutableDocument record, NewRecordCallback newRecordCallback, final ErrorCallback errorCallback);

  /**
   * Schedules the request to create a record in a specific bucket. The bucket must be one defined in the schema to store the records of the current type.
   * If the record is created successfully, the callback @{@link NewRecordCallback} is executed.
   * <p>
   * See {@link #createRecord(MutableDocument, NewRecordCallback)} for when the callback fires relative to durability.
   *
   * @param record            Record to create
   * @param newRecordCallback Callback invoked after the record has been applied to the current batch
   */
  void createRecord(Record record, String bucketName, NewRecordCallback newRecordCallback);

  /**
   * Schedules the request to create a record in a specific bucket. The bucket must be one defined in the schema to store the records of the current type.
   * If the record is created successfully, the callback @{@link NewRecordCallback} is executed.
   * <p>
   * See {@link #createRecord(MutableDocument, NewRecordCallback)} for when the callback fires relative to durability.
   *
   * @param record            Record to create
   * @param newRecordCallback Callback invoked after the record has been applied to the current batch
   * @param errorCallback     Callback invoked in case of error
   */
  void createRecord(Record record, String bucketName, NewRecordCallback newRecordCallback, final ErrorCallback errorCallback);

  /**
   * Schedules the request to update a record. If the record is updated successfully, the callback @{@link UpdatedRecordCallback} is executed.
   * <p>
   * The callback fires as soon as the update is applied to the worker's current batch transaction, which is not yet
   * durable: a later task in the same still-open batch can fail and roll the whole batch back, undoing this update
   * even though the callback already fired (issue #6470). Register {@link #onOk(OkCallback)} (or call
   * {@link #waitCompletion()}) for a signal that fires only once the batch has actually committed.
   *
   * @param record               Record to update
   * @param updateRecordCallback Callback invoked after the record has been applied to the current batch
   */
  void updateRecord(MutableDocument record, UpdatedRecordCallback updateRecordCallback);

  /**
   * Schedules the request to update a record. If the record is updated successfully, the callback @{@link UpdatedRecordCallback} is executed.
   * <p>
   * See {@link #updateRecord(MutableDocument, UpdatedRecordCallback)} for when the callback fires relative to durability.
   *
   * @param record               Record to update
   * @param updateRecordCallback Callback invoked after the record has been applied to the current batch
   * @param errorCallback        Callback invoked in case of error
   */
  void updateRecord(MutableDocument record, UpdatedRecordCallback updateRecordCallback, final ErrorCallback errorCallback);

  /**
   * Schedules the request to delete a record. If the record is deleted successfully, the callback @{@link DeletedRecordCallback} is executed.
   * <p>
   * The callback fires as soon as the delete is applied to the worker's current batch transaction, which is not yet
   * durable: a later task in the same still-open batch can fail and roll the whole batch back, undoing this delete
   * even though the callback already fired (issue #6470). Register {@link #onOk(OkCallback)} (or call
   * {@link #waitCompletion()}) for a signal that fires only once the batch has actually committed.
   *
   * @param record               Record to delete
   * @param deleteRecordCallback Callback invoked after the record has been applied to the current batch
   */
  void deleteRecord(Record record, DeletedRecordCallback deleteRecordCallback);

  /**
   * Schedules the request to delete a record. If the record is deleted successfully, the callback @{@link DeletedRecordCallback} is executed.
   * <p>
   * See {@link #deleteRecord(Record, DeletedRecordCallback)} for when the callback fires relative to durability.
   *
   * @param record               Record to delete
   * @param deleteRecordCallback Callback invoked after the record has been applied to the current batch
   * @param errorCallback        Callback invoked in case of error
   */
  void deleteRecord(Record record, DeletedRecordCallback deleteRecordCallback, final ErrorCallback errorCallback);

  /**
   * Schedules the creation of an edge between two vertices. If the edge is created successfully, the callback @{@link NewEdgeCallback} is executed.
   * An edge that a {@code BeforeRecordCreateListener} vetoed is not an error and created nothing: neither the callback nor the error
   * callback fires for it, as for an asynchronous create of a vetoed record (issue #10085).
   *
   * @param sourceVertex         Source vertex instance
   * @param edgeType             Type of the edge to create. The type must be defined in the schema beforehand
   * @param destinationVertexRID Destination vertex id as @{@link RID}
   * @param light                True to create a light-weight edge. Using bidirectional edges is always the recommended setting, unless advanced
   *                             fine-tuning on performances
   * @param callback             Callback invoked when the edge is created
   * @param properties           Initial properties to set to the new edge as a variable argument array with key/value pairs
   */
  @Deprecated
  void newEdge(Vertex sourceVertex, String edgeType, RID destinationVertexRID, boolean light, NewEdgeCallback callback,
      Object... properties);

  @Deprecated
  void newEdge(Vertex sourceVertex, String edgeType, RID destinationVertexRID, boolean bidirectional, boolean light,
      NewEdgeCallback callback, Object... properties);

  /**
   * Schedules the request to creates a new edge between two vertices specifying the key/value pairs to lookup for both source and destination vertices. The direction of the edge is from source
   * to destination. This API is useful for bulk import of edges.
   * <p>
   * With {@code createVertexIfNotExist} true every call is serialized on ONE worker, whatever the parallel level: the lookup, the
   * creation of the missing vertices and the creation of the edge run in that worker's transaction, so a key named by several calls
   * gets one vertex. This holds among these calls only. A vertex of the same key created concurrently through any other API (the
   * synchronous one, {@code createRecord()}, a command) can still be created twice: only a UNIQUE index on the key protects from that.
   * The lookup happens after this method returned, so the key and value arrays and the properties must not be modified afterwards.
   * <p>
   * With {@code createVertexIfNotExist} false the keys are looked up on the calling thread, among the committed records and the ones of
   * its own transaction, and a missing vertex raises a {@code RecordNotFoundException} here.
   *
   * @param sourceVertexType          Source vertex type name
   * @param sourceVertexKeyName       Source vertex key
   * @param sourceVertexKeyValue      Source vertex value
   * @param destinationVertexType     Destination vertex type name
   * @param destinationVertexKeyName  Destination vertex key
   * @param destinationVertexKeyValue Source vertex value
   * @param createVertexIfNotExist    True to create vertices if the lookup did not find the vertices. This is valid for both source and destination vertices.
   *                                  In case the vertices are implicitly created, only the properties specified in keys and values will be set
   * @param edgeType                  Type of the edge to create. The type must be defined in the schema beforehand
   * @param bidirectional             True to create a bidirectional edge. Using bidirectional edges is always the recommended setting, unless advanced
   *                                  fine-tuning on performances
   * @param light                     True to create a light-weight edge. Using bidirectional edges is always the recommended setting, unless advanced
   *                                  fine-tuning on performances
   * @param callback                  Callback invoked when the edge is created
   * @param properties                Initial properties to set to the new edge as a variable argument array with key/value pairs
   *
   * @see DatabaseAsyncExecutor#newEdgeByKeys(String, String, Object, String, String, Object, boolean, String, boolean, boolean, NewEdgeCallback, Object...)
   * @see #newEdgeByKeys(String, String[], Object[], String, String[], Object[], boolean, String, boolean, boolean, NewEdgeCallback, Object...)
   */
  void newEdgeByKeys(String sourceVertexType, String sourceVertexKeyName, Object sourceVertexKeyValue, String destinationVertexType,
      String destinationVertexKeyName, Object destinationVertexKeyValue, boolean createVertexIfNotExist, String edgeType,
      boolean bidirectional, boolean light,
      NewEdgeCallback callback, Object... properties);

  /**
   * Schedules the request to creates a new edge between two vertices specifying the key/value pairs to lookup for both source and destination vertices. The direction of the edge is from source
   * to destination. This API is useful for bulk import of edges.
   * <p>
   * With {@code createVertexIfNotExist} true every call is serialized on one worker: see
   * {@link #newEdgeByKeys(String, String, Object, String, String, Object, boolean, String, boolean, boolean, NewEdgeCallback, Object...)}
   * for what that guarantees and what it does not.
   *
   * @param sourceVertexType           Source vertex type name
   * @param sourceVertexKeyNames       Source vertex keys
   * @param sourceVertexKeyValues      Source vertex values
   * @param destinationVertexType      Destination vertex type name
   * @param destinationVertexKeyNames  Destination vertex keys
   * @param destinationVertexKeyValues Source vertex values
   * @param createVertexIfNotExist     True to create vertices if the lookup did not find the vertices. This is valid for both source and destination vertices.
   *                                   In case the vertices are implicitly created, only the properties specified in keys and values will be set
   * @param edgeType                   Type of the edge to create. The type must be defined in the schema beforehand
   * @param bidirectional              True to create a bidirectional edge. Using bidirectional edges is always the recommended setting, unless advanced
   *                                   fine-tuning on performances
   * @param light                      True to create a light-weight edge. Using bidirectional edges is always the recommended setting, unless advanced
   *                                   fine-tuning on performances
   * @param callback                   Callback invoked when the edge is created
   * @param properties                 Initial properties to set to the new edge as a variable argument array with key/value pairs
   *
   * @see DatabaseAsyncExecutor#newEdgeByKeys(String, String, Object, String, String, Object, boolean, String, boolean, boolean, NewEdgeCallback, Object...)
   * @see #newEdgeByKeys(String, String[], Object[], String, String[], Object[], boolean, String, boolean, boolean, NewEdgeCallback, Object...)
   */
  void newEdgeByKeys(String sourceVertexType, String[] sourceVertexKeyNames, Object[] sourceVertexKeyValues,
      String destinationVertexType,
      String[] destinationVertexKeyNames, Object[] destinationVertexKeyValues, boolean createVertexIfNotExist, String edgeType,
      boolean bidirectional,
      boolean light, NewEdgeCallback callback, Object... properties);

  /**
   * Schedules the asynchronous append of time-series samples. The samples are routed to shards in a round-robin
   * fashion, with each shard pinned to a dedicated async slot for zero-contention parallel ingestion.
   *
   * <p>
   * The values are converted and held to the type's column constraints (MANDATORY, NOTNULL, MIN, MAX, REGEXP) <b>before this
   * method returns</b>, on the calling thread, by the same code the SQL {@code INSERT}, the line protocol and the other ingestion
   * surfaces use (issue #10381): a value a column cannot store, or a constraint refuses, is raised to the caller and nothing of the
   * batch is appended. The arrays are copied, so the caller may refill them at once.
   *
   * @param typeName     The name of the TimeSeries type
   * @param timestamps   Array of timestamps for each sample
   * @param columnValues One array per column (tags + fields), each with the same length as timestamps
   *
   * @throws IllegalArgumentException when the arrays do not have the shape of the type
   * @throws ValidationException when a sample is refused, naming every reason
   */
  void appendSamples(String typeName, long[] timestamps, Object[]... columnValues);

  /**
   * Schedules the asynchronous append of time-series samples read from a primitive row source, so a caller
   * holding primitive data never boxes a value on the way in (issue #5474). Routing and slot affinity are the
   * same as {@link #appendSamples(String, long[], Object[][])}.
   * <p>
   * Unlike the boxed form, the source is <b>not</b> copied: it is read by the async worker when the task runs,
   * so the caller must not mutate or refill it before then. Submit a freshly filled
   * {@link com.arcadedb.engine.timeseries.TimeSeriesBatch} per call, which is what makes this path allocate
   * nothing per sample.
   * <p>
   * A source is not converted - its numeric and boolean cells are the ones the typed setters wrote - but it is held, <b>before this
   * method returns</b>, to what its columns can store and to the constraints the type declares: a TAG or STRING text over the
   * {@link com.arcadedb.engine.timeseries.TimeSeriesBucket#MAX_STRING_BYTES} UTF-8 bytes a row can hold (issue #10487, which failed
   * inside the worker with the whole batch) and the constraints MANDATORY, NOTNULL, MIN, MAX and REGEXP (issue #10381). A type with
   * no text column and no constraint pays no read of the source. A refused row refuses the whole source: nothing is appended.
   *
   * @param typeName The name of the TimeSeries type
   * @param source   The samples to append, owned by the executor until the task has run
   *
   * @throws ValidationException when a row is refused, naming every reason
   */
  void appendSamples(String typeName, TimeSeriesRowSource source);

  /**
   * Forces the shutdown of the asynchronous threads.
   */
  void kill();

  /**
   * Returns the number of executor threads for asynchronous operations.
   *
   * @return the number of executor threads for asynchronous operations
   */
  int getParallelLevel();

  /**
   * Changes the number of executor threads for asynchronous operations. It is recommended to keep this number equals or lower than the actual cores available
   * on the server.
   * <p>
   * Safe to call while other callers have asynchronous work in flight on the same database (issue #6526): growing
   * only adds workers, and shrinking lets the workers it retires finish the tasks already queued on them - within a
   * bounded wait this call makes on the caller's behalf - rather than force-exiting them. Nothing already submitted
   * is dropped, and no unrelated producer is told the executor has shut down.
   *
   * @param parallelLevel Number of executor threads
   */
  void setParallelLevel(int parallelLevel);

  /**
   * Returns the current settings for backpressure in terms of percentage from 0 (disabled) to 100 of how much the queue is full to activate backpressure.
   * The default setting is 0 (disabled).
   *
   * @return A value from 0 to 100. 0 means backpressure disabled
   */
  int getBackPressure();

  /**
   * Sets when the threshold when the backpressure is used. The percentage is how much the asynchronous queue is full before the backpressure kicks in. When the
   * backpressure is active, the request to enqueue asynchronous operations is delayed exponentially with the amount of free slots in the queue. The default
   * setting is 0 (disabled).
   *
   * @param percentage Value from 0 (disabled) to 100 of how much the queue is full to activate backpressure
   */
  void setBackPressure(int percentage);

  /**
   * Gets the current batch size in terms of number of operations.
   *
   * @return The batch size in terms of number of operations
   *
   * @see #setCommitEvery(int)
   */
  int getCommitEvery();

  /**
   * Sets the amount of operations contained in a batch to be automatically committed when the batch is full. The default value is defined in
   * {@link com.arcadedb.GlobalConfiguration#ASYNC_TX_BATCH_SIZE}. A size below 1 is refused: a batch is always committed, at the latest when
   * the worker is told to complete or to close. A worker that has had nothing to run for half a second commits the batch it holds open
   * whatever its size, so the last operations of a load do not wait for the next one (issue #14681).
   *
   * @param commitEvery Number of operations in a batch
   *
   * @throws IllegalArgumentException if {@code commitEvery} is below 1
   *
   * @see #getCommitEvery()
   */
  void setCommitEvery(int commitEvery);

  /**
   * Returns the current settings if the WAL (Write Ahead Log - Transaction Journal) is active for asynchronous operations.
   *
   * @return true if active, otherwise false
   */
  boolean isTransactionUseWAL();

  /**
   * Changes the setting on using the WAL (Write Ahead Log - Transaction Journal) for asynchronous operations. The default setting is true = WAL enabled.
   * Disabling the WAL is not recommended for online operations, but it can be used for the initial load/import of the database.
   *
   * @param transactionUseWAL true to enable WAL for asynchronous operations, otherwise false
   */
  void setTransactionUseWAL(boolean transactionUseWAL);

  /**
   * Returns the current settings for asynchronous transaction sync
   *
   * @return NO (no flush), YES_NOMETADATA (flush only data, no metadata), YES_FULL (full flush)
   */
  WALFile.FlushType getTransactionSync();

  /**
   * Sets the WAL (Write Ahead Log - Transaction Journal) flush strategy for asynchronous operations.
   *
   * @param transactionSync The new value contained in the enum: `NO` (no flush), `YES_NOMETADATA` (flush only data, no metadata), `YES_FULL` (full flush)
   *
   * @see Database#setWALFlush(WALFile.FlushType)
   */
  void setTransactionSync(WALFile.FlushType transactionSync);

  /**
   * Defines a global callback invoked at every point a worker's shared batch transaction can commit: the periodic
   * {@link #setCommitEvery(int)} boundary, when a durability setting
   * ({@link #setTransactionUseWAL(boolean)}/{@link #setTransactionSync(WALFile.FlushType)}) changes mid-batch, when a
   * worker has had nothing to run for half a second (issue #14681), and
   * the barrier {@link #waitCompletion()}/{@link #waitCompletion(long)} relies on. A worker also invokes it
   * unconditionally on shutdown, even when it had nothing left to commit, so a shutdown firing is not on its own
   * proof that a write became durable at that moment.
   * <p>
   * This is the durability signal for {@link #createRecord}/{@link #updateRecord}/{@link #deleteRecord}: their own
   * per-record callback (e.g. {@link NewRecordCallback}) fires as soon as the write is applied to the worker's
   * current batch, which is not necessarily durable yet - a later task in the same still-open batch can fail and
   * roll the whole batch back, undoing an op whose callback already fired (issue #6470). This callback, by contrast,
   * fires only once that batch has actually committed. A caller that must know a specific write is durable, rather
   * than merely applied, should register this callback (or call {@link #waitCompletion()}) rather than rely on
   * timing alone.
   * <p>
   * "Committed" here means WAL-durable and replay-safe on the next open, which is all a commit guarantees under the
   * default {@link #setTransactionSync(WALFile.FlushType)} setting of {@code NO} - no {@code fsync} happens at that
   * point, so the write can still be lost to a power loss or OS crash (though not to a JVM crash or restart) unless
   * {@code setTransactionSync(YES_NOMETADATA)}/{@code YES_FULL} is configured. A caller that needs the stronger,
   * disk-durability guarantee must opt into that setting explicitly; this callback's timing does not change with it.
   * <p>
   * Since each worker crosses its own {@link #setCommitEvery(int)} boundary independently, this callback can now be
   * invoked far more often, and concurrently from multiple worker threads, than when it fired only at shutdown and
   * from {@link #waitCompletion()}. The registered {@link OkCallback} must be thread-safe, and is invoked
   * synchronously on the committing worker's own thread at every one of those boundaries - a slow or blocking
   * callback directly throttles that worker's batch throughput, so keep it cheap.
   * <p>
   * A task this callback schedules is not waited for by a {@link #waitCompletion()} already in progress, see there.
   *
   * @param callback Callback invoked every time this executor's shared batch transaction commits; must be
   *                 thread-safe and cheap, since it runs synchronously on the committing worker's thread
   */
  void onOk(OkCallback callback);

  /**
   * Defines a global callback to handle all the errors from asynchronous operations. A task this callback schedules is not
   * waited for by a {@link #waitCompletion()} already in progress, see there.
   *
   * @param callback Callback invoked when an asynchronous operation fails
   */
  void onError(ErrorCallback callback);

  void onOk();

  void onError(Throwable e);

  /**
   * Returns true if there is any asynchronous tasks executing or scheduled.
   * <p>
   * A point-in-time answer, while other threads may be submitting: a task a worker is taking off its queue at that very
   * instant can be missed. It is {@code false} right after {@link #waitCompletion()} returns when nothing else submits work,
   * and it says nothing about durability: {@code false} means the tasks have run, not that their batch has committed.
   */
  boolean isProcessing();

  /**
   * Returns the number of asynchronous threads.
   */
  int getThreadCount();
}
