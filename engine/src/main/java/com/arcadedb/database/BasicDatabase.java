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
import com.arcadedb.database.async.ErrorCallback;
import com.arcadedb.database.async.OkCallback;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;

import java.util.Iterator;
import java.util.Map;

@ExcludeFromJacocoGeneratedReport
public interface BasicDatabase extends AutoCloseable {
  String getName();

  String getDatabasePath();

  /**
   * Returns the total size of the database in bytes, including all database files
   * (data files, indexes, transaction logs, metadata, etc.).
   *
   * @return The total size in bytes of all files in the database directory
   */
  long getSize();

  boolean isOpen();

  /**
   * Returns true if the database is fenced after a commit failed past its WAL point of no return (#5053).
   * A fenced database refuses every further operation until it is closed and reopened to run recovery.
   */
  default boolean isFencedForRecovery() {
    return false;
  }

  Schema getSchema();

  @Override
  void close();

  void drop();

  /**
   * Creates a new document of type typeName. The type must be defined beforehand in the schema. The returned document only lives in memory until the method
   * {@link MutableDocument#save()} is executed.
   *
   * @param typeName Type name defined in the schema
   *
   * @return The new document as a MutableDocument object.
   */
  MutableDocument newDocument(String typeName);

  /**
   * Creates a new vertex of type typeName. The type must be defined beforehand in the schema. The returned vertex only lives in memory until the method
   * {@link MutableVertex#save()} is executed.
   *
   * @param typeName Type name defined in the schema
   *
   * @return The new vertex as a MutableVertex object.
   */
  MutableVertex newVertex(String typeName);

  /**
   * Returns true if there is a transaction active. A transaction is active if it is in the following states: `{BEGUN, COMMIT_1ST_PHASE, COMMIT_2ND_PHASE}`.
   */
  boolean isTransactionActive();

  /**
   * Returns the amount of nested transactions. 1 means no nested transactions.
   */
  int getNestedTransactions();

  TransactionExplicitLock acquireLock();

  /**
   * Executes a lambda in the transaction scope, joining the transaction of the caller when there is one: the block then runs in it, sees
   * its changes, and is not committed or rolled back here (an exception is propagated and the caller decides, issue #10135). With no
   * active transaction a new one is begun, committed when the block returns and rolled back when it throws; a {@link NeedRetryException}
   * re-executes the block in a new transaction for the number of retries of the {@code TX_RETRIES} setting. The retries stop early when a failure repeats (a duplicated key is retried once, a refusal that holds on this node not at all), and a block that already committed part of its work is not re-run: the conflict is then raised as not replayable. To run the block in a
   * transaction of its own, isolated from the caller's one, use {@link #transaction(TransactionScope, boolean)} with {@code false}.
   *
   * @param txBlock Transaction lambda to execute
   */
  void transaction(TransactionScope txBlock);

  /**
   * Executes a lambda in the transaction scope. If {@code joinCurrentTx} is true and there is an active transaction, the block joins it
   * (see {@link #transaction(TransactionScope)}). Otherwise the current transaction, if any, is temporarily parked and a new
   * sub-transaction is begun: it does not see the content of the parked one, is committed when the block returns and rolled back when it
   * throws, and the parked one becomes active again afterwards. On a remote database a session holds one server-side transaction, so a call with a transaction active and {@code false}
   * does not begin the sub-transaction: it throws a {@link TransactionException}, as {@link #begin()} does.
   *
   * @param txBlock       Transaction lambda to execute
   * @param joinCurrentTx if true and a transaction is active, joins it; otherwise always creates a new one. A joined transaction
   *                      belongs to the caller: if the block throws, it is left active and the exception is propagated, so
   *                      the caller decides whether to roll it back (issue #10135)
   *
   * @return true if a new transaction has been created or false if an existent transaction has been joined
   */
  boolean transaction(TransactionScope txBlock, boolean joinCurrentTx);

  /**
   * Executes a lambda in the transaction scope, as {@link #transaction(TransactionScope, boolean)} does: with {@code joinCurrentTx} true
   * and a transaction active the block joins it, otherwise the current transaction, if any, is parked and a new sub-transaction is begun.
   * The difference is that in case the NeedRetryException exception is thrown, the transaction this call began is re-executed for a
   * number of retries (a joined transaction is not retried here: its owner retries the whole unit). The retries stop early when a failure repeats (a duplicated key is retried once, a refusal that holds on this node not at all), and a block that already committed part of its work is not re-run: the conflict is then raised as not replayable.
   *
   * @param txBlock       Transaction lambda to execute
   * @param joinCurrentTx if true and a transaction is active joins it, otherwise always creates a new one
   * @param retries       number of retries in case the NeedRetryException exception is thrown
   *
   * @return true if a new transaction has been created or false if an existent transaction has been joined
   */
  boolean transaction(TransactionScope txBlock, boolean joinCurrentTx, int retries);

  /**
   * Executes a lambda in the transaction scope, as {@link #transaction(TransactionScope, boolean, int)} does: with {@code joinCurrentTx} true
   * and a transaction active the block joins it, otherwise the current transaction, if any, is parked and a new sub-transaction is begun.
   * In case the NeedRetryException exception is thrown, the transaction this call began is re-executed for a number of attempts. The retries stop early when a failure repeats (a duplicated key is retried once, a refusal that holds on this node not at all), and a block that already committed part of its work is not re-run: the conflict is then raised as not replayable.
   *
   * @param txBlock       Transaction lambda to execute
   * @param joinCurrentTx if true and a transaction is active joins it, otherwise always creates a new one
   * @param attempts      number of attempts in case the NeedRetryException exception is thrown
   * @param ok            callback invoked if the transaction completes the commit
   * @param error         callback invoked, after the rollback, once for each attempt that fails to complete the commit (also for an attempt that is retried)
   *
   * @return true if a new transaction has been created or false if an existent transaction has been joined
   */
  boolean transaction(TransactionScope txBlock, boolean joinCurrentTx, int attempts, final OkCallback ok,
      final ErrorCallback error);

  /**
   * Begins a new transaction. If a transaction is already begun, the current transaction is parked and a new sub-transaction is begun. The new sub-transaction
   * does not access to the content of the previous transaction. Sub transactions are totally isolated.
   * <p>
   * Sub-transactions are an embedded-engine feature: a remote database keeps one server-side transaction per session, so on a
   * remote database a {@code begin()} while a transaction is already active throws a {@link TransactionException}.
   */
  void begin();

  /**
   * Begins a new transaction specifying the isolation level. If a transaction is already begun, the current transaction is parked and a new sub-transaction is
   * begun. The new sub-transaction does not access to the content of the previous transaction. Sub transactions are totally isolated.
   * <p>
   * As for {@link #begin()}, a remote database does not nest: a {@code begin()} while a transaction is already active throws a
   * {@link TransactionException}.
   *
   * @param isolationLevel Isolation level between the following: READ_COMMITTED, REPEATABLE_READ, SERIALIZABLE
   */
  public void begin(Database.TRANSACTION_ISOLATION_LEVEL isolationLevel);

  /**
   * Commits the current transaction. If it was a sub-transaction, then the previous in the stack becomes active again.
   * Committing with no active transaction throws a {@link TransactionException}.
   */
  void commit();

  /**
   * Rolls back the current transaction. If it was a sub-transaction, then the previous in the stack becomes active again.
   * <p>
   * With no active transaction (never begun, already committed or already rolled back) it does nothing and does not throw,
   * on every implementation and in every open mode, read-only included: a defensive rollback in a {@code finally} block runs
   * after a successful commit too, and must not turn a committed unit of work into a reported failure.
   */
  void rollback();

  /**
   * Looks up for a record by its @{@link RID} (record id). If #loadContent is true, the content is immediately loaded, otherwise the content will be loaded at
   * the first attempt to access to its content.
   *
   * @param rid         @{@link RID} record id
   * @param loadContent true to load the record content immediately, otherwise the content will be loaded at the first attempt to access to its content
   *
   * @return The record found
   *
   * @throws RecordNotFoundException If the record is not found
   */
  Record lookupByRID(RID rid, boolean loadContent);

  /**
   * Builds a {@link DatabaseRID} bound to this database. Prefer this factory over {@code new RID(...)} when the RID may be handed to user code or carried
   * across threads: it ensures shortcut methods like {@link RID#asVertex()} resolve against this database even when multiple databases are open on the same
   * thread.
   */
  default RID newRID(final int bucketId, final long offset) {
    return new DatabaseRID(this, bucketId, offset);
  }

  /**
   * Parses a textual RID (e.g. {@code "#12:345"}) into a {@link DatabaseRID} bound to this database. See {@link #newRID(int, long)} for when to prefer this
   * over the plain {@link RID#RID(String)} constructor.
   */
  default RID newRID(final String value) {
    return new DatabaseRID(this, value);
  }

  /**
   * Checks if the record exists.
   *
   * @param rid – @RID record id
   *
   * @return true if the record exists, otherwise false
   */
  boolean existsRecord(RID rid);

  /**
   * Deletes a record. The actual deletion will be effective only at transaction commit time. This operation is not allowed in databases open in read-only mode.
   *
   * @param record The record to delete
   */
  void deleteRecord(Record record);

  /**
   * Iterates the records contained in all the buckets defined by a type. This operation iterates in sequence each bucket.
   *
   * @param typeName    The name of the type
   * @param polymorphic true if the records of all the subtypes must be included, otherwise only the records strictly contained in the #typeName
   *                    will be scanned
   *
   * @return The number of records found
   */
  <T extends Record> Iterator<T> iterateType(String typeName, boolean polymorphic);

  /**
   * Iterates the records contained in a bucket.
   *
   * @param bucketName The name of the bucket
   *
   * @return The number of records found
   */
  <T extends Record> Iterator<T> iterateBucket(String bucketName);

  /**
   * Executes a command by specifying the language and arguments in a map.
   *
   * @param language The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query    The command to be interpreted in the specified language as a string
   * @param args     Arguments to pass to the command as a map of name/values.
   *
   * @return The {@link ResultSet} object containing the result of the operation if succeeded, otherwise a runtime exception is thrown
   */
  ResultSet command(String language, String query, Map<String, Object> args);

  /**
   * Executes a command by specifying the language and an optional variable array of arguments.
   *
   * @param language      The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query         The command to be interpreted in the specified language as a string
   * @param configuration Configuration to use. When executed from a server, the server configuration is used. If null, an empty configuration will be used
   * @param args          Arguments to pass to the command as a map of name/values.
   *
   * @return The {@link ResultSet} object containing the result of the operation if succeeded, otherwise a runtime exception is thrown
   */
  ResultSet command(String language, String query, ContextConfiguration configuration, Object... args);

  /**
   * Executes a command by specifying the language and an optional variable array of arguments.
   *
   * @param language      The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query         The command to be interpreted in the specified language as a string
   * @param configuration Configuration to use. When executed from a server, the server configuration is used. If null, an empty configuration will be used
   * @param args          Arguments to pass to the command as a map of name/values.
   *
   * @return The {@link ResultSet} object containing the result of the operation if succeeded, otherwise a runtime exception is thrown
   */
  ResultSet command(String language, String query, ContextConfiguration configuration, Map<String, Object> args);

  /**
   * Executes a command with no parameters (optimized - avoids varargs array allocation).
   *
   * @param language The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query    The command to be interpreted in the specified language as a string
   *
   * @return The {@link ResultSet} object containing the result of the operation if succeeded, otherwise a runtime exception is thrown
   */
  ResultSet command(String language, String query);

  /**
   * Executes a command by specifying the language and an optional variable array of arguments.
   *
   * @param language The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query    The command to be interpreted in the specified language as a string
   * @param args     (optional) Arguments to pass to the command as a variable length array
   *
   * @return The {@link ResultSet} object containing the result of the operation if succeeded, otherwise a runtime exception is thrown
   */
  ResultSet command(String language, String query, Object... args);

  /**
   * Executes a query with no parameters (optimized - avoids varargs array allocation).
   *
   * @param language The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query    The command to be interpreted in the specified language as a string
   *
   * @return The {@link ResultSet} object containing the result of the operation if succeeded, otherwise a runtime exception is thrown
   */
  ResultSet query(String language, String query);

  /**
   * Executes a query as an idempotent (read only) command by specifying the language and an optional variable array of arguments.
   *
   * @param language The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query    The command to be interpreted in the specified language as a string
   * @param args     (optional) Arguments to pass to the command as a variable length array
   *
   * @return The {@link ResultSet} object containing the result of the operation if succeeded, otherwise a runtime exception is thrown
   */
  ResultSet query(String language, String query, Object... args);

  /**
   * Executes a query as an idempotent (read only) command by specifying the language and arguments in a map.
   *
   * @param language The language to use between the supported ones ("sql", "gremlin", "cypher", "graphql", "mongo", etc.)
   * @param query    The command to be interpreted in the specified language as a string
   * @param args     Arguments to pass to the command as a map of name/values.
   *
   * @return The {@link ResultSet} object containing the result of the operation if succeeded, otherwise a runtime exception is thrown
   */
  ResultSet query(String language, String query, Map<String, Object> args);

  /**
   * @Deprecated. Execute a script. Use the `command()` instead.
   */
  @Deprecated
  ResultSet execute(String language, String script, Object... args);

  /**
   * Returns the number of record contained in all the buckets defined by a type. This operation is expensive because it scans all the entire buckets.
   *
   * @param typeName    The name of the type
   * @param polymorphic true if the records of all the subtypes must be included, otherwise only the records strictly contained in the #typeName
   *                    will be scanned
   *
   * @return The number of records found
   */
  long countType(String typeName, boolean polymorphic);

  /**
   * Returns the number of record contained in a bucket. This operation is expensive because it scans the entire bucket.
   *
   * @param bucketName The name of the bucket
   *
   * @return The number of records found
   */
  long countBucket(String bucketName);

  /**
   * Interface for defining a transaction scope to be executed by the {@link #transaction(TransactionScope)} method.
   */

  /**
   * Returns statistics for the current database instance as a map.
   */
  Map<String, Object> getStats();

  interface TransactionScope {
    /**
     * Callback executed inside a transaction. All the changes executed in this method will be executed in a transaction scope where all the operations are
     * committed or all roll backed in case of an exception is thrown.
     */
    void execute();
  }
}
