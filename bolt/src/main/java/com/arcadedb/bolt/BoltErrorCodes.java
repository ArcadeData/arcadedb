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
package com.arcadedb.bolt;

/**
 * Centralized constants for Neo4j-compatible BOLT error codes.
 * These error codes are used across BOLT protocol messages and exceptions.
 */
public final class BoltErrorCodes {
  // Security errors
  public static final String AUTHENTICATION_ERROR = "Neo.ClientError.Security.Unauthorized";
  public static final String FORBIDDEN_ERROR      = "Neo.ClientError.Security.Forbidden";

  // Statement errors
  public static final String SYNTAX_ERROR   = "Neo.ClientError.Statement.SyntaxError";
  public static final String SEMANTIC_ERROR = "Neo.ClientError.Statement.SemanticError";
  // A unique-index violation (DuplicatedKeyException). It is a permanent failure - retrying the
  // identical write can never succeed - so it must not fall into the generic DatabaseError a driver
  // would treat as a transient server fault (issue #7123).
  public static final String CONSTRAINT_VIOLATION_ERROR = "Neo.ClientError.Schema.ConstraintValidationFailed";
  // A schema object created under a name already taken (issue #10153), the three titles Neo4j answers it with: an index or a
  // constraint holding the name, and anything else, which Neo4j has no object of its own for and words as an equivalent rule.
  // Client errors, never retried, unlike the DatabaseError a CREATE on a taken name used to come back as
  public static final String INDEX_ALREADY_EXISTS_ERROR       = "Neo.ClientError.Schema.IndexWithNameAlreadyExists";
  public static final String CONSTRAINT_ALREADY_EXISTS_ERROR  = "Neo.ClientError.Schema.ConstraintWithNameAlreadyExists";
  public static final String SCHEMA_RULE_ALREADY_EXISTS_ERROR = "Neo.ClientError.Schema.EquivalentSchemaRuleAlreadyExists";
  // A DROP INDEX / DROP CONSTRAINT that failed, of a name nothing holds among them (issue #13686): the DatabaseError titles Neo4j
  // answers them with, which clients catch as such (langchain-neo4j drops the index it is about to create inside an
  // "except DatabaseError"). Every other schema error stays the SemanticError of a statement the schema cannot answer
  public static final String INDEX_DROP_FAILED_ERROR      = "Neo.DatabaseError.Schema.IndexDropFailed";
  public static final String CONSTRAINT_DROP_FAILED_ERROR = "Neo.DatabaseError.Schema.ConstraintDropFailed";
  // An index or a constraint whose definition exists already under another name (issue #13664): what Neo4j answers when the
  // name asked for is free and the rule is not. The same rule asked for twice under one name is SCHEMA_RULE_ALREADY_EXISTS_ERROR
  public static final String INDEX_DEFINITION_ALREADY_EXISTS_ERROR      = "Neo.ClientError.Schema.IndexAlreadyExists";
  public static final String CONSTRAINT_DEFINITION_ALREADY_EXISTS_ERROR = "Neo.ClientError.Schema.ConstraintAlreadyExists";
  // A statement that parses and is semantically valid but references a $parameter the client never bound.
  // Neo4j gives this its own title, and drivers/tools key off it to tell "your query is wrong" apart from
  // "you forgot to send a value", so it must not collapse into SyntaxError.
  public static final String PARAMETER_MISSING_ERROR = "Neo.ClientError.Statement.ParameterMissing";
  // A 64-bit integer overflow or a division by zero. The statement is fine and so is the server; the values the
  // caller supplied have no representable answer, which Neo4j reports as a client error - not the generic
  // DatabaseError a driver would surface as "the server broke". See issue #5602.
  public static final String ARITHMETIC_ERROR       = "Neo.ClientError.Statement.ArithmeticError";
  // A value a property cannot hold - openCypher refuses a map, or a list containing one, exactly as Neo4j does with
  // "Property values can only be of primitive types or arrays thereof". The statement is fine and so is the server;
  // the value the caller asked to store is not storable, which Neo4j reports under this title. Without it the
  // refusal reached a driver as the generic DatabaseError it reads as an unexplained server fault, and the reporter
  // of issue #7629 saw exactly that. See issues #7629 and #7729.
  public static final String TYPE_ERROR             = "Neo.ClientError.Statement.TypeError";
  // The record the caller addressed does not exist (ErrorCategory.NOT_FOUND, a RecordNotFoundException). Neo4j's
  // own title for "you named an entity that is not there"; it is a permanent client error, so it must not fall
  // into the generic DatabaseError a driver logs as an internal server fault and, on a managed transaction,
  // cannot distinguish from a broken database (issue #7624).
  public static final String ENTITY_NOT_FOUND_ERROR = "Neo.ClientError.Statement.EntityNotFound";
  // The request is well formed but asks for something invalid - a constraint violation, a bad parameter value, a
  // write on an idempotent-only path (ErrorCategory.VALIDATION). Neo4j's own title for a statement performing
  // operations with invalid arguments. Same reasoning as ENTITY_NOT_FOUND_ERROR: permanent and the caller's, not
  // the server's (issue #7624).
  public static final String ARGUMENT_ERROR         = "Neo.ClientError.Statement.ArgumentError";
  // A CALL of a procedure nothing answers (UnknownProcedureException): Neo4j's own title for it, where a function nothing answers
  // is a SyntaxError. It was the generic DatabaseError, an unexplained server fault to a driver (issue #11384)
  public static final String PROCEDURE_NOT_FOUND_ERROR = "Neo.ClientError.Procedure.ProcedureNotFound";
  // An APOC procedure or function that raised (a ProcedureCallFailedException, today the apoc.util.validate guard): Neo4j's own title
  // for a failed call, with the text "Failed to invoke procedure `x`: Caused by: java.lang.RuntimeException: <message>" that clients decode
  public static final String PROCEDURE_CALL_FAILED_ERROR = "Neo.ClientError.Procedure.ProcedureCallFailed";
  // An external resource the statement names - a LOAD CSV URL - that cannot be opened or read (ExternalResourceException):
  // Neo4j's own title for it. It was the generic DatabaseError, an unexplained server fault to a driver (issue #11974)
  public static final String EXTERNAL_RESOURCE_FAILED_ERROR = "Neo.ClientError.Statement.ExternalResourceFailed";

  // Transaction errors
  public static final String TRANSACTION_ERROR = "Neo.ClientError.Transaction.TransactionNotFound";
  // A statement that runs only in an implicit (auto-commit) transaction, sent in an explicit or managed one: CALL { ... } IN
  // TRANSACTIONS (ImplicitTransactionRequiredException). Neo4j's own code for it, a DatabaseError despite being the caller's
  // context, kept as is so a driver that branches on it behaves the same against both servers (issue #12161)
  public static final String TRANSACTION_START_FAILED_ERROR = "Neo.DatabaseError.Transaction.TransactionStartFailed";

  // Transient (retryable) errors. ArcadeDB's optimistic-concurrency conflicts (NeedRetryException:
  // ConcurrentModificationException / LockTimeoutException) map here so Neo4j drivers auto-retry a
  // managed transaction. The code is a TransientError classification that the drivers retry on; the
  // two excluded titles (Transaction.Terminated / Transaction.LockClientStopped) are deliberately avoided.
  public static final String TRANSIENT_CONFLICT_ERROR = "Neo.TransientError.Transaction.DeadlockDetected";

  // A deadline/budget timeout (com.arcadedb.exception.TimeoutException - a query or the SQL TIMEOUT
  // clause ran out of time), as opposed to the LockTimeoutException contention above. NOT
  // Neo.TransientError.Transaction.Terminated: that title means "explicitly terminated by the user"
  // (e.g. dbms.killTransaction()) and both the Neo4j driver and Spring Data Neo4j explicitly EXCLUDE
  // it from their retry predicates for exactly that reason - retrying a transaction the user killed on
  // purpose is never correct (code review on issue #7123; see the two-title exclusion documented on
  // TRANSIENT_CONFLICT_ERROR above, which already knew this). Neo4j's own code for this case says what to
  // do with it: "You may want to retry with a longer timeout" - a caller decision, not an automatic driver
  // retry, but still not the generic DatabaseError a driver reads as an unexplained server fault.
  // The code is TransactionTimedOutClientConfiguration, not the plain TransactionTimedOut the documentation
  // lists: a live Neo4j 5.26 answers it for the tx_timeout a client sent and for its own db.transaction.timeout
  // alike (issue #13717).
  public static final String TRANSACTION_TIMED_OUT_ERROR = "Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration";

  // A bookmark in BEGIN or an auto-commit RUN that this server did not issue (issue #13680): Neo4j refuses one it cannot parse with this code.
  public static final String INVALID_BOOKMARK_ERROR = "Neo.ClientError.Transaction.InvalidBookmark";

  // A write sent in a transaction or an auto-commit query the client opened in READ access mode (BEGIN or RUN with
  // mode "r", what session.executeRead and a READ session send): refused before it runs, as Neo4j does (issue #11392).
  public static final String ACCESS_MODE_ERROR = "Neo.ClientError.Statement.AccessMode";

  // The statement was stopped on request (TERMINATE TRANSACTIONS, "terminate query", issue #9689): what Neo4j answers
  // for a transaction a user killed. A ClientError since Neo4j 5, precisely so that no driver retries it.
  public static final String TRANSACTION_TERMINATED_ERROR = "Neo.ClientError.Transaction.Terminated";

  // A write sent to a follower: only the cluster leader can run it (a ServerIsNotTheLeaderException that names the leader).
  // Not TRANSIENT_CONFLICT_ERROR, which its NeedRetryException ancestry would earn: a driver retries that on the server it
  // already holds, which is the one server that will refuse again. Neo4j's own title for this condition, and a routing
  // (neo4j://) driver answers it by dropping the writer from its routing table and re-routing - the action that resolves
  // it (issue #9845).
  public static final String NOT_A_LEADER_ERROR = "Neo.ClientError.Cluster.NotALeader";

  // Request errors
  public static final String PROTOCOL_ERROR = "Neo.ClientError.Request.Invalid";

  // Database errors
  public static final String DATABASE_ERROR = "Neo.DatabaseError.General.UnknownError";
  // The caller named a database this server does not have (a DatabaseNotFoundException). Neo4j's own title for
  // it, and the first failure a Neo4j driver meets, because a typo in the 'database' connection parameter is the
  // single most common Bolt misconfiguration. It is permanent and the caller's, so it must not fall into the
  // generic DatabaseError a driver logs as an internal server fault and cannot tell apart from a broken server;
  // before it existed a wrong database name and a corrupt one read identically (issue #7874).
  public static final String DATABASE_NOT_FOUND_ERROR = "Neo.ClientError.Database.DatabaseNotFound";
  // The database is there but cannot serve this request right now: closed, dropped out from under a resolved
  // handle, still opening, or - with no default configured and nothing loaded yet - the server has no database at
  // all. Neo4j classifies this as TRANSIENT on purpose, and so does ArcadeDB: unlike DATABASE_NOT_FOUND_ERROR the
  // very same request succeeds once the database is open, which is what a driver's retry is for (issue #7874).
  public static final String DATABASE_UNAVAILABLE_ERROR = "Neo.TransientError.Database.DatabaseUnavailable";

  private BoltErrorCodes() {
    // Utility class - prevent instantiation
  }
}
