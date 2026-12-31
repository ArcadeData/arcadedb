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
package com.arcadedb.exception;

import com.arcadedb.engine.timeseries.TimeSeriesWalkCoarsenedException;
import com.arcadedb.index.IndexReplacedException;
import com.arcadedb.index.fulltext.FullTextQueryParseException;

/**
 * The kind of failure a wire protocol has to report, decided once over ArcadeDB's exception hierarchy so every
 * protocol answers the question the same way. A module keeps only the table that turns a category into its own
 * vocabulary - a SQLSTATE for Postgres, a RESP prefix for Redis, an error code for MongoDB.
 * <p>
 * Classification walks the whole cause chain rather than the outermost throwable, because a failure is wrapped
 * differently depending on how the request arrived: directly, inside the auto-commit {@code TransactionException},
 * or doubly wrapped on the {@code CALL} path. Inspecting only {@code getCause()} is what made a client error
 * report as a server fault before {@link CauseChain} existed.
 * <p>
 * The HTTP handler and the Bolt executor predate this enum and keep their own ladders; they encode
 * protocol-specific ordering this enum does not model, and their behaviour is pinned by the regression suites of
 * several shipped issues. A ladder of its own is no exemption from a verdict this enum draws, though: HTTP answers
 * {@link #UNAVAILABLE} and {@link #DATABASE_NOT_FOUND} apart (503 with the state's label, and 404), as every other
 * protocol does (issue #10872).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public enum ErrorCategory {
  /**
   * An optimistic-concurrency conflict the caller can simply retry.
   */
  RETRY,

  /**
   * A 64-bit overflow, or a division or modulo by zero - decided by the values the caller supplied.
   */
  ARITHMETIC,

  /**
   * A unique index already holds the key. Never retryable: a retry would duplicate writes.
   */
  DUPLICATED_KEY,

  /**
   * The caller asked to create, or rename onto, a schema object name that is already taken - a type, a property, an index, a
   * bucket, a view, a function (issue #10153). The caller's to resolve and never retryable, and the opposite of {@link #SCHEMA}:
   * there the name is missing, here it is held. Decided before {@link #SCHEMA} because {@link AlreadyExistsException} extends
   * {@link SchemaException}.
   */
  ALREADY_EXISTS,

  /**
   * The record the caller addressed does not exist.
   */
  NOT_FOUND,

  /**
   * The caller named a type, bucket, property, index, trigger or view the schema does not define: a {@link SchemaException}, which
   * every lookup of a missing schema object raises, the statements that check the name themselves included (issue #11384).
   * Those raised a plain {@link CommandExecutionException}, which no rule classifies, so the same missing name was a client error
   * on one statement and a server fault on its neighbour.
   */
  SCHEMA,

  /**
   * The caller is not allowed to do this. Targets {@link java.lang.SecurityException}, which is what
   * {@code LocalDatabase.checkPermissionsOn*} raises on a query-time permission denial - not the server's
   * {@code ServerSecurityException}, which extends {@code ServerException} and never reaches these paths.
   */
  SECURITY,

  /**
   * The request is well formed but asks for something invalid - a bad parameter, a constraint violation, a write
   * on an idempotent-only path.
   */
  VALIDATION,

  /**
   * The statement could not be parsed, or failed semantic validation. Includes
   * {@link FullTextQueryParseException}, the Lucene parser refusing the search expression a caller supplied: it
   * extends {@code IndexException} and so would otherwise be a {@link #SERVER} fault on every wire, which is the
   * defect issue #7393 reported on HTTP and #7862 found still open at four more call sites. Also
   * {@link UnknownFunctionException}, a call of a function nothing answers, which openCypher refuses at parse time and SQL
   * only when the statement runs (issue #11314), and its subtype {@link UnknownProcedureException}, the procedure of a
   * {@code CALL} nothing answers, as a method nothing answers is an {@link UnknownFunctionException} (issue #11384).
   */
  PARSING,

  /**
   * The operation ran out of time.
   */
  TIMEOUT,

  /**
   * The statement was stopped on request - {@code terminate query}, a Postgres {@code CancelRequest}, Cypher
   * {@code TERMINATE TRANSACTIONS} - by its own user or by the server administrator (issue #9689). Never retryable:
   * re-running work somebody deliberately stopped is the one thing a client must not do, which is why it is told apart
   * from {@link #TIMEOUT}, a deadline the statement ran out of on its own.
   */
  TERMINATED,

  /**
   * The database exists and cannot serve the request NOW: a restore holds its name, {@code close database} closed it, it is being
   * dropped, an interrupted HA snapshot install left it mid-swap ({@link DatabaseNotAvailableException}, issue #10553). Raised where the
   * name is resolved, before any work of the request, so nothing of it ran. Also the handle a request had already resolved being closed
   * under it ({@link DatabaseIsClosedException}, issue #10692), except the HA reinstall's close-for-reopen, which is {@link #RETRY}.
   * The operator caused it and it clears without the caller changing anything, which is what separates it from the three it is easily
   * mistaken for: not {@link #NOT_FOUND}, because the database is there (and the gRPC client rebuilds that as a missing record); not
   * {@link #RETRY}, which means "run the transaction again" and is decided on the conflict of a commit; not {@link #SERVER}, because
   * nothing is broken and it is not worth a stack trace in the log.
   * <p>
   * {@link DatabaseNotFoundException}, the name that is no database at all, is its subtype and NOT in this category but in
   * {@link #DATABASE_NOT_FOUND}: it is permanent and the caller's to correct.
   */
  UNAVAILABLE,

  /**
   * The caller named a database this server does not have ({@link DatabaseNotFoundException}, issue #10795): permanent, and the
   * caller's to correct - no retry, no wait and no operator action on this server makes the same request succeed. The opposite
   * verdict of {@link #UNAVAILABLE}, although its type extends the one {@link #UNAVAILABLE} is decided on; and not {@link #NOT_FOUND},
   * a missing RECORD, which is what the gRPC client rebuilds that status as when no trailer names the type. It used to fall through
   * to {@link #SERVER}, so every protocol that asks this enum reported a mistyped database name as a server fault ({@code XX000} on
   * Postgres, {@code INTERNAL} on gRPC, an uncoded error on MongoDB) and logged it with a stack trace.
   */
  DATABASE_NOT_FOUND,

  /**
   * Anything else: the server, not the caller, is at fault.
   */
  SERVER;

  /**
   * The classification as one ordered table: the FIRST rule whose type is found anywhere along the chain decides, so the
   * order of the rows IS the precedence documented on {@link #of}. A table rather than a ladder of tests so that
   * {@link #of} and {@link #classifiedCause} read the same rows.
   */
  private static final Rule[] RULES = {
      // First, before RETRY: whatever else the chain carries - a wrapper some engine puts around every failure, a conflict
      // the rollback ran into - a statement stopped on request must never be reported as something a client retries
      new Rule(QueryTerminatedException.class, TERMINATED),
      new Rule(NeedRetryException.class, RETRY),
      new Rule(DatabaseIsReopeningException.class, RETRY),
      // Above IllegalArgumentException, which its cause is: an index a replica replaced under the read, not a bad request (#12358)
      new Rule(IndexReplacedException.class, RETRY),
      new Rule(TimeSeriesWalkCoarsenedException.class, RETRY),
      new Rule(QueryHeapBudgetExceededException.class, RETRY),
      new Rule(QueryAdmissionException.class, RETRY),
      // Nothing ran and an election or a reachable quorum clears them (issue #14300). Not NeedRetryExceptions, so no commit loop
      // repeats the wait they already made
      new Rule(LeaderNotAvailableException.class, RETRY),
      new Rule(ReadConsistencyNotConfirmedException.class, RETRY),
      // Right above DatabaseNotAvailableException, which it extends and whose verdict it reverses: the name is no database (issue #10795)
      new Rule(DatabaseNotFoundException.class, DATABASE_NOT_FOUND),
      // After RETRY, which a driver acts on first, and before everything that classifies the CALLER: a wrapper that parses or
      // validates (GraphQL, the query engines) must not relabel a database the server holds as the caller's mistake (issue #10553)
      new Rule(DatabaseNotAvailableException.class, UNAVAILABLE),
      // After DatabaseIsReopeningException, its subtype, which stays RETRY: a handle closed under a request by a CLOSE DATABASE, a
      // restore, a DROP or a shutdown is a database the server takes away and gives back, not a server fault (issue #10692)
      new Rule(DatabaseIsClosedException.class, UNAVAILABLE),
      new Rule(ArithmeticErrorException.class, ARITHMETIC),
      new Rule(DuplicatedKeyException.class, DUPLICATED_KEY),
      // before SCHEMA, which it extends: the name is held there, not missing (issue #10153)
      new Rule(AlreadyExistsException.class, ALREADY_EXISTS),
      // before IllegalArgumentException, which it extends: the definition asked for exists already (issue #11392)
      new Rule(EquivalentIndexException.class, ALREADY_EXISTS),
      new Rule(RecordNotFoundException.class, NOT_FOUND),
      // an entity the statement deleted itself, read or linked later in it: Neo4j's EntityNotFound (issue #11974)
      new Rule(DeletedEntityException.class, NOT_FOUND),
      new Rule(SchemaException.class, SCHEMA),
      new Rule(SecurityException.class, SECURITY),
      new Rule(CommandParsingException.class, PARSING),
      new Rule(FullTextQueryParseException.class, PARSING),
      // a failure of the caller's own script (a JavaScript one, say): the caller's mistake, not a server fault, and a
      // CommandExecutionException, which no rule classifies (issue #14073). The engine raises it only for what the guest
      // itself raised: a failure of what the script called (a duplicated key, a conflict, a refusal) is never under it.
      new Rule(CommandScriptException.class, VALIDATION),
      // a CommandExecutionException, which no rule classifies, so a misspelled SQL function was a server fault (issue #11314)
      new Rule(UnknownFunctionException.class, PARSING),
      new Rule(ValidationException.class, VALIDATION),
      // a CommandExecutionException, which no rule classifies: a TRUNCATE or DROP of a type that holds records, a DROP of an
      // indexed property, refused for what the database holds now, was a server fault on every protocol (issue #11803)
      new Rule(ObjectInUseException.class, VALIDATION),
      // a CommandExecutionException too: CALL { ... } IN TRANSACTIONS inside the caller's own transaction (issue #12161)
      new Rule(ImplicitTransactionRequiredException.class, VALIDATION),
      // a TransactionException: a write to a resource the transaction's explicit lock did not name (issue #14955)
      new Rule(ExplicitLockViolationException.class, VALIDATION),
      new Rule(QueryNotIdempotentException.class, VALIDATION),
      // every runtime type error, InvalidPropertyTypeException among them (issue #11211)
      new Rule(TypeMismatchException.class, VALIDATION),
      // a function or procedure argument whose value the callee is not defined for, a CommandExecutionException too (issue #11589)
      new Rule(InvalidArgumentException.class, VALIDATION),
      new Rule(IllegalArgumentException.class, VALIDATION),
      new Rule(TimeoutException.class, TIMEOUT) };

  /**
   * A type that, found anywhere along a cause chain, decides the chain's category. A narrower type that is the opposite verdict
   * although it extends {@code type} (a {@link DatabaseNotFoundException} is permanent, the {@link DatabaseNotAvailableException}
   * it extends clears by itself) is a rule of its own, above it.
   */
  private record Rule(Class<? extends Throwable> type, ErrorCategory category) {
    /** The frame of the chain that makes this rule decide, or {@code null} when the rule does not apply to it. */
    Throwable find(final Throwable error) {
      return CauseChain.find(error, type);
    }
  }

  /**
   * The category of {@code error}, or {@link #SERVER} when nothing in its cause chain is recognised.
   * <p>
   * The order of the tests is behaviour, not style. {@link #TERMINATED} is decided before anything else, see its
   * comment. {@link #RETRY} is decided next so a chain carrying both a
   * conflict and an arithmetic error keeps the transient classification a driver acts on - the same precedence
   * {@code BoltNetworkExecutor.classifyExecutionError} documents. {@link #ARITHMETIC} is decided before
   * {@link #PARSING} so the {@code CommandParsingException} that GraphQL and the query engines wrap execution
   * failures in cannot relabel an arithmetic error as invalid syntax, and before any test on
   * {@link CommandExecutionException} would be, since {@link ArithmeticErrorException} extends it.
   * <p>
   * {@link TypeMismatchException} is named explicitly rather than left to the
   * {@link CommandExecutionException} fall-through, because it extends that type and would otherwise land in
   * {@link #SERVER}. Its subtype {@link InvalidPropertyTypeException} used to be an {@link IllegalArgumentException}
   * and so already answered {@link #VALIDATION}; naming the parent keeps that verdict (issue #7729) and gives it to
   * every other runtime type error, such as a property read off a list (issue #11211).
   * <p>
   * {@link IllegalArgumentException} is the one entry that is not self-evidently the caller's fault: the engine
   * raises it both for bad input and for internal invariant violations, so classifying it as {@link #VALIDATION}
   * can label a server bug a client error. It is mapped anyway because the HTTP handler has answered it with 400
   * since long before this enum, and having the two disagree would be worse than either verdict. Note that this
   * now decides the answer on every wire protocol, not just HTTP: an internal invariant violation reaches a
   * MongoDB client as {@code BadValue} and a Postgres one as {@code 22023}. A conscious trade, not a free one.
   * <p>
   * {@link #PARSING} is decided before {@link #VALIDATION} - the opposite of the order {@link #ARITHMETIC} keeps
   * over it above - because {@link #VALIDATION}'s own {@link IllegalArgumentException} arm is a broad,
   * cause-chain-wide test: a malformed full-text query is re-typed into an {@link IllegalArgumentException} at
   * two call sites so the message reads as the caller's mistake, but {@link FullTextQueryParseException} still
   * rides along as its cause. Testing {@link #VALIDATION} first would match that {@link IllegalArgumentException}
   * before {@link #PARSING} ever saw its own {@link FullTextQueryParseException} arm, so the same malformed
   * expression would classify as PARSING through one entry point and VALIDATION through another (issue #8068).
   * <p>
   * {@link TimeSeriesWalkCoarsenedException} rides with {@link NeedRetryException} rather than falling through to
   * {@link #SERVER}, because it means the same thing to a driver: a downsample replaced the rows a read had not
   * reached yet, so no answer it can still produce is at one resolution - and downsampling is a maintenance
   * event, not a per-request one, so the identical read re-issued succeeds. It is not a {@link NeedRetryException}
   * subtype because it is not a transaction conflict and nothing may auto-retry it inside a commit loop; the
   * decision to re-read belongs to the caller. Naming it here is what gives every wire protocol the answer the
   * HTTP handler already gives (503), instead of a gRPC {@code INTERNAL} a retry-driven client reads as a server
   * fault (issue #8166, review of PR #8197).
   * <p>
   * {@link DatabaseIsReopeningException} rides with them too: the handle the request was using was closed so the same
   * database could be reopened under its name (an HA snapshot reinstall), so the request re-issued resolves the reopened
   * database and succeeds. Only that subtype: a plain {@link DatabaseIsClosedException} is a {@code DROP}, a
   * {@code CLOSE DATABASE}, a restore or a shutdown, which an immediate retry of the same transaction does not fix (issue #8199).
   * It is {@link #UNAVAILABLE} instead (issue #10692): the operator took the database away and an {@code open database}, the end
   * of the restore or the server coming back gives it back, without the caller changing anything. It used to fall through to
   * {@link #SERVER}, so a Postgres client was told {@code XX000} internal_error, with the text concealed in production mode,
   * for an operator's cold backup, while Bolt answered {@code DatabaseUnavailable} for the same handle.
   * <p>
   * {@link QueryHeapBudgetExceededException} rides with them for the same reason: the query was refused heap because
   * the queries running at the same time hold the budget they all share, and fits it on its own, so the same request
   * re-issued once they complete can succeed (issue #8591). Nor is it a {@link NeedRetryException}: a commit loop
   * retrying on the spot would only meet the same full budget. It is decided before {@link #VALIDATION} and before
   * the {@link CommandExecutionException} fall-through to {@link #SERVER}, which it extends.
   * {@link QueryAdmissionException} rides with it too: the query admission gate did not start the query because the
   * server was busy, so nothing of it ran and the same request re-issued later can succeed (issue #9518).
   * <p>
   * {@link #UNAVAILABLE} is decided right after them and before everything that blames the caller, so a wrapper that parses
   * or validates cannot relabel a database the server holds. {@link DatabaseNotFoundException} extends the type it is decided on and
   * is the opposite verdict, so {@link #DATABASE_NOT_FOUND} is decided right above it (issues #10553, #10795): wherever the
   * {@link DatabaseNotFoundException} sits in the chain, the name is no database, and no wrapper changes that.
   * <p>
   * Each arm walks the chain separately, which is deliberate and not the same as one walk testing every type per
   * frame. Priority here is by category, not by depth: a chain whose {@link NeedRetryException} sits *below* an
   * {@link ArithmeticErrorException} still classifies as {@link #RETRY}, because that is the verdict a driver has
   * to act on. A single walk would return whichever type happened to appear first. The repeated walks cost
   * nothing worth reclaiming - they run only on a failure path, and each is capped by {@link CauseChain}.
   */
  public static ErrorCategory of(final Throwable error) {
    for (final Rule rule : RULES)
      if (rule.find(error) != null)
        return rule.category();
    return SERVER;
  }

  /**
   * The throwable in {@code error}'s cause chain that decided {@link #of}, or {@code null} when the chain is a
   * {@link #SERVER} fault (issue #10158). A transport that names the failure to its client - the gRPC
   * {@code arcadedb-exception-class} trailer a driver rebuilds the engine's type from - names THIS one, not the
   * outermost wrapper: a {@link SchemaException} under a {@link CommandExecutionException}, named by the wrapper, is
   * rebuilt from its status code alone, which reads {@code NOT_FOUND} as a missing RECORD.
   * <p>
   * The same walk as {@link #of} over the same rules, so the two cannot disagree: {@code of(classifiedCause(e))} is
   * always {@code of(e)}.
   */
  public static Throwable classifiedCause(final Throwable error) {
    for (final Rule rule : RULES) {
      final Throwable found = rule.find(error);
      if (found != null)
        return found;
    }
    return null;
  }
}
