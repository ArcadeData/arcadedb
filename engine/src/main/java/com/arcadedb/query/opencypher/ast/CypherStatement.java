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
package com.arcadedb.query.opencypher.ast;

import com.arcadedb.query.OperationType;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.utility.CollectionUtils;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Base interface for all Cypher AST statements.
 * Represents a complete Cypher query or command.
 */
public interface CypherStatement {
  /**
   * Returns true if this statement is read-only (no writes).
   *
   * @return true if read-only, false if contains write operations
   */
  boolean isReadOnly();

  /**
   * Returns true when this statement calls a function whose effect cannot be confirmed without running it: a dotted name no
   * built-in function answers, which can be a {@code DEFINE FUNCTION} body (issue #6418). Planning a statement evaluates some of
   * its expressions ({@code SKIP}, {@code LIMIT}, the conditions of a conditional query), so such a call runs even where the
   * statement itself is not executed, and an EXPLAIN of this statement is classified as the statement is.
   * Defaults to false for non-query (control/admin/DDL/session) statements, which hold no expression of their own; a statement
   * type that holds expressions the planner evaluates must override it.
   *
   * @return true if the statement calls a function that is not confirmed to be a built-in one
   */
  default boolean hasUnconfirmedFunctionCall() {
    return false;
  }

  /**
   * The nodes of the MATCH patterns whose dynamic labels read no row, in the order they are written: {@code (n:$($label))}. The
   * parameters alone tell what these labels are, before the statement runs (#15593). Without the ones of the subquery bodies, which are
   * statements of their own.
   */
  default List<NodePattern> getNodesWithRowIndependentLabels() {
    return List.of();
  }

  /**
   * Whether a node of the MATCH patterns has dynamic labels that read no row and that only the run of the statement tells: they read the
   * clock, {@code (n:$(toString(date())))}, or a function that answers differently at each call. Without the ones of the subquery bodies.
   */
  default boolean hasLabelsOfTheRun() {
    return false;
  }

  /**
   * Returns the list of MATCH clauses in this statement.
   * Defaults to an empty list for non-query (control/admin/DDL/session) statements.
   *
   * @return list of MATCH clauses (may be empty)
   */
  default List<MatchClause> getMatchClauses() {
    return List.of();
  }

  /**
   * Returns the WHERE clause if present.
   * Defaults to null for non-query (control/admin/DDL/session) statements.
   *
   * @return WHERE clause or null
   */
  default WhereClause getWhereClause() {
    return null;
  }

  /**
   * Returns the RETURN clause.
   * Defaults to null for non-query (control/admin/DDL/session) statements.
   *
   * @return RETURN clause (required in most queries)
   */
  default ReturnClause getReturnClause() {
    return null;
  }

  /**
   * Returns true if this statement contains CREATE operations.
   * Defaults to false for non-query (control/admin/DDL/session) statements.
   *
   * @return true if contains CREATE
   */
  default boolean hasCreate() {
    return false;
  }

  /**
   * Returns true if this statement contains MERGE operations.
   * Defaults to false for non-query (control/admin/DDL/session) statements.
   *
   * @return true if contains MERGE
   */
  default boolean hasMerge() {
    return false;
  }

  /**
   * Returns true if this statement contains DELETE operations.
   * Defaults to false for non-query (control/admin/DDL/session) statements.
   *
   * @return true if contains DELETE
   */
  default boolean hasDelete() {
    return false;
  }

  /**
   * Returns true if this statement contains a non-empty SET clause.
   * Defaults to false for non-query (control/admin/DDL/session) statements.
   * <p>
   * Kept as a predicate rather than requiring callers to inspect {@link #getSetClause()} directly, because that
   * accessor has no single answer for a {@code UnionStatement} - unlike {@link #hasCreate()}, {@link #hasMerge()}
   * and {@link #hasDelete()}, which already avoid the same trap (issue #5671).
   *
   * @return true if contains SET
   */
  default boolean hasSet() {
    return false;
  }

  /**
   * Returns true if this statement contains REMOVE operations.
   * Defaults to false for non-query (control/admin/DDL/session) statements.
   * See {@link #hasSet()} for why this is a predicate rather than {@link #getRemoveClauses()} emptiness.
   *
   * @return true if contains REMOVE
   */
  default boolean hasRemove() {
    return false;
  }

  /**
   * Returns true if this statement calls a procedure that changes the schema ({@link CypherProcedure#isSchemaProcedure()}),
   * which makes it a schema change for HA routing and the operation-type gates, as the SQL DDL statement it mirrors (issue
   * #11438). Defaults to false for non-query (control/admin/DDL/session) statements.
   *
   * @return true if it calls a schema-changing procedure
   */
  default boolean hasSchemaProcedureCall() {
    return false;
  }

  /**
   * Adds to {@code operations} every kind of write this statement can run, the writes nested in a {@code CALL { ... }}
   * subquery, a {@code FOREACH} body or a branch of a {@code UNION} or conditional query included. Unlike
   * {@link #hasCreate()} and its siblings, which answer for the clauses written at the top level of the statement, this one
   * answers for the whole tree, which is what an operation-type gate needs.
   * <p>
   * What cannot be narrowed to one kind of write (a write procedure, a call of a function that may run a body of its own) is
   * added as every data write: a gate must never read a statement as allowed to do less than it can.
   * Defaults to nothing for non-query (control/admin/DDL/session) statements. A statement type that can run a write
   * overrides it: for one that does not, the operation types fall back to every data write only when the statement is not
   * read-only and declares nothing at all.
   *
   * @param operations the set the write operation types are added to
   */
  default void collectWriteOperations(final Set<OperationType> operations) {
    // Nothing to add: a statement that does not run queries has no clause that writes
  }

  /**
   * The kinds of operation this statement can run, as an operation-type gate reads them: {@link OperationType#READ} for a statement
   * that only reads, and for the server-control statements (transaction control and session management), which read and write no
   * data of their own and whose wrapped work is gated by its own types; otherwise every kind of write the whole clause tree can run
   * ({@link #collectWriteOperations}). A statement that is not read-only and declares no write at all is every data write.
   * <p>
   * Statements that are not queries override it: a user-management statement is {@link OperationType#ADMIN}, a schema statement
   * {@link OperationType#SCHEMA}. The statement a procedure runs from a text of its own ({@code apoc.do.when}) is asked the same
   * question, so what such a call needs is what that statement needs.
   *
   * @return the non-empty set of operation types
   */
  default Set<OperationType> getOperationTypes() {
    // Server-control statements read and write no data themselves; the writes they wrap are gated by their own operation types.
    // They must not be classified as ADMIN (that would lock them behind the MCP admin flag and stop a write-capable agent from
    // committing its own writes). This permission axis is independent of isReadOnly()/HA routing - see isServerControlStatement() -
    // so this check stays ahead of the isReadOnly()/write-detection fallback below to avoid the write-set misclassification.
    if (isServerControlStatement() || isReadOnly())
      return CollectionUtils.singletonSet(OperationType.READ);

    final EnumSet<OperationType> operations = EnumSet.noneOf(OperationType.class);
    collectWriteOperations(operations);
    if (operations.isEmpty())
      return Set.of(OperationType.CREATE, OperationType.UPDATE, OperationType.DELETE);
    return Set.copyOf(operations);
  }

  /**
   * Returns the ORDER BY clause if present.
   * Defaults to null for non-query (control/admin/DDL/session) statements.
   *
   * @return ORDER BY clause or null
   */
  default OrderByClause getOrderByClause() {
    return null;
  }

  /**
   * Returns the SKIP value if present.
   * Defaults to null for non-query (control/admin/DDL/session) statements.
   *
   * @return SKIP value or null
   */
  default Expression getSkip() {
    return null;
  }

  /**
   * Returns the LIMIT value if present.
   * Defaults to null for non-query (control/admin/DDL/session) statements.
   *
   * @return LIMIT value or null
   */
  default Expression getLimit() {
    return null;
  }

  /**
   * Returns the CREATE clause if present.
   * Defaults to null for non-query (control/admin/DDL/session) statements.
   *
   * @return CREATE clause or null
   */
  default CreateClause getCreateClause() {
    return null;
  }

  /**
   * Returns the SET clause if present.
   * Defaults to null for non-query (control/admin/DDL/session) statements.
   *
   * @return SET clause or null
   */
  default SetClause getSetClause() {
    return null;
  }

  /**
   * Returns the DELETE clause if present.
   * Defaults to null for non-query (control/admin/DDL/session) statements.
   *
   * @return DELETE clause or null
   */
  default DeleteClause getDeleteClause() {
    return null;
  }

  /**
   * Returns the MERGE clause if present.
   * Defaults to null for non-query (control/admin/DDL/session) statements.
   *
   * @return MERGE clause or null
   */
  default MergeClause getMergeClause() {
    return null;
  }

  /**
   * Returns the UNWIND clauses if present.
   * Defaults to an empty list for non-query (control/admin/DDL/session) statements.
   *
   * @return list of UNWIND clauses (may be empty)
   */
  default List<UnwindClause> getUnwindClauses() {
    return List.of();
  }

  /**
   * Returns the WITH clauses if present.
   * WITH clauses enable query chaining by projecting and transforming results.
   * Defaults to an empty list for non-query (control/admin/DDL/session) statements.
   *
   * @return list of WITH clauses (may be empty)
   */
  default List<WithClause> getWithClauses() {
    return List.of();
  }

  /**
   * Returns all clauses in the order they appear in the query.
   * This is essential for queries like UNWIND...MATCH where clause order matters.
   *
   * @return list of clause entries in order (may be empty)
   */
  default List<ClauseEntry> getClausesInOrder() {
    return List.of();
  }

  /**
   * Returns the CALL clauses if present.
   * CALL clauses invoke procedures/functions.
   *
   * @return list of CALL clauses (may be empty)
   */
  default List<CallClause> getCallClauses() {
    return List.of();
  }

  /**
   * Returns the REMOVE clauses if present.
   * REMOVE clauses remove properties from nodes/edges or labels from nodes.
   *
   * @return list of REMOVE clauses (may be empty)
   */
  default List<RemoveClause> getRemoveClauses() {
    return List.of();
  }

  /**
   * Returns true if any MATCH clause contains a variable-length path pattern.
   * Pre-computed at parse time to avoid scanning on every execution.
   */
  default boolean hasVariableLengthPath() {
    return false;
  }

  /**
   * Returns true if UNWIND appears before MATCH in clause order.
   * Pre-computed at parse time to avoid scanning on every execution.
   */
  default boolean hasUnwindBeforeMatch() {
    return false;
  }

  /**
   * Returns true if WITH appears before MATCH in clause order.
   * Pre-computed at parse time to avoid scanning on every execution.
   */
  default boolean hasWithBeforeMatch() {
    return false;
  }

  /**
   * Returns true if the query contains a CALL subquery clause.
   * Pre-computed at parse time to avoid scanning on every execution.
   */
  default boolean hasSubquery() {
    return false;
  }

  /**
   * Returns true if the statement calls a procedure that commits batches of its own ({@link CypherProcedure#commitsInBatches()}): like
   * {@code CALL { ... } IN TRANSACTIONS}, it cannot be re-run as a whole once a batch has committed.
   */
  default boolean hasBatchCommittingProcedure() {
    for (final CallClause call : getCallClauses()) {
      final CypherProcedure procedure = call.resolveProcedure();
      if (procedure != null && procedure.commitsInBatches())
        return true;
    }
    for (final ClauseEntry entry : getClausesInOrder())
      if (entry.getType() == ClauseEntry.ClauseType.SUBQUERY) {
        final SubqueryClause subquery = entry.getTypedClause();
        if (subquery.getInnerStatement() != null && subquery.getInnerStatement().hasBatchCommittingProcedure())
          return true;
      }
    return false;
  }

  /**
   * Returns true if a {@code CALL { ... } IN TRANSACTIONS} appears anywhere in the statement, nested subqueries included:
   * its batches commit on their own, so the statement cannot be re-run as a whole once one has (issue #10190).
   */
  default boolean hasSubqueryInTransactions() {
    for (final ClauseEntry entry : getClausesInOrder())
      if (entry.getType() == ClauseEntry.ClauseType.SUBQUERY) {
        final SubqueryClause subquery = entry.getTypedClause();
        if (subquery.isInTransactions()
            || (subquery.getInnerStatement() != null && subquery.getInnerStatement().hasSubqueryInTransactions()))
          return true;
      }
    return false;
  }

  /**
   * Returns true if any write clause (CREATE, MERGE, SET, DELETE, REMOVE, FOREACH)
   * appears before a MATCH in clause order. Used to disable the optimizer fast path
   * for those queries, because that path executes MATCH first via the physical plan
   * and chains writes afterwards, breaking same-statement write-then-read visibility.
   * Pre-computed at parse time to avoid scanning on every execution.
   */
  default boolean hasWriteBeforeMatch() {
    return false;
  }

  /**
   * Returns true when the query terminates with a GQL FINISH clause (issue #3365 section 1.3).
   * A query with FINISH never returns rows, even when MATCH would otherwise produce results.
   */
  default boolean hasFinishClause() {
    return false;
  }

  /**
   * Returns true when this is a server/session control statement (transaction control such as
   * {@code START TRANSACTION}/{@code COMMIT}/{@code ROLLBACK}, or session management such as
   * {@code SESSION SET}/{@code RESET}/{@code CLOSE}).
   * <p>
   * These statements sit on two deliberately decoupled axes, which this single predicate names so the
   * split no longer needs parallel comments at each call site (issue #4505):
   * <ul>
   *   <li>{@link #isReadOnly()} returns {@code false}, so they are <em>not</em> idempotent: HA routes them
   *       to the leader and Bolt sends them through {@code command()} (the only path that dispatches them).</li>
   *   <li>They read and write no data of their own, so the MCP permission axis
   *       ({@code OpenCypherQueryEngine.getOperationTypes()}) gates them as least-privilege
   *       {@code OperationType.READ}; the work they wrap is gated separately by its own operation types.</li>
   * </ul>
   *
   * @return true for transaction-control / session-management statements, false otherwise
   */
  default boolean isServerControlStatement() {
    return false;
  }

  /**
   * The variable names this statement could read, for a caller that has to know whether it is correlated to
   * something it is about to ignore.
   * <p>
   * Asked once per <b>statement</b>, not once per row: the AST is immutable and shared, while the plan that runs a
   * subquery body is rebuilt for every outer row. {@link SimpleCypherStatement} memoizes it for that reason; the
   * default here answers "unknown", which every caller must read as "every name is referenced" (issue #5686).
   * <p>
   * {@link SimpleCypherStatement} is the only implementation that overrides it, so a {@link UnionStatement} body
   * permanently answers "unknown" and never recovers a push-down. That costs nothing today - both push-downs need a
   * single {@code MATCH} and a single count item, which no {@code UNION} can be - and it is the safe direction, so
   * it is left as the conservative gap it is rather than modelled for a case that cannot arise.
   */
  default CypherReferencedVariables getReferencedVariables() {
    return CypherReferencedVariables.unknown();
  }
}
