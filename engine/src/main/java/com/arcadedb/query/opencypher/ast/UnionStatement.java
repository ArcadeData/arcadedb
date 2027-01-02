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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * AST node representing a UNION query that combines multiple subqueries.
 * <p>
 * Cypher UNION syntax:
 * - UNION: Combines results and removes duplicates
 * - UNION ALL: Combines results without removing duplicates
 * - UNION DISTINCT: Same as UNION (explicit duplicate removal)
 * <p>
 * Example:
 * <pre>
 * MATCH (n:Person) RETURN n.name AS name
 * UNION
 * MATCH (n:Company) RETURN n.name AS name
 * </pre>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class UnionStatement implements CypherStatement {
  private final List<CypherStatement> queries;
  private final List<Boolean>         unionAllFlags; // true = UNION ALL, false = UNION (DISTINCT)

  /**
   * Creates a new UnionStatement.
   *
   * @param queries       the list of queries to combine (must have at least 2)
   * @param unionAllFlags flags indicating whether each union is ALL (no dedup) or not
   *                      The list has size = queries.size() - 1
   *                      unionAllFlags[i] corresponds to the union between queries[i] and queries[i+1]
   */
  public UnionStatement(final List<CypherStatement> queries, final List<Boolean> unionAllFlags) {
    if (queries == null || queries.size() < 2)
      throw new IllegalArgumentException("UNION requires at least 2 queries");
    if (unionAllFlags == null || unionAllFlags.size() != queries.size() - 1)
      throw new IllegalArgumentException("unionAllFlags must have size = queries.size() - 1");

    this.queries = new ArrayList<>(queries);
    this.unionAllFlags = new ArrayList<>(unionAllFlags);
  }

  /**
   * Returns all queries in the UNION.
   */
  public List<CypherStatement> getQueries() {
    return queries;
  }

  /**
   * Returns the single queries of the UNION in the order they are written, at any depth: a branch can be a braced UNION itself
   * ({@code { RETURN 1 AS i UNION ALL RETURN 2 AS i } UNION RETURN 3 AS i}), which has no clauses of its own and stands for the
   * queries it combines (issue #16026). For a question that is about what a branch says, whichever UNION it belongs to; how the
   * rows combine is only told by {@link #getQueries()}.
   */
  public List<CypherStatement> getLeafQueries() {
    final List<CypherStatement> leaves = new ArrayList<>(queries.size());
    collectLeafQueries(leaves);
    return leaves;
  }

  @Override
  public List<NodePattern> getNodesWithRowIndependentLabels() {
    List<NodePattern> found = List.of();
    for (final CypherStatement query : queries) {
      final List<NodePattern> ofQuery = query.getNodesWithRowIndependentLabels();
      if (found.isEmpty())
        found = ofQuery;
      else if (!ofQuery.isEmpty()) {
        found = new ArrayList<>(found);
        found.addAll(ofQuery);
      }
    }
    return found;
  }

  @Override
  public boolean hasLabelsOfTheRun() {
    for (final CypherStatement query : queries)
      if (query.hasLabelsOfTheRun())
        return true;
    return false;
  }

  private void collectLeafQueries(final List<CypherStatement> leaves) {
    for (final CypherStatement query : queries)
      if (query instanceof UnionStatement nested)
        nested.collectLeafQueries(leaves);
      else
        leaves.add(query);
  }

  /**
   * Whether a branch other than {@code branch} writes (issue #15961). The branches run one after the other, and the rows of an
   * earlier one are read after a later one has written: their nodes must hold what the branch read, and not look their records up
   * then. Where the branches are planned before the first one runs, a later one must not be planned over what an earlier one is
   * about to change either.
   */
  public boolean anotherBranchWrites(final CypherStatement branch) {
    for (final CypherStatement other : queries)
      if (other != branch && !other.isReadOnly()) // NOPMD: by identity, the same text may be written twice
        return true;
    return false;
  }

  /**
   * The position of the last branch that writes, or 0 when none does: the rows of the branches before it are read after a write that
   * comes later than them (issue #16027).
   */
  public int lastWritingBranch() {
    for (int i = queries.size() - 1; i > 0; i--)
      if (!queries.get(i).isReadOnly())
        return i;
    return 0;
  }

  /**
   * Returns the UNION ALL flags.
   * unionAllFlags[i] is true if the union between queries[i] and queries[i+1] is UNION ALL.
   */
  public List<Boolean> getUnionAllFlags() {
    return unionAllFlags;
  }

  /**
   * Returns true if all unions are UNION ALL (no deduplication needed).
   */
  public boolean isAllUnionAll() {
    for (final Boolean flag : unionAllFlags)
      if (!flag)
        return false;
    return true;
  }

  /**
   * Returns the first query (used for determining column structure).
   */
  public CypherStatement getFirstQuery() {
    return queries.get(0);
  }

  // UNION inherits read-only status from all subqueries

  @Override
  public boolean isReadOnly() {
    for (final CypherStatement query : queries)
      if (!query.isReadOnly())
        return false;
    return true;
  }

  @Override
  public boolean hasUnconfirmedFunctionCall() {
    for (final CypherStatement query : queries)
      if (query.hasUnconfirmedFunctionCall())
        return true;
    return false;
  }

  @Override
  public boolean hasBatchCommittingProcedure() {
    for (final CypherStatement query : queries)
      if (query.hasBatchCommittingProcedure())
        return true;
    return false;
  }

  @Override
  public boolean hasSubqueryInTransactions() {
    for (final CypherStatement query : queries)
      if (query.hasSubqueryInTransactions())
        return true;
    return false;
  }

  /**
   * A UNION has no {@code MATCH} of its own - each branch has its own, and they can differ (issue #5671):
   * {@code MATCH (a:P) RETURN a.x AS c UNION MATCH q = (m:P)-->() RETURN q.name AS c} has two entirely different
   * match shapes, and answering with branch 1's would silently drop branch 2's. Every caller that needs to know
   * what a branch matches must go through {@link #getQueries()} and decide what a union means for its purpose -
   * exactly what {@link com.arcadedb.query.opencypher.parser.CypherExpressionWalker} already does by walking each
   * branch as a nested statement in its own right.
   *
   * @throws UnsupportedOperationException always
   */
  @Override
  public List<MatchClause> getMatchClauses() {
    throw new UnsupportedOperationException(
        "UnionStatement has no single MATCH clause list: branches can differ. Use getQueries() and inspect each branch.");
  }

  /**
   * @throws UnsupportedOperationException always, for the reason documented on {@link #getMatchClauses()}
   */
  @Override
  public WhereClause getWhereClause() {
    throw new UnsupportedOperationException(
        "UnionStatement has no single WHERE clause: branches can differ. Use getQueries() and inspect each branch.");
  }

  /**
   * Unlike the other clause accessors, this one is safe to answer from the first branch: {@code validateUnion}
   * enforces {@code DifferentColumnsInUnion}, so every branch is required to project the same return column
   * names, which makes branch 1's column names the union's column names.
   */
  @Override
  public ReturnClause getReturnClause() {
    return queries.getFirst().getReturnClause();
  }

  @Override
  public boolean hasCreate() {
    for (final CypherStatement query : queries)
      if (query.hasCreate())
        return true;
    return false;
  }

  @Override
  public boolean hasMerge() {
    for (final CypherStatement query : queries)
      if (query.hasMerge())
        return true;
    return false;
  }

  @Override
  public boolean hasDelete() {
    for (final CypherStatement query : queries)
      if (query.hasDelete())
        return true;
    return false;
  }

  @Override
  public boolean hasSet() {
    for (final CypherStatement query : queries)
      if (query.hasSet())
        return true;
    return false;
  }

  @Override
  public boolean hasRemove() {
    for (final CypherStatement query : queries)
      if (query.hasRemove())
        return true;
    return false;
  }

  @Override
  public boolean hasSchemaProcedureCall() {
    for (final CypherStatement query : queries)
      if (query.hasSchemaProcedureCall())
        return true;
    return false;
  }

  /** The writes of every branch, the ones nested in a branch's subqueries and {@code FOREACH} bodies included. */
  @Override
  public void collectWriteOperations(final Set<OperationType> operations) {
    for (final CypherStatement query : queries)
      query.collectWriteOperations(operations);
  }

  @Override
  public OrderByClause getOrderByClause() {
    // For UNION, ORDER BY applies to the final result
    // Currently we don't support ORDER BY after UNION in the grammar
    return null;
  }

  @Override
  public Expression getSkip() {
    return null;
  }

  @Override
  public Expression getLimit() {
    return null;
  }

  /**
   * @throws UnsupportedOperationException always, for the reason documented on {@link #getMatchClauses()}
   */
  @Override
  public CreateClause getCreateClause() {
    throw new UnsupportedOperationException(
        "UnionStatement has no single CREATE clause: branches can differ. Use getQueries() and inspect each branch.");
  }

  /**
   * @throws UnsupportedOperationException always, for the reason documented on {@link #getMatchClauses()}
   */
  @Override
  public SetClause getSetClause() {
    throw new UnsupportedOperationException(
        "UnionStatement has no single SET clause: branches can differ. Use getQueries() and inspect each branch, "
            + "or hasSet() for the aggregated presence check.");
  }

  /**
   * @throws UnsupportedOperationException always, for the reason documented on {@link #getMatchClauses()}
   */
  @Override
  public DeleteClause getDeleteClause() {
    throw new UnsupportedOperationException(
        "UnionStatement has no single DELETE clause: branches can differ. Use getQueries() and inspect each branch.");
  }

  /**
   * @throws UnsupportedOperationException always, for the reason documented on {@link #getMatchClauses()}
   */
  @Override
  public MergeClause getMergeClause() {
    throw new UnsupportedOperationException(
        "UnionStatement has no single MERGE clause: branches can differ. Use getQueries() and inspect each branch.");
  }

  /**
   * @throws UnsupportedOperationException always, for the reason documented on {@link #getMatchClauses()}
   */
  @Override
  public List<UnwindClause> getUnwindClauses() {
    throw new UnsupportedOperationException(
        "UnionStatement has no single UNWIND clause list: branches can differ. Use getQueries() and inspect each branch.");
  }

  /**
   * @throws UnsupportedOperationException always, for the reason documented on {@link #getMatchClauses()}
   */
  @Override
  public List<WithClause> getWithClauses() {
    throw new UnsupportedOperationException(
        "UnionStatement has no single WITH clause list: branches can differ. Use getQueries() and inspect each branch.");
  }

  /**
   * @throws UnsupportedOperationException always, for the reason documented on {@link #getMatchClauses()}
   */
  @Override
  public List<ClauseEntry> getClausesInOrder() {
    throw new UnsupportedOperationException(
        "UnionStatement has no single ordered clause list: branches can differ. Use getQueries() and inspect each branch.");
  }
}
