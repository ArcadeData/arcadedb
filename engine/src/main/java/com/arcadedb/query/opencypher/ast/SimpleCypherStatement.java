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

import com.arcadedb.function.CypherBuiltinFunctions;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.opencypher.executor.RowIndependentValues;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Simple implementation of CypherStatement for Phase 1.
 * This is a basic implementation to get the module compiling.
 * Will be replaced with full ANTLR-based implementation in later phases.
 */
public class SimpleCypherStatement implements CypherStatement {
  private final String             originalQuery;
  private final List<MatchClause>  matchClauses;
  private final WhereClause        whereClause;
  private final ReturnClause       returnClause;
  private final OrderByClause      orderByClause;
  private final Expression          skip;
  private final Expression          limit;
  private final CreateClause       createClause;
  private final SetClause          setClause;
  private final DeleteClause       deleteClause;
  private final MergeClause        mergeClause;
  private final List<UnwindClause> unwindClauses;
  private final List<WithClause>   withClauses;
  private final List<CallClause>   callClauses;
  private final List<RemoveClause> removeClauses;
  private final List<ClauseEntry>  clausesInOrder;
  private final boolean            hasCreate;
  private final boolean            hasMerge;
  private final boolean            hasDelete;
  private final boolean            hasRemove;
  private final boolean            hasUnresolvedFunctionCall;
  private final boolean            readOnly;
  private final boolean            hasVariableLengthPath;
  private final List<NodePattern> nodesWithRowIndependentLabels;
  private final boolean labelsOfTheRun;
  private final boolean            hasUnwindBeforeMatch;
  private final boolean            hasWithBeforeMatch;
  private final boolean            hasSubquery;
  private final boolean            hasWriteBeforeMatch;
  private final boolean            hasFinishClause;

  // Set by the parser before the statement is handed out, see getTextLength()
  private int textLength;

  private volatile CypherReferencedVariables referencedVariables;
  private volatile CypherStatement           countPushDownForm;

  public SimpleCypherStatement(final String originalQuery, final List<MatchClause> matchClauses,
                               final WhereClause whereClause, final ReturnClause returnClause,
                               final boolean hasCreate, final boolean hasMerge,
                               final boolean hasDelete) {
    this(originalQuery, matchClauses, whereClause, returnClause, null, null, null, null, null, null, null, null, null
        , null,
        hasCreate, hasMerge, hasDelete);
  }

  public SimpleCypherStatement(final String originalQuery, final List<MatchClause> matchClauses,
                               final WhereClause whereClause, final ReturnClause returnClause,
                               final OrderByClause orderByClause,
                               final Expression skip, final Expression limit, final boolean hasCreate,
                               final boolean hasMerge, final boolean hasDelete) {
    this(originalQuery, matchClauses, whereClause, returnClause, orderByClause, skip, limit, null, null, null, null,
        null, null, null,
        hasCreate, hasMerge, hasDelete);
  }

  public SimpleCypherStatement(final String originalQuery, final List<MatchClause> matchClauses,
                               final WhereClause whereClause, final ReturnClause returnClause,
                               final OrderByClause orderByClause,
                               final Expression skip, final Expression limit, final CreateClause createClause,
                               final SetClause setClause,
                               final DeleteClause deleteClause, final MergeClause mergeClause,
                               final List<UnwindClause> unwindClauses,
                               final List<WithClause> withClauses,
                               final boolean hasCreate, final boolean hasMerge, final boolean hasDelete) {
    this(originalQuery, matchClauses, whereClause, returnClause, orderByClause, skip, limit, createClause, setClause,
        deleteClause, mergeClause, unwindClauses, withClauses, null, hasCreate, hasMerge, hasDelete);
  }

  public SimpleCypherStatement(final String originalQuery, final List<MatchClause> matchClauses,
                               final WhereClause whereClause, final ReturnClause returnClause,
                               final OrderByClause orderByClause,
                               final Expression skip, final Expression limit, final CreateClause createClause,
                               final SetClause setClause,
                               final DeleteClause deleteClause, final MergeClause mergeClause,
                               final List<UnwindClause> unwindClauses,
                               final List<WithClause> withClauses, final List<ClauseEntry> clausesInOrder,
                               final boolean hasCreate, final boolean hasMerge, final boolean hasDelete) {
    this(originalQuery, matchClauses, whereClause, returnClause, orderByClause, skip, limit, createClause, setClause,
        deleteClause, mergeClause, unwindClauses, withClauses, null, clausesInOrder, hasCreate, hasMerge, hasDelete);
  }

  public SimpleCypherStatement(final String originalQuery, final List<MatchClause> matchClauses,
                               final WhereClause whereClause, final ReturnClause returnClause,
                               final OrderByClause orderByClause,
                               final Expression skip, final Expression limit, final CreateClause createClause,
                               final SetClause setClause,
                               final DeleteClause deleteClause, final MergeClause mergeClause,
                               final List<UnwindClause> unwindClauses,
                               final List<WithClause> withClauses, final List<CallClause> callClauses,
                               final List<ClauseEntry> clausesInOrder,
                               final boolean hasCreate, final boolean hasMerge, final boolean hasDelete) {
    this(originalQuery, matchClauses, whereClause, returnClause, orderByClause, skip, limit, createClause, setClause,
        deleteClause, mergeClause, unwindClauses, withClauses, callClauses, null, clausesInOrder,
        hasCreate, hasMerge, hasDelete, false);
  }

  public SimpleCypherStatement(final String originalQuery, final List<MatchClause> matchClauses,
                               final WhereClause whereClause, final ReturnClause returnClause,
                               final OrderByClause orderByClause,
                               final Expression skip, final Expression limit, final CreateClause createClause,
                               final SetClause setClause,
                               final DeleteClause deleteClause, final MergeClause mergeClause,
                               final List<UnwindClause> unwindClauses,
                               final List<WithClause> withClauses, final List<CallClause> callClauses,
                               final List<RemoveClause> removeClauses,
                               final List<ClauseEntry> clausesInOrder,
                               final boolean hasCreate, final boolean hasMerge, final boolean hasDelete,
                               final boolean hasRemove) {
    this.originalQuery = originalQuery;
    this.matchClauses = matchClauses != null ? matchClauses : new ArrayList<>();
    this.whereClause = whereClause;
    this.returnClause = returnClause;
    this.orderByClause = orderByClause;
    this.skip = skip;
    this.limit = limit;
    this.createClause = createClause;
    this.setClause = setClause;
    this.deleteClause = deleteClause;
    this.mergeClause = mergeClause;
    this.unwindClauses = unwindClauses != null ? unwindClauses : new ArrayList<>();
    this.withClauses = withClauses != null ? withClauses : new ArrayList<>();
    this.callClauses = callClauses != null ? callClauses : new ArrayList<>();
    this.removeClauses = removeClauses != null ? removeClauses : new ArrayList<>();
    this.clausesInOrder = clausesInOrder != null ? clausesInOrder : new ArrayList<>();
    this.hasCreate = hasCreate;
    this.hasMerge = hasMerge;
    this.hasDelete = hasDelete;
    this.hasRemove = hasRemove;
    final boolean hasForeach = this.clausesInOrder.stream().anyMatch(c -> c.getType() == ClauseEntry.ClauseType.FOREACH);
    final boolean writeSubquery = anyWriteSubquery(this.clausesInOrder);
    final boolean writeProcedureCall = anyWriteProcedureCall(this.callClauses);
    this.hasUnresolvedFunctionCall = anyUnresolvedFunctionCall(this);
    this.readOnly = !hasCreate && !hasMerge && !hasDelete && !hasRemove && !hasForeach
        && (setClause == null || setClause.isEmpty()) && !writeSubquery && !writeProcedureCall && !hasUnresolvedFunctionCall;

    // Pre-compute flags used by CypherExecutionPlan.execute() to avoid repeated clause scanning
    this.hasVariableLengthPath = computeHasVariableLengthPath();
    this.nodesWithRowIndependentLabels = computeNodesWithRowIndependentLabels();
    this.labelsOfTheRun = computeHasLabelsOfTheRun();
    this.hasUnwindBeforeMatch = computeHasClauseBeforeMatch(ClauseEntry.ClauseType.UNWIND);
    this.hasWithBeforeMatch = computeHasClauseBeforeMatch(ClauseEntry.ClauseType.WITH);
    this.hasSubquery = computeHasSubquery();
    this.hasWriteBeforeMatch = computeHasWriteBeforeMatch();
    this.hasFinishClause = this.clausesInOrder.stream()
        .anyMatch(c -> c.getType() == ClauseEntry.ClauseType.FINISH);
  }

  private List<NodePattern> computeNodesWithRowIndependentLabels() {
    List<NodePattern> found = null;
    for (final MatchClause matchClause : matchClauses)
      if (matchClause.hasPathPatterns())
        for (final PathPattern path : matchClause.getPathPatterns())
          for (final NodePattern node : path.getNodes())
            if (node.hasDynamicLabels() && hasRowIndependentLabels(node)) {
              if (found == null)
                found = new ArrayList<>(2);
              found.add(node);
            }
    return found == null ? List.of() : found;
  }

  private static boolean hasRowIndependentLabels(final NodePattern node) {
    for (final Expression label : node.getDynamicLabels())
      if (!readsNoVariable(label) || !RowIndependentValues.isDeterministic(label) || callsUnresolvedFunction(label)
          || readsTheClockOrTheLine(label))
        return false;
    return true;
  }

  private boolean computeHasLabelsOfTheRun() {
    for (final MatchClause matchClause : matchClauses)
      if (matchClause.hasPathPatterns())
        for (final PathPattern path : matchClause.getPathPatterns())
          for (final NodePattern node : path.getNodes())
            if (node.hasDynamicLabels() && !hasRowIndependentLabels(node) && node.getDynamicLabels().stream()
                .allMatch(SimpleCypherStatement::readsNoVariable))
              return true;
    return false;
  }

  /** Whether the expression reads no variable of the row: a name that a comprehension or a reduce() inside it binds is its own. */
  private static boolean readsNoVariable(final Expression expression) {
    final CypherReferencedVariables read = CypherReferencedVariables.freeOf(expression);
    return read.isComplete() && read.getNames().isEmpty();
  }

  /**
   * Whether the expression may read the clock of the statement, which starts when the statement runs and not when it is planned. The
   * temporal functions do when a part of the instant is not given, so a call of any of them counts. Or whether it reads the line of a LOAD
   * CSV, which belongs to the row and has no variable.
   */
  private static boolean readsTheClockOrTheLine(final Expression expression) {
    final boolean[] found = new boolean[1];
    CypherExpressionWalker.walk(expression, new CypherExpressionWalker.Visitor() {
      @Override
      public void visit(final Expression node) {
        if (node instanceof FunctionCallExpression call)
          found[0] |= isTemporalFunction(call.getFunctionName()) || isFunctionOfTheLine(call.getFunctionName());
      }
    });
    return found[0];
  }

  private static boolean isFunctionOfTheLine(final String functionName) {
    return "linenumber".equalsIgnoreCase(functionName) || "file".equalsIgnoreCase(functionName);
  }

  private static boolean isTemporalFunction(final String functionName) {
    final String name = functionName.toLowerCase(Locale.ROOT);
    final int dot = name.indexOf('.');
    return switch (dot < 0 ? name : name.substring(0, dot)) {
      case "date", "time", "zoned_time", "localtime", "local_time", "datetime", "zoned_datetime", "localdatetime", "local_datetime",
          "timestamp" -> true;
      default -> false;
    };
  }

  @Override
  public boolean hasLabelsOfTheRun() {
    return labelsOfTheRun;
  }

  @Override
  public List<NodePattern> getNodesWithRowIndependentLabels() {
    return nodesWithRowIndependentLabels;
  }

  private boolean computeHasWriteBeforeMatch() {
    if (clausesInOrder == null || clausesInOrder.isEmpty())
      // Legacy constructors don't populate clausesInOrder. When both writes and MATCH coexist,
      // the order is unknown - conservatively disable the optimizer fast path so write-then-read
      // visibility is preserved. Mirrors the fallback in computeHasClauseBeforeMatch.
      return !readOnly && !matchClauses.isEmpty();
    int firstWriteOrder = Integer.MAX_VALUE;
    int firstMatchOrder = Integer.MAX_VALUE;
    for (final ClauseEntry entry : clausesInOrder) {
      final ClauseEntry.ClauseType t = entry.getType();
      if (t == ClauseEntry.ClauseType.CREATE
          || t == ClauseEntry.ClauseType.MERGE
          || t == ClauseEntry.ClauseType.SET
          || t == ClauseEntry.ClauseType.DELETE
          || t == ClauseEntry.ClauseType.REMOVE
          || t == ClauseEntry.ClauseType.FOREACH)
        firstWriteOrder = Math.min(firstWriteOrder, entry.getOrder());
      else if (t == ClauseEntry.ClauseType.MATCH)
        firstMatchOrder = Math.min(firstMatchOrder, entry.getOrder());
    }
    return firstWriteOrder < firstMatchOrder;
  }

  private boolean computeHasVariableLengthPath() {
    if (matchClauses == null)
      return false;
    for (final MatchClause matchClause : matchClauses)
      for (final PathPattern path : matchClause.getPathPatterns())
        for (int i = 0; i < path.getRelationshipCount(); i++)
          if (path.getRelationship(i).isVariableLength())
            return true;
    return false;
  }

  private boolean computeHasClauseBeforeMatch(final ClauseEntry.ClauseType clauseType) {
    if (clausesInOrder == null || clausesInOrder.isEmpty()) {
      if (clauseType == ClauseEntry.ClauseType.UNWIND)
        return !unwindClauses.isEmpty() && !matchClauses.isEmpty();
      if (clauseType == ClauseEntry.ClauseType.WITH)
        return !withClauses.isEmpty() && !matchClauses.isEmpty();
      return false;
    }
    int firstClauseOrder = Integer.MAX_VALUE;
    int firstMatchOrder = Integer.MAX_VALUE;
    for (final ClauseEntry entry : clausesInOrder) {
      if (entry.getType() == clauseType)
        firstClauseOrder = Math.min(firstClauseOrder, entry.getOrder());
      else if (entry.getType() == ClauseEntry.ClauseType.MATCH)
        firstMatchOrder = Math.min(firstMatchOrder, entry.getOrder());
    }
    return firstClauseOrder < firstMatchOrder;
  }

  private boolean computeHasSubquery() {
    if (clausesInOrder == null || clausesInOrder.isEmpty())
      return false;
    for (final ClauseEntry entry : clausesInOrder)
      if (entry.getType() == ClauseEntry.ClauseType.SUBQUERY)
        return true;
    return false;
  }

  /**
   * Returns {@code true} when any {@code CALL { ... }} subquery in this statement contains write
   * operations. Writes happening inside a CALL must mark the outer statement as non-read-only so
   * that {@link com.arcadedb.query.opencypher.executor.CypherExecutionPlan#execute} eagerly drains
   * the result set (forcing the side effects to commit) and suppresses output when the outer query
   * has no RETURN clause, matching Neo4j semantics. See issue #4191.
   */
  private static boolean anyWriteSubquery(final List<ClauseEntry> entries) {
    if (entries == null || entries.isEmpty())
      return false;
    for (final ClauseEntry entry : entries) {
      if (entry.getType() != ClauseEntry.ClauseType.SUBQUERY)
        continue;
      final SubqueryClause sub = entry.getTypedClause();
      final CypherStatement inner = sub.getInnerStatement();
      if (inner != null && !inner.isReadOnly())
        return true;
    }
    return false;
  }

  /**
   * Returns {@code true} when any top-level {@code CALL} in this statement targets a registered write
   * {@link CypherProcedure}. Without this, {@code CALL merge.node(...) YIELD node RETURN node} - a statement with
   * no CREATE/SET/MERGE/DELETE/REMOVE/FOREACH clause of its own - classified as read-only, and that flag is what
   * {@code OpenCypherQueryEngine.executionDatabase()} uses to pick between the raw database instance and the
   * Raft-aware wrapper. On HA the raw instance commits pages locally without proposing them to Raft, and a
   * follower runs the statement locally instead of forwarding it to the leader, because the same flag backs
   * {@code analyze().isIdempotent()}. Harmless until #6073 gave {@code CallStep} an auto-commit; live since.
   * See issue #6094, and #5492/#5655 for the same failure class on other write steps.
   * <p>
   * A {@code CALL} nested in a {@code CALL { ... }} subquery is already covered: {@link #anyWriteSubquery}
   * recurses through the inner statement's own {@code isReadOnly()}, which now accounts for this.
   * <p>
   * A name that resolves to no registered procedure falls through {@link #isConfirmedPureFunctionName} - the same
   * check an expression-position call goes through (issue #6418) - because {@code CallStep} resolves a CALL target
   * through the identical chain: {@link CypherProcedureRegistry}, then {@link CypherFunctionRegistry}, then a
   * {@code DEFINE FUNCTION} custom adapter for a dotted name, then the built-in SQL fallback. The registry lookup
   * is a static case-insensitive map read that also strips the {@code apoc.} prefix, so both spellings of one
   * procedure classify identically, and it costs nothing at execution time: this runs once per parse, and parsed
   * statements are cached per query text.
   */
  private static boolean anyWriteProcedureCall(final List<CallClause> calls) {
    if (calls.isEmpty())
      return false;
    for (final CallClause call : calls)
      if (isWriteProcedureCall(call))
        return true;
    return false;
  }

  /**
   * Whether one {@code CALL} can modify the database, resolved the same way {@link #anyWriteProcedureCall} needs it
   * and the query planner does: the planner plants an eager read/write barrier ahead of a write procedure whose
   * writes an upstream pattern could otherwise re-read (issue #7171), and it must classify a call exactly as the
   * read-only flag above does or the two disagree about the same statement.
   */
  public static boolean isWriteProcedureCall(final CallClause call) {
    final CypherProcedure procedure = call.resolveProcedure();
    if (procedure != null)
      // A per-call refinement may only narrow, so a procedure that never writes needs no second look.
      return procedure.isWriteProcedure() && procedure.isWriteProcedure(literalArguments(call));
    return !isConfirmedPureFunctionName(call.getProcedureName());
  }

  /**
   * The constant value of every argument at a call site, with {@code null} wherever the parser produced anything
   * other than a literal (a parameter, a variable, a computed expression). Fed to
   * {@link CypherProcedure#isWriteProcedure(Object[])} so a procedure whose behaviour depends on its arguments -
   * {@code apoc.do.when} runs caller-supplied query strings - can classify one particular call rather than being
   * pinned to the conservative answer it must give for the procedure as a whole.
   */
  private static Object[] literalArguments(final CallClause call) {
    final List<Expression> arguments = call.getArguments();
    final Object[] values = new Object[arguments.size()];
    for (int i = 0; i < values.length; i++)
      if (arguments.get(i) instanceof LiteralExpression literal)
        values[i] = literal.getValue();
    return values;
  }

  /** Explicit access to a built-in SQL function, e.g. {@code RETURN sql.abs(-1)} - always closed and pure. */
  private static final String SQL_FUNCTION_PREFIX = "sql.";

  /**
   * Returns {@code true} when {@code rawName} is confirmed, without any database access, to be unable to resolve to
   * a schema-registered {@code DEFINE FUNCTION} body - the gap issue #6418 is about, reachable both from a CALL
   * clause target ({@link #anyWriteProcedureCall}) and from a function call in expression position
   * ({@link #anyUnresolvedFunctionCall}), since {@code CallStep} and {@code FunctionCallExpression}'s resolver
   * fall through the identical chain: {@link CypherProcedureRegistry} or {@link CypherFunctionRegistry}, then a
   * {@code DEFINE FUNCTION} custom adapter for a dotted name, then the built-in SQL fallback.
   * <p>
   * {@code CustomFunctionAdapter.getOrCreateCustomFunctionAdapter} - the one and only path from either call shape
   * to a schema-registered function body - refuses outright to build an adapter for a name with no {@code .} in
   * it. So a BARE name, whichever of a function's several underscored or dotted spellings the caller used
   * ({@code count}, {@code vector_distance}, ...), can never reach one and needs no lookup at all; only a DOTTED
   * name needs a further check, since a namespaced built-in ({@code text.*}/{@code map.*}/{@code date.*}/
   * {@code vector.*}/...) is dotted too - and the parser rewrites the underscored {@code vector_norm}/
   * {@code vector_distance} spellings into a dotted SQL bridge name of their own ({@code vector.magnitude},
   * {@code vector.l2Distance}, ...) before a {@link FunctionCallExpression} is ever built, so those two land here
   * as dotted regardless of how the query spelled them. A dotted name is confirmed pure when it is registered in
   * {@link CypherFunctionRegistry}, one of the hardcoded names in {@link CypherBuiltinFunctions}
   * ({@code date.truncate}, {@code point.withinbbox}, ...), explicitly bridged to a built-in SQL function via the
   * {@code sql.} prefix, or - matching {@code CypherFunctionFactory}'s own last resort - a name
   * {@link DefaultSQLFunctionFactory} already answers for directly, unprefixed and unmapped (the vector bridge
   * names above are exactly this case: registered as built-in SQL functions under their dotted names, reached with
   * no {@code sql.} prefix and no {@link CypherFunctionRegistry} entry either). Every other dotted name - a
   * {@code library.function} custom function being the shape #6418 is about, but also a plain typo - is
   * conservatively treated as possibly a write: a false "maybe writes" costs a caller its optimization, a false
   * "definitely read-only" costs correctness (a follower serving a write locally instead of forwarding it to the
   * leader, or {@code SubqueryStep} skipping the refresh #6362 needs), the same asymmetry
   * {@link CypherReferencedVariables} applies to its own "shape not modelled" answer.
   */
  public static boolean isConfirmedPureFunctionName(final String rawName) {
    final String name = rawName.toLowerCase(Locale.ROOT);
    return !name.contains(".") || CypherFunctionRegistry.hasFunction(name) || CypherBuiltinFunctions.isBuiltin(name)
        || name.startsWith(SQL_FUNCTION_PREFIX) || DefaultSQLFunctionFactory.getInstance().hasFunction(name);
  }

  /**
   * Returns {@code true} when the statement calls a function whose write-or-not status cannot be confirmed at parse
   * time - a call in expression position ({@code WITH foo() AS x}, {@code RETURN sql.foo()}, nested inside another
   * expression) that {@link #isConfirmedPureFunctionName} cannot clear. {@code SQLFunctionDefinition.execute} runs
   * a {@code DEFINE FUNCTION} body as a full {@code sqlscript} command that can itself write, so a call reaching
   * one here must not be classified read-only. See issue #6418.
   * <p>
   * Reuses {@link CypherExpressionWalker} - the traversal {@link CypherReferencedVariables} relies on for the same
   * kind of "every expression, wherever it appears" question - rather than a partial recursion of its own, so this
   * reaches {@code WHERE}, {@code SET}, {@code CREATE}/{@code MERGE} inline properties, {@code FOREACH} bodies and
   * nested {@code CALL { }}/{@code EXISTS}/{@code COUNT}/{@code COLLECT} subqueries alike.
   */
  private static boolean anyUnresolvedFunctionCall(final CypherStatement statement) {
    final UnresolvedFunctionCallDetector detector = new UnresolvedFunctionCallDetector();
    CypherExpressionWalker.walk(statement, detector);
    return detector.found;
  }

  /**
   * The same question for one expression that belongs to no clause, such as the {@code WHEN} condition of a conditional query:
   * true when it calls a function whose write-or-not status cannot be confirmed ({@link #isConfirmedPureFunctionName}).
   */
  static boolean callsUnresolvedFunction(final Expression expression) {
    final UnresolvedFunctionCallDetector detector = new UnresolvedFunctionCallDetector();
    CypherExpressionWalker.walk(expression, detector);
    return detector.found;
  }

  private static final class UnresolvedFunctionCallDetector implements CypherExpressionWalker.Visitor {
    private boolean found = false;

    @Override
    public void visit(final Expression expression) {
      if (found || !(expression instanceof FunctionCallExpression call))
        return;

      if (!isConfirmedPureFunctionName(call.getFunctionName()))
        found = true;
    }
  }

  @Override
  public boolean isReadOnly() {
    return readOnly;
  }

  @Override
  public boolean hasUnconfirmedFunctionCall() {
    return hasUnresolvedFunctionCall;
  }

  /**
   * A top-level {@code CALL} of a schema-changing procedure, or one inside a {@code CALL { ... }} subquery (issue #11438).
   * Runs once per analysis of a cached statement, so it is not pre-computed.
   */
  @Override
  public boolean hasSchemaProcedureCall() {
    for (final CallClause call : callClauses) {
      final CypherProcedure procedure = call.resolveProcedure();
      if (procedure != null && procedure.isSchemaProcedure())
        return true;
    }
    for (final ClauseEntry entry : clausesInOrder) {
      if (entry.getType() != ClauseEntry.ClauseType.SUBQUERY)
        continue;
      final SubqueryClause sub = entry.getTypedClause();
      final CypherStatement inner = sub.getInnerStatement();
      if (inner != null && inner.hasSchemaProcedureCall())
        return true;
    }
    return false;
  }

  /**
   * Every kind of write this statement can run, read from the whole clause tree and not only from the top-level flags: a
   * {@code CALL { ... }} subquery and a {@code FOREACH} body are walked, nested ones included, because the statement runs what
   * is written in them whatever the outer clauses are. The same sources that make {@link #isReadOnly()} false are all covered,
   * so a statement that is not read-only never declares less than it does. The top-level flags are read besides the clauses
   * in order because a statement built by one of the shorter constructors carries no clause list.
   * <p>
   * A write procedure, and a call of a function that may run a body of its own, cannot be narrowed to one kind of write: they
   * count as every data write, unless the procedure declares what a call runs ({@link CypherProcedure#collectWriteOperations}:
   * {@code apoc.do.when} declares the types of the statements it runs). A schema-changing procedure is a schema change, as its SQL
   * statement is (issue #11438).
   */
  @Override
  public void collectWriteOperations(final Set<OperationType> operations) {
    if (hasCreate)
      operations.add(OperationType.CREATE);
    if (hasMerge) {
      operations.add(OperationType.CREATE);
      operations.add(OperationType.UPDATE);
    }
    if (hasDelete)
      operations.add(OperationType.DELETE);
    if (hasRemove || hasSet())
      operations.add(OperationType.UPDATE);
    collectWriteOperations(clausesInOrder, operations);
    for (final CallClause call : callClauses)
      collectProcedureCallOperations(call, operations);
    if (hasUnresolvedFunctionCall)
      addEveryDataWrite(operations);
  }

  private static void collectWriteOperations(final List<ClauseEntry> entries, final Set<OperationType> operations) {
    for (final ClauseEntry entry : entries) {
      switch (entry.getType()) {
      case CREATE -> operations.add(OperationType.CREATE);
      case MERGE -> {
        operations.add(OperationType.CREATE);
        operations.add(OperationType.UPDATE);
      }
      case SET -> {
        if (!entry.<SetClause>getTypedClause().isEmpty())
          operations.add(OperationType.UPDATE);
      }
      case REMOVE -> operations.add(OperationType.UPDATE);
      case DELETE -> operations.add(OperationType.DELETE);
      case FOREACH -> collectWriteOperations(entry.<ForeachClause>getTypedClause().getInnerClauses(), operations);
      case SUBQUERY -> collectSubqueryOperations(entry.<SubqueryClause>getTypedClause().getInnerStatement(), operations);
      default -> {
        // The remaining clauses read, or are the CALL ones, which the instance method asks one by one
      }
      }
    }
  }

  private static void collectSubqueryOperations(final CypherStatement inner, final Set<OperationType> operations) {
    if (inner == null)
      return;
    final Set<OperationType> innerOperations = EnumSet.noneOf(OperationType.class);
    inner.collectWriteOperations(innerOperations);
    // A body that writes (it makes the outer statement not read-only) never declares less than one kind of write
    if (innerOperations.isEmpty() && !inner.isReadOnly())
      addEveryDataWrite(innerOperations);
    operations.addAll(innerOperations);
  }

  private static void collectProcedureCallOperations(final CallClause call, final Set<OperationType> operations) {
    final CypherProcedure procedure = call.resolveProcedure();
    if (procedure != null && procedure.isSchemaProcedure())
      operations.add(OperationType.SCHEMA);
    else if (isWriteProcedureCall(call)) {
      if (procedure != null)
        // The procedure says what this call runs: one that runs a statement of its own declares that statement's types
        procedure.collectWriteOperations(call.getArguments(), operations);
      else
        addEveryDataWrite(operations);
    }
  }

  static void addEveryDataWrite(final Set<OperationType> operations) {
    operations.add(OperationType.CREATE);
    operations.add(OperationType.UPDATE);
    operations.add(OperationType.DELETE);
  }

  @Override
  public List<MatchClause> getMatchClauses() {
    return matchClauses;
  }

  @Override
  public WhereClause getWhereClause() {
    return whereClause;
  }

  @Override
  public ReturnClause getReturnClause() {
    return returnClause;
  }

  @Override
  public boolean hasCreate() {
    return hasCreate;
  }

  @Override
  public boolean hasMerge() {
    return hasMerge;
  }

  @Override
  public boolean hasDelete() {
    return hasDelete;
  }

  @Override
  public boolean hasSet() {
    return setClause != null && !setClause.isEmpty();
  }

  @Override
  public boolean hasRemove() {
    return hasRemove;
  }

  @Override
  public OrderByClause getOrderByClause() {
    return orderByClause;
  }

  @Override
  public Expression getSkip() {
    return skip;
  }

  @Override
  public Expression getLimit() {
    return limit;
  }

  @Override
  public CreateClause getCreateClause() {
    return createClause;
  }

  @Override
  public SetClause getSetClause() {
    return setClause;
  }

  @Override
  public DeleteClause getDeleteClause() {
    return deleteClause;
  }

  @Override
  public MergeClause getMergeClause() {
    return mergeClause;
  }

  @Override
  public List<UnwindClause> getUnwindClauses() {
    return unwindClauses;
  }

  @Override
  public List<WithClause> getWithClauses() {
    return withClauses;
  }

  @Override
  public List<ClauseEntry> getClausesInOrder() {
    return clausesInOrder;
  }

  @Override
  public List<CallClause> getCallClauses() {
    return callClauses;
  }

  @Override
  public List<RemoveClause> getRemoveClauses() {
    return removeClauses;
  }

  @Override
  public boolean hasVariableLengthPath() {
    return hasVariableLengthPath;
  }

  @Override
  public boolean hasUnwindBeforeMatch() {
    return hasUnwindBeforeMatch;
  }

  @Override
  public boolean hasWithBeforeMatch() {
    return hasWithBeforeMatch;
  }

  @Override
  public boolean hasWriteBeforeMatch() {
    return hasWriteBeforeMatch;
  }

  @Override
  public boolean hasSubquery() {
    return hasSubquery;
  }

  @Override
  public boolean hasFinishClause() {
    return hasFinishClause;
  }

  /**
   * Computed on first use and kept, because the statement is immutable and shared while the caller - the plan built
   * for a subquery body - is rebuilt for every outer row. Two threads arriving together collect the same answer from
   * the same tree and one overwrites the other with an equal value, so the field is written once as far as any
   * reader is concerned; {@code volatile} is what publishes the collected set safely.
   */
  @Override
  public CypherReferencedVariables getReferencedVariables() {
    CypherReferencedVariables result = referencedVariables;
    if (result == null)
      referencedVariables = result = CypherReferencedVariables.of(this);
    return result;
  }

  /**
   * The statement the count push-downs read in place of this one: this statement itself when there is nothing to fold,
   * or null until the executor has derived it. Kept here, as {@link #getReferencedVariables()} is, because the statement
   * is immutable and shared while the plan that asks is built anew for every execution, and deriving it on every
   * execution cost the index-answered queries that no push-down takes several percent of their time (issue #9652). Two
   * threads deriving it together set equivalent statements, so which one wins makes no difference.
   */
  public CypherStatement getCountPushDownForm() {
    return countPushDownForm;
  }

  public void setCountPushDownForm(final CypherStatement countPushDownForm) {
    this.countPushDownForm = countPushDownForm;
  }

  public String getOriginalQuery() {
    return originalQuery;
  }

  /** The characters of the text this statement was parsed from, the part of the query it is when it is a subquery body. */
  public int getTextLength() {
    return textLength > 0 ? textLength : originalQuery != null ? originalQuery.length() : 0;
  }

  /** Records {@link #getTextLength()}. Called while the statement is built only. */
  public SimpleCypherStatement withTextLength(final int textLength) {
    this.textLength = textLength;
    return this;
  }
}
