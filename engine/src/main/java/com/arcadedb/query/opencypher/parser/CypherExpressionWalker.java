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
package com.arcadedb.query.opencypher.parser;

import com.arcadedb.query.opencypher.DeferredPatternChecks.InlinePropertyCheck;
import com.arcadedb.query.opencypher.ast.AllReduceExpression;
import com.arcadedb.query.opencypher.ast.ArithmeticExpression;
import com.arcadedb.query.opencypher.ast.BooleanCoercionExpression;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.BooleanWrapperExpression;
import com.arcadedb.query.opencypher.ast.CallClause;
import com.arcadedb.query.opencypher.ast.CaseAlternative;
import com.arcadedb.query.opencypher.ast.CaseExpression;
import com.arcadedb.query.opencypher.ast.ChainedPropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CollectExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpressionWrapper;
import com.arcadedb.query.opencypher.ast.CountExpression;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.DeleteClause;
import com.arcadedb.query.opencypher.ast.ExistsExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.ForeachClause;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.ast.IsNullExpression;
import com.arcadedb.query.opencypher.ast.IsNormalizedExpression;
import com.arcadedb.query.opencypher.ast.IsTypedExpression;
import com.arcadedb.query.opencypher.ast.LabelCheckExpression;
import com.arcadedb.query.opencypher.ast.ListComprehensionExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.ListIndexExpression;
import com.arcadedb.query.opencypher.ast.ListPredicateExpression;
import com.arcadedb.query.opencypher.ast.ListSliceExpression;
import com.arcadedb.query.opencypher.ast.LoadCSVClause;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.MapExpression;
import com.arcadedb.query.opencypher.ast.MapProjectionExpression;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.MergeClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.OrderByClause;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.PatternComprehensionExpression;
import com.arcadedb.query.opencypher.ast.PatternPredicateExpression;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.ReduceExpression;
import com.arcadedb.query.opencypher.ast.RegexExpression;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.RemoveClause;
import com.arcadedb.query.opencypher.ast.ReturnClause;
import com.arcadedb.query.opencypher.ast.SetClause;
import com.arcadedb.query.opencypher.ast.ShortestPathExpression;
import com.arcadedb.query.opencypher.ast.StringMatchExpression;
import com.arcadedb.query.opencypher.ast.SubqueryClause;
import com.arcadedb.query.opencypher.ast.TernaryLogicalExpression;
import com.arcadedb.query.opencypher.ast.UnionStatement;
import com.arcadedb.query.opencypher.ast.UnwindClause;
import com.arcadedb.query.opencypher.ast.WithClause;

import java.util.List;
import java.util.Map;

/**
 * Visits every expression a statement contains, wherever it appears: inside another expression, inside a predicate,
 * inside a graph pattern, and inside the body of a nested subquery.
 * <p>
 * Written for {@link CypherSemanticValidator}, whose parse-time checks each used to carry their own partial recursion:
 * one that only descended into a function's arguments, another that only knew about four expression shapes. A single
 * traversal means a check written once applies wherever an expression can appear, which is what let the argument
 * validation of #5484 - previously reaching only {@code RETURN} and {@code WITH} items - extend to {@code WHERE},
 * {@code UNWIND}, {@code SET}, {@code CREATE} and {@code MERGE} without each clause growing its own walker
 * (issue #5602).
 * <p>
 * The visitor is called on every expression node including the root, parents before children.
 * <p>
 * <b>Subquery bodies are part of the walk.</b> A {@code CALL { ... }} clause and the three subquery expressions -
 * {@code EXISTS { ... }}, {@code COUNT { ... }}, {@code COLLECT { ... }} - each hold a statement of their own, and the
 * walk descends into it. Until issue #5626 it did not, and this class asserted the opposite: that those bodies were
 * "parsed on their own and validated then". They were not - the three keep their body as text and re-parse it once per
 * outer row, where a failure is absorbed into the expression's neutral value, and a {@code CALL} body was never handed
 * to this phase at all. So {@code WHERE EXISTS { MATCH (m) WHERE abs('x') > 0 RETURN m }} was accepted while the
 * identical call written in the outer {@code WHERE} was rejected before the query ran.
 * <p>
 * Crossing into a body changes the variable scope, so the descent goes through
 * {@link Visitor#forNestedStatement(CypherStatement)}: a check that reads variable kinds re-binds itself to the inner
 * scope there, and one that does not simply keeps the same visitor.
 * <p>
 * <b>The walk is also what backs {@code TimeSeriesPatternGuard}</b>, which refuses at planning every pattern naming a
 * time-series type through {@link Visitor#visitPattern} (issue #10440). A clause or expression holding a pattern that this
 * walk does not reach lets such a pattern through, and it answers zero rows again instead of failing.
 * <p>
 * <b>Add a case here when introducing an expression type that nests other expressions.</b> The {@code default} arms
 * treat an unrecognised type as a leaf, which is right for a literal or a variable but silently hides whatever a new
 * composite type contains: everything inside it would escape every check that runs through this walker, with nothing
 * failing to say so.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class CypherExpressionWalker {

  /**
   * Receives every expression the walk reaches, and decides what happens at the boundary of a nested statement.
   */
  @FunctionalInterface
  public interface Visitor {
    /**
     * Called once per expression node, parents before children. Once means once - a visitor that accumulates, a
     * counter or a collector, is safe - and it is structural rather than guarded: each arm of the walk covers a part
     * of the tree no other arm does. Preserve that when adding an arm; walking a clause from two places is how the
     * property gets lost.
     */
    void visit(Expression expression);

    /**
     * Called once per graph pattern the walk reaches, wherever it was written: a {@code MATCH}, a {@code CREATE} or
     * {@code MERGE}, a pattern predicate in a {@code WHERE}, a pattern comprehension, a {@code shortestPath}. For a
     * check about the shape of a pattern rather than about an expression inside it - two relationships sharing a
     * variable, say - this is the hook, and using it is what keeps the check from applying only to the one clause
     * whose patterns someone remembered to iterate.
     */
    default void visitPattern(final PathPattern pattern) {
      // Most visitors are about expressions.
    }

    /**
     * Called for each pattern handed to {@link #visitPattern}, once the expressions nested inside it were visited: for a check that
     * takes the names of the pattern as bound in what follows it, but not in its own inline properties, which are evaluated ahead of it.
     */
    default void leavePattern(final PathPattern pattern) {
      // Most visitors keep no names from one pattern to the next.
    }

    /**
     * Called once per predicate node the walk reaches - the condition of a {@code WHERE}, an inline pattern
     * predicate, and every predicate nested inside one. {@link #visit} does not see these: a
     * {@link BooleanExpression} is not an {@link Expression}, and the walk descends through a predicate into the
     * expressions it holds without ever handing the predicate itself to a visitor.
     * <p>
     * A check about expressions does not need this. One that has to account for <b>every</b> node it crosses - a
     * collector that must know when it met a shape it does not model - does, because the {@code default} arm of the
     * predicate walk treats an unrecognised type as a leaf and would otherwise hide it.
     */
    default void visitPredicate(final BooleanExpression predicate) {
      // Most visitors are about expressions.
    }

    /**
     * Called when the walk is about to descend into a statement that binds its own variables - the body of a
     * {@code CALL { ... }} clause or of an {@code EXISTS}/{@code COUNT}/{@code COLLECT} subquery expression, and each
     * branch of a {@code UNION}. Returning {@code this} keeps the same check running inside it; returning a different
     * visitor is how a check whose meaning depends on the variable scope re-binds itself to the inner one; returning
     * {@code null} skips it.
     */
    default Visitor forNestedStatement(final CypherStatement statement) {
      return this;
    }

    /**
     * Called before the walk enters the body of a {@code CALL { ... }} clause, ahead of {@link #forNestedStatement} for the body (and
     * for each branch of a {@code UNION} body). The three subquery expressions see the whole outer row, a {@code CALL} body sees only
     * the names it imports - the list of its scope clause, or the importing {@code WITH} that opens it - so a check that reads
     * variable kinds tells the two apart here (issue #14194). Returning {@code this} keeps the same check running inside the body;
     * returning a different visitor re-binds it; returning {@code null} skips the body.
     */
    default Visitor forCallSubquery(final SubqueryClause clause) {
      return this;
    }

    /**
     * Called once per clause of the ordered clause list, immediately before that clause's own expressions are
     * visited, with the chance to advance to a scope that includes what THIS clause itself declares - a
     * {@code MATCH}'s pattern variables, a {@code WITH}'s post-projection bindings, an {@code UNWIND}'s loop
     * variable - so that a check reading variable kinds sees a clause's own declarations when it checks that same
     * clause's expressions (an inline {@code MATCH} predicate reads the pattern it is written against), and sees
     * them for every clause after it too (issue #5671, part 2). Returning {@code this} keeps the current visitor,
     * right for a check that carries no positional state.
     * <p>
     * The one clause that needs the visitor from <i>before</i> this call as well as the one from after it is
     * {@code WITH}: its own projection items are evaluated against the scope it inherited, not the one it declares
     * (issue #5671) - so {@code walkWith} is handed both and decides which each part gets, rather than this method
     * trying to express two different answers through one return value.
     * <p>
     * Returning {@code null} is <b>not</b> "skip this one clause" the way it is for {@link #forNestedStatement} -
     * there is no clause-scoped body to skip into, only a scope to keep advancing - so it stops the walk from this
     * clause on: neither this clause's own expressions nor any clause after it, nor the statement's
     * {@code RETURN}/{@code ORDER BY}/{@code SKIP}/{@code LIMIT}, are visited. No visitor in this codebase returns
     * {@code null} here today; a future one that wants to opt out of just one clause should return {@code this}
     * unchanged for that entry instead; a future one that wants to opt out of a scope's positional tracking wholesale
     * should decide that at construction rather than mid-walk.
     */
    default Visitor forClauseEntry(final ClauseEntry entry) {
      return this;
    }

    /**
     * Called before the walk descends into the part of an expression that sees variables the expression binds
     * itself - the iterator of a list comprehension, quantifier or {@code reduce()}, and a {@code reduce()}
     * accumulator. Inside it those names shadow whatever the enclosing scope called them, so a check reading
     * variable kinds re-binds itself here, the way it does for {@link #forNestedStatement}. Returning {@code this}
     * is right for a check that carries no positional state.
     */
    default Visitor forLocalBindings(final String... variables) {
      return this;
    }

    /**
     * Called before the walk descends into a pattern comprehension: the names its pattern binds are bound in it only. Returning
     * {@code this} is right for a check that keeps no names from one pattern to the next.
     */
    default Visitor forPatternComprehension() {
      return this;
    }

    /**
     * Called before the walk descends into the inner clauses of a {@code FOREACH}, on the visitor {@link #forClauseEntry} returned for
     * it. The loop variable is the element inside the body only: after the clause the name is again whatever the outer scope bound
     * it to, so a check that tells the two apart re-binds itself here and keeps the outer meaning in what it returned for the clause
     * (issue #15406). Returning {@code this} keeps one scope for the body and for what follows the clause.
     */
    default Visitor forForeachBody(final ForeachClause clause) {
      return this;
    }

    /**
     * Called before the walk descends into the inline {@code WHERE} of a relationship pattern. Inside the inline
     * predicate of a variable-length relationship ({@code [r:R* WHERE r.w > 0]}) the variable names the ONE relationship
     * being tested, where everywhere else it names the list of them (issue #11211), so a check reading variable kinds
     * re-binds it here. Returning {@code this} is right for a check that does not tell the two apart.
     */
    default Visitor forInlinePredicate(final RelationshipPattern relationship) {
      return this;
    }
  }

  private CypherExpressionWalker() {
    // utility class
  }

  /**
   * Visits every expression of {@code statement}: its projections, the expressions of each of its clauses, its
   * {@code ORDER BY}/{@code SKIP}/{@code LIMIT}, and - through {@link Visitor#forNestedStatement} - the bodies of the
   * subqueries it contains.
   */
  public static void walk(final CypherStatement statement, final Visitor visitor) {
    if (statement == null)
      return;

    // Each branch of a UNION binds its own variables, so each is entered as a nested statement in its own right:
    // a check that reads variable kinds gets the kinds of the branch it is looking at, not an intersection over all
    // of them, which would silently skip a variable only one branch declares.
    if (statement instanceof UnionStatement union) {
      for (final CypherStatement query : union.getQueries())
        walkNested(query, visitor);
      return;
    }

    // The ordered clause list is the whole clause tree, WITH included: StatementBuilder.addWith is the one place a
    // WITH is registered and it puts the same object on both getWithClauses() and this list, so walking the second
    // collection as well would walk every WITH twice rather than reach one this misses. That invariant is what makes
    // once-only structural here instead of guarded, and CypherParseTimeValidationTest.SubqueryParseTimeValidation pins it -
    // a builder path that ever registers a WITH on the statement alone has to add it here too, or the walk, and every
    // check running through it, will not see it.
    //
    // Walked BEFORE RETURN/ORDER BY/SKIP/LIMIT - the reverse of their order in a statement's own source text -
    // because RETURN is always the LAST clause a real statement or body has (issue #5671, part 2): its expressions,
    // and the trailing ORDER BY/SKIP/LIMIT that see what it projects, are evaluated against the scope as of every
    // clause having already run, which is exactly what walking the clause list to completion first produces. Each
    // clause gets the chance to advance the visitor to a scope that includes what IT declares
    // (Visitor#forClauseEntry), before its own expressions are visited and before the walk moves to the next clause,
    // so a check that reads variable kinds sees them positionally instead of as one map for the whole statement. A
    // visitor with no positional state (the default) just keeps returning itself, so this reordering changes nothing
    // for a check that does not opt in.
    Visitor current = visitor;
    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    if (clauses != null) {
      for (int i = 0; i < clauses.size() && current != null; i++) {
        final ClauseEntry entry = clauses.get(i);
        final Visitor advanced = current.forClauseEntry(entry);
        if (advanced == null) {
          current = null;
          break;
        }
        walkClause(entry, current, advanced);
        current = advanced;
      }
    }
    if (current == null)
      return;

    final ReturnClause returnClause = statement.getReturnClause();
    if (returnClause != null)
      for (final ReturnClause.ReturnItem item : returnClause.getReturnItems())
        walk(item.getExpression(), current);

    // The top-level ORDER BY / SKIP / LIMIT belong to the statement rather than to any clause entry, and are walked
    // here for the same reason walkWith() walks a WITH's: leaving them out is the clause-dependent asymmetry this
    // traversal exists to remove.
    walkOrderBy(statement.getOrderByClause(), current);
    walk(statement.getSkip(), current);
    walk(statement.getLimit(), current);
  }

  /**
   * Visits every expression of one clause, the bodies of the subqueries it holds included, with the same visitor for
   * what is evaluated before the clause's own binding takes effect and for what is evaluated after it.
   */
  public static void walk(final ClauseEntry entry, final Visitor visitor) {
    if (entry != null)
      walkClause(entry, visitor, visitor);
  }

  /**
   * Visits every expression of one clause. {@code before} is the visitor from before this clause declared
   * anything of its own, {@code after} is the one {@link Visitor#forClauseEntry} returned for it.
   * <p>
   * Every expression that is evaluated <i>before</i> this clause's own binding takes effect - a {@code WITH}'s
   * projection items, an {@code UNWIND}'s list expression, a {@code FOREACH}'s list expression, a procedure
   * {@code CALL}'s own arguments - is walked against {@code before}: the name a clause is about to (re)bind may
   * reuse an outer name, and the expression that produces the new binding's value is written and evaluated
   * against what that name meant beforehand, not against the post-binding scope where {@code forget()} has
   * already dropped it (issue #5671, part 2 review). Everything else - a clause's own {@code WHERE}, and
   * {@code WITH}'s {@code ORDER BY}/{@code SKIP}/{@code LIMIT} - is walked against {@code after}, since those see
   * what the clause itself produced.
   */
  private static void walkClause(final ClauseEntry entry, final Visitor before, final Visitor after) {
    switch (entry.getType()) {
    case MATCH -> {
      final MatchClause matchClause = entry.getTypedClause();
      if (matchClause.hasWhereClause())
        walk(matchClause.getWhereClause().getConditionExpression(), after);
      if (matchClause.getPathPatterns() != null)
        for (final PathPattern pattern : matchClause.getPathPatterns())
          walk(pattern, after);
    }
    case WITH -> walkWith(entry.getTypedClause(), before, after);
    case UNWIND -> walk(((UnwindClause) entry.getTypedClause()).getListExpression(), before);
    case CREATE -> {
      final CreateClause createClause = entry.getTypedClause();
      if (createClause.getPathPatterns() != null)
        for (final PathPattern pattern : createClause.getPathPatterns())
          walk(pattern, after);
    }
    case MERGE -> {
      final MergeClause mergeClause = entry.getTypedClause();
      walk(mergeClause.getPathPattern(), after);
      walkSet(mergeClause.getOnCreateSet(), after);
      walkSet(mergeClause.getOnMatchSet(), after);
    }
    case SET -> walkSet(entry.getTypedClause(), after);
    case REMOVE -> walkRemove(entry.getTypedClause(), after);
    case DELETE -> {
      final DeleteClause deleteClause = entry.getTypedClause();
      if (deleteClause.getExpressions() != null)
        for (final Expression expression : deleteClause.getExpressions())
          walk(expression, after);
    }
    case FOREACH -> {
      final ForeachClause foreachClause = entry.getTypedClause();
      walk(foreachClause.getListExpression(), before);
      // The inner clauses are FOREACH's own body: what they bind lives and dies inside the loop (see
      // applyClauseToVarTypes's FOREACH case, which declares only the loop variable itself, never an inner
      // clause's own pattern) - nothing here escapes to the scope after this entry. But one inner clause can
      // still see what an earlier inner clause in the SAME body just declared - an inner CREATE followed by an
      // inner SET reading what it created - so this advances a visitor local to the body exactly the way the
      // outer clause loop does, rather than checking every inner clause against the one scope FOREACH itself
      // declared (issue #5671 review).
      Visitor innerVisitor = after.forForeachBody(foreachClause);
      if (innerVisitor != null && foreachClause.getInnerClauses() != null) {
        for (final ClauseEntry inner : foreachClause.getInnerClauses()) {
          final Visitor advancedInner = innerVisitor.forClauseEntry(inner);
          if (advancedInner == null)
            break;
          walkClause(inner, innerVisitor, advancedInner);
          innerVisitor = advancedInner;
        }
      }
    }
    case CALL -> {
      // The call's own arguments are evaluated before any YIELD rebinds a name, hence before; a YIELD's own
      // WHERE sees what it bound, hence after - the same split as WITH's items vs. its WHERE.
      final CallClause callClause = entry.getTypedClause();
      if (callClause.getArguments() != null)
        for (final Expression argument : callClause.getArguments())
          walk(argument, before);
      if (callClause.getFilter() != null)
        walk(callClause.getFilter(), after);
      if (callClause.getYieldWhere() != null)
        walk(callClause.getYieldWhere().getConditionExpression(), after);
    }
    case SUBQUERY -> {
      // before, not after: what a body inherits is the outer scope as it stood entering this clause, not
      // "after" - which already has this same subquery's own RETURN output names forgotten out of it, for the
      // OUTER scope's benefit once the walk continues past this clause (see CypherSemanticValidator's SUBQUERY
      // case in applyClauseToVarTypes). Seeding the body's own walk from "after" would seed it with itself.
      final SubqueryClause subqueryClause = entry.getTypedClause();
      walk(subqueryClause.getBatchSize(), before);
      final Visitor body = before.forCallSubquery(subqueryClause);
      if (body != null)
        walkNested(subqueryClause.getInnerStatement(), body);
    }
    case LOAD_CSV -> walk(((LoadCSVClause) entry.getTypedClause()).getUrlExpression(), after);
    default -> {
      // RETURN is walked from the statement, and FINISH carries no expression of its own.
    }
    }
  }

  /**
   * Descends into the body of a nested subquery, handing the visitor the chance to re-bind itself to the inner
   * variable scope first.
   */
  private static void walkNested(final CypherStatement statement, final Visitor visitor) {
    if (statement == null)
      return;

    final Visitor nested = visitor.forNestedStatement(statement);
    if (nested != null)
      walk(statement, nested);
  }

  /**
   * A {@code WITH}'s own projection items are evaluated against {@code before} - the scope from before this
   * {@code WITH}, matching real Cypher: {@code WITH r.name AS x} reads {@code r} as whatever it was up to this
   * point, not as whatever the projection turns it into. Everything the projection's result governs -
   * {@code WHERE}, {@code ORDER BY}, {@code SKIP}, {@code LIMIT} - is evaluated against {@code after}, which
   * {@link Visitor#forClauseEntry} already built from the projection (issue #5671, part 2).
   */
  private static void walkWith(final WithClause withClause, final Visitor before, final Visitor after) {
    if (withClause == null)
      return;
    for (final ReturnClause.ReturnItem item : withClause.getItems())
      walk(item.getExpression(), before);
    if (withClause.getWhereClause() != null)
      walk(withClause.getWhereClause().getConditionExpression(), after);
    walkOrderBy(withClause.getOrderByClause(), after);
    walk(withClause.getSkip(), after);
    walk(withClause.getLimit(), after);
  }

  private static void walkSet(final SetClause setClause, final Visitor visitor) {
    if (setClause == null)
      return;
    for (final SetClause.SetItem item : setClause.getItems()) {
      walk(item.getTargetExpression(), visitor);
      walk(item.getKeyExpression(), visitor);
      walk(item.getValueExpression(), visitor);
      // A Cypher 25 dynamic label - SET n:$(expr) - is a read of the row like any other right-hand side, so every
      // visitor that reasons about what a SET reads has to see it too (issue #7059).
      walkAll(item.getLabelExpressions(), visitor);
    }
  }

  /**
   * The expressions of a REMOVE are reads of the row like those of a SET: the target of {@code REMOVE (head(ns)).p}
   * (issue #11754), the key of {@code REMOVE n[k]} and the Cypher 25 dynamic label of {@code REMOVE n:$(expr)}.
   */
  private static void walkRemove(final RemoveClause removeClause, final Visitor visitor) {
    if (removeClause == null)
      return;
    for (final RemoveClause.RemoveItem item : removeClause.getItems()) {
      walk(item.getTargetExpression(), visitor);
      walk(item.getKeyExpression(), visitor);
      walkAll(item.getLabelExpressions(), visitor);
    }
  }

  private static void walkOrderBy(final OrderByClause orderBy, final Visitor visitor) {
    if (orderBy == null || orderBy.getItems() == null)
      return;
    for (final OrderByClause.OrderByItem item : orderBy.getItems())
      // An ORDER BY item keeps its expression as text and, when the builder could parse one, as an AST too.
      walk(item.getExpressionAST(), visitor);
  }

  /**
   * Visits {@code expr} and everything nested inside it.
   */
  public static void walk(final Expression expr, final Visitor visitor) {
    if (expr == null)
      return;

    visitor.visit(expr);

    switch (expr) {
    case FunctionCallExpression func -> walkAll(func.getArguments(), visitor);
    case ArithmeticExpression arithmetic -> {
      walk(arithmetic.getLeft(), visitor);
      walk(arithmetic.getRight(), visitor);
    }
    case ListExpression list -> walkAll(list.getElements(), visitor);
    case CaseExpression caseExpr -> {
      walk(caseExpr.getCaseExpression(), visitor);
      for (final CaseAlternative alternative : caseExpr.getAlternatives()) {
        walk(alternative.getWhenExpression(), visitor);
        walk(alternative.getThenExpression(), visitor);
      }
      walk(caseExpr.getElseExpression(), visitor);
    }
    case MapExpression map -> {
      for (final Expression value : map.getEntries().values())
        walk(value, visitor);
    }
    case MapProjectionExpression projection -> {
      for (final MapProjectionExpression.ProjectionElement element : projection.getElements())
        walk(element.getExpression(), visitor);
    }
    case ListIndexExpression index -> {
      walk(index.getListExpression(), visitor);
      walk(index.getIndexExpression(), visitor);
    }
    case ListSliceExpression slice -> {
      walk(slice.getListExpression(), visitor);
      walk(slice.getFromExpression(), visitor);
      walk(slice.getToExpression(), visitor);
    }
    case ListComprehensionExpression comprehension -> {
      walk(comprehension.getListExpression(), visitor);
      final Visitor local = visitor.forLocalBindings(comprehension.getVariable());
      walk(comprehension.getWhereExpression(), local);
      walk(comprehension.getMapExpression(), local);
    }
    case ListPredicateExpression predicate -> {
      walk(predicate.getListExpression(), visitor);
      walk(predicate.getWhereExpression(), visitor.forLocalBindings(predicate.getVariable()));
    }
    case ChainedPropertyAccessExpression chained -> walk(chained.getBaseExpression(), visitor);
    case ReduceExpression reduce -> {
      walk(reduce.getInitialValue(), visitor);
      walk(reduce.getListExpression(), visitor);
      walk(reduce.getReduceExpression(),
          visitor.forLocalBindings(reduce.getAccumulatorVariable(), reduce.getIteratorVariable()));
    }
    case AllReduceExpression reduce -> {
      walk(reduce.getInitialValue(), visitor);
      walk(reduce.getListExpression(), visitor);
      final Visitor local = visitor.forLocalBindings(reduce.getAccumulatorVariable(), reduce.getIteratorVariable());
      walk(reduce.getReduceExpression(), local);
      walk(reduce.getPredicateExpression(), local);
    }
    case TernaryLogicalExpression ternary -> {
      walk(ternary.getLeft(), visitor);
      walk(ternary.getRight(), visitor);
    }
    case BooleanWrapperExpression wrapper -> walk(wrapper.getBooleanExpression(), visitor);
    case ComparisonExpressionWrapper wrapper -> walk(wrapper.getComparison(), visitor);
    case PatternComprehensionExpression comprehension -> {
      final Visitor local = visitor.forPatternComprehension();
      walk(comprehension.getPathPattern(), local);
      walk(comprehension.getWhereExpression(), local);
      walk(comprehension.getMapExpression(), local);
    }
    case ShortestPathExpression shortestPath -> walk(shortestPath.getPathPattern(), visitor);
    case ExistsExpression exists -> walkNested(exists.getParsedSubquery(), visitor);
    case CountExpression count -> walkNested(count.getParsedSubquery(), visitor);
    case CollectExpression collect -> walkNested(collect.getParsedSubquery(), visitor);
    default -> {
      // A leaf: literal, variable, parameter or property access.
    }
    }
  }

  /**
   * Visits every expression nested inside a predicate.
   */
  public static void walk(final BooleanExpression expr, final Visitor visitor) {
    if (expr == null)
      return;

    visitor.visitPredicate(expr);

    switch (expr) {
    case ComparisonExpression comparison -> {
      walk(comparison.getLeft(), visitor);
      walk(comparison.getRight(), visitor);
    }
    case LogicalExpression logical -> {
      walk(logical.getLeft(), visitor);
      walk(logical.getRight(), visitor);
    }
    case InExpression in -> {
      walk(in.getExpression(), visitor);
      walkAll(in.getList(), visitor);
    }
    case IsNullExpression isNull -> walk(isNull.getExpression(), visitor);
    case RegexExpression regex -> {
      walk(regex.getExpression(), visitor);
      walk(regex.getPattern(), visitor);
    }
    case StringMatchExpression match -> {
      walk(match.getExpression(), visitor);
      walk(match.getPattern(), visitor);
    }
    case LabelCheckExpression labelCheck -> {
      walk(labelCheck.getVariableExpression(), visitor);
      walkAll(labelCheck.getDynamicLabels(), visitor);
    }
    case IsTypedExpression typed -> walk(typed.getValueExpression(), visitor);
    case InlinePropertyCheck check -> walk(check.expected(), visitor);
    case IsNormalizedExpression normalized -> walk(normalized.getValueExpression(), visitor);
    case BooleanCoercionExpression coercion -> walk(coercion.getExpression(), visitor);
    case PatternPredicateExpression pattern -> walk(pattern.getPathPattern(), visitor);
    default -> {
      // A predicate with no nested expression to reach.
    }
    }
  }

  /**
   * Hands the pattern itself to {@link Visitor#visitPattern}, then visits every expression nested inside it: the
   * inline property values of each node and relationship, their dynamic labels, and any inline {@code WHERE}. This is
   * how {@code CREATE (n:P {age: abs('x')})} is reached. A quantified path pattern is a single hop of its enclosing
   * pattern, so the pattern it repeats, and its inner {@code WHERE}, are handed over after it (issue #10525).
   */
  public static void walk(final PathPattern pattern, final Visitor visitor) {
    if (pattern == null)
      return;

    visitor.visitPattern(pattern);

    if (pattern.getNodes() != null)
      for (final NodePattern node : pattern.getNodes()) {
        if (node == null)
          continue;
        walkPatternProperties(node.getProperties(), visitor);
        walkAll(node.getDynamicLabels(), visitor);
        walk(node.getWhereExpression(), visitor);
      }

    if (pattern.getRelationships() != null)
      for (final RelationshipPattern relationship : pattern.getRelationships()) {
        if (relationship == null)
          continue;
        walkPatternProperties(relationship.getProperties(), visitor);
        if (relationship.getWhereExpression() != null)
          walk(relationship.getWhereExpression(), visitor.forInlinePredicate(relationship));
        // A quantified path pattern is ONE hop here, whose types, variables and WHERE are placeholders: what it repeats
        // is a pattern of its own, and without descending into it nothing inside a group is checked (issue #10525)
        if (relationship instanceof QuantifiedPathPattern group) {
          walk(group.getInnerPattern(), visitor);
          walk(group.getInnerWhere(), visitor);
        }
      }

    visitor.leavePattern(pattern);
  }

  /**
   * Inline pattern properties are held as {@code Map<String, Object>}: a value is an {@link Expression} when the query
   * wrote one and a plain constant when the builder already folded it, so only the former can be walked.
   */
  private static void walkPatternProperties(final Map<String, Object> properties, final Visitor visitor) {
    if (properties == null || properties.isEmpty())
      return;

    for (final Object value : properties.values())
      if (value instanceof Expression expression)
        walk(expression, visitor);
  }

  private static void walkAll(final List<Expression> expressions, final Visitor visitor) {
    if (expressions == null)
      return;

    for (int i = 0; i < expressions.size(); i++)
      walk(expressions.get(i), visitor);
  }
}
