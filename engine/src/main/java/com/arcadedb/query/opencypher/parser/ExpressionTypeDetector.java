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

import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.StarExpression;
import com.arcadedb.query.opencypher.grammar.Cypher25Parser;
import org.antlr.v4.runtime.ParserRuleContext;

import java.util.ArrayList;
import java.util.List;

/**
 * Helper class for detecting and parsing different expression types in Cypher.
 * Organizes the complex expression parsing logic into categorized methods.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ExpressionTypeDetector {

  private final CypherExpressionBuilder builder;

  ExpressionTypeDetector(final CypherExpressionBuilder builder) {
    this.builder = builder;
  }

  /**
   * Try to parse special function expressions (count(*), EXISTS, CASE, shortestPath).
   * Returns null if not a special function.
   */
  Expression tryParseSpecialFunctions(final Cypher25Parser.ExpressionContext ctx) {
    // All recursive searches below use a span guard: only match when the found context spans the
    // ENTIRE expression (same start and stop tokens). Without this, expressions like
    // sum(CASE WHEN ... END) would be mis-parsed as just the inner special expression, losing the
    // outer function wrapper, and COUNT { ... } = 0 would be mis-parsed as just the COUNT block,
    // dropping the trailing comparison (issue #5140). Token-boundary checks are exact and, unlike a
    // text-length tolerance, never swallow a short trailing operator such as "= 0".

    // count(*) - special grammar rule
    if (findSpanning(ctx, Cypher25Parser.CountStarContext.class) != null) {
      final List<Expression> args = new ArrayList<>();
      args.add(new StarExpression());
      return new FunctionCallExpression("count", args, false);
    }

    // EXISTS expression
    final Cypher25Parser.ExistsExpressionContext existsCtx = findSpanning(ctx, Cypher25Parser.ExistsExpressionContext.class);
    if (existsCtx != null)
      return SubqueryExpressionParser.parseExistsExpression(existsCtx);

    // COLLECT { ... } subquery expression
    final Cypher25Parser.CollectExpressionContext collectCtx = findSpanning(ctx, Cypher25Parser.CollectExpressionContext.class);
    if (collectCtx != null)
      return SubqueryExpressionParser.parseCollectExpression(collectCtx);

    // COUNT { ... } subquery expression
    final Cypher25Parser.CountExpressionContext countCtx = findSpanning(ctx, Cypher25Parser.CountExpressionContext.class);
    if (countCtx != null)
      return SubqueryExpressionParser.parseCountExpression(countCtx);

    // CASE expressions (both forms)
    final Cypher25Parser.CaseExpressionContext caseCtx = findSpanning(ctx, Cypher25Parser.CaseExpressionContext.class);
    if (caseCtx != null)
      return builder.parseCaseExpression(caseCtx);

    final Cypher25Parser.ExtendedCaseExpressionContext extCaseCtx = findSpanning(ctx,
        Cypher25Parser.ExtendedCaseExpressionContext.class);
    if (extCaseCtx != null)
      return builder.parseExtendedCaseExpression(extCaseCtx);

    // shortestPath expressions
    final Cypher25Parser.ShortestPathExpressionContext shortestPathCtx = findSpanning(ctx,
        Cypher25Parser.ShortestPathExpressionContext.class);
    if (shortestPathCtx != null)
      return builder.patterns.parseShortestPathExpression(shortestPathCtx);

    return null;
  }

  /**
   * The first descendant of {@code full} (or {@code full} itself) of type {@code type} that covers the WHOLE of
   * {@code full}, i.e. shares its first and last tokens - or {@code null} when there is none.
   * <p>
   * Using token boundaries rather than a text-length tolerance is exact: a trailing operator such as {@code = 0}
   * shifts {@code full}'s stop token past the sub-expression's, so a special-function context is correctly
   * recognized as only a sub-part of a larger comparison/arithmetic expression (issue #5140).
   * <p>
   * The search walks the full-span SPINE instead of the whole subtree (issue #8132), which is not an approximation:
   * if a descendant D shares both tokens with {@code full}, then so does every node between them, because an
   * ancestor's span contains D's and is contained in {@code full}'s. That chain is unique - a node can have at most
   * one child that still carries its first AND last token - so the spine is O(depth) where the subtree search this
   * replaces was O(size), and it was run once per candidate type, over and over, at every level of the grammar's
   * expression cascade. It also answers the same way when nothing spans: the subtree search returned the
   * FIRST match in depth-first pre-order, and a spanning match is always that first one (any node visited before it
   * is one of its ancestors, since a sibling to its left would have to carry tokens it starts on).
   */
  private static <T extends ParserRuleContext> T findSpanning(final ParserRuleContext full, final Class<T> type) {
    ParserRuleContext node = full;
    while (node != null) {
      if (type.isInstance(node))
        return type.cast(node);
      node = fullSpanChildOf(node, full);
    }
    return null;
  }

  /** The single child of {@code node} that still carries both of {@code full}'s boundary tokens, or {@code null}. */
  private static ParserRuleContext fullSpanChildOf(final ParserRuleContext node, final ParserRuleContext full) {
    for (int i = 0; i < node.getChildCount(); i++)
      if (node.getChild(i) instanceof ParserRuleContext child && child.getStart() == full.getStart()
          && child.getStop() == full.getStop())
        return child;
    return null;
  }

  /**
   * Try to parse comprehension expressions (reduce, pattern comprehensions, list comprehensions).
   * Returns null if not a comprehension.
   */
  Expression tryParseComprehensions(final Cypher25Parser.ExpressionContext ctx) {
    // A comprehension is only the whole expression when its parse-tree span covers the entire
    // expression. The previous length-tolerance heuristic (len >= exprText.length() - 2) wrongly
    // swallowed a trailing 2-char arithmetic operator such as /2, *2 or +1, silently dropping it
    // (issue #5342). Token-span equality is exact and lets those cases fall through to arithmetic.

    // reduce expressions
    final Cypher25Parser.ReduceExpressionContext reduceCtx = findSpanning(ctx, Cypher25Parser.ReduceExpressionContext.class);
    if (reduceCtx != null)
      return builder.parseReduceExpression(reduceCtx);

    // allReduce expressions
    final Cypher25Parser.AllReduceExpressionContext allReduceCtx = findSpanning(ctx,
        Cypher25Parser.AllReduceExpressionContext.class);
    if (allReduceCtx != null)
      return builder.parseAllReduceExpression(allReduceCtx);

    // Pattern comprehensions
    final Cypher25Parser.PatternComprehensionContext patternCompCtx = findSpanning(ctx,
        Cypher25Parser.PatternComprehensionContext.class);
    if (patternCompCtx != null)
      return builder.parsePatternComprehension(patternCompCtx);

    // List comprehensions
    final Cypher25Parser.ListComprehensionContext listCompCtx = findSpanning(ctx,
        Cypher25Parser.ListComprehensionContext.class);
    if (listCompCtx != null)
      return builder.parseListComprehension(listCompCtx);

    return null;
  }

  /**
   * Try to parse list predicate expressions (all(), any(), none(), single()).
   * Returns null if not a list predicate.
   */
  Expression tryParseListPredicates(final Cypher25Parser.ExpressionContext ctx) {
    // Only a list predicate whose parse-tree span covers the entire expression is the expression. Otherwise it is a
    // sub-expression (none(...) = false) left to the comparison/arithmetic parsing. The length tolerance this used to
    // compare texts with (len >= exprText.length() - 2) swallowed a trailing two-character operator such as "=a" or
    // "<>b" and silently dropped it, the defect #5342 removed from the comprehensions (issue #12327).
    final Cypher25Parser.ListItemsPredicateContext listPredCtx = findSpanning(ctx, Cypher25Parser.ListItemsPredicateContext.class);
    return listPredCtx != null ? builder.parseListItemsPredicate(listPredCtx) : null;
  }

  /**
   * Try to parse comparison expressions (=, <>, <, >, <=, >=) at top level.
   * Returns null if not a top-level comparison.
   */
  Expression tryParseComparison(final Cypher25Parser.ExpressionContext ctx) {
    final Cypher25Parser.Expression8Context topExpr8 = ParseTreeSearch.findTopLevelExpression8(ctx);
    if (topExpr8 != null)
      return builder.parseComparisonFromExpression8(topExpr8);

    return null;
  }

  /**
   * Try to parse string/list comparison (IN, STARTS WITH, ENDS WITH, CONTAINS, =~, IS NULL) at top level.
   * Returns null if not a top-level string comparison.
   */
  Expression tryParseStringComparison(final Cypher25Parser.ExpressionContext ctx) {
    final Cypher25Parser.Expression7Context topExpr7 = ParseTreeSearch.findTopLevelExpression7(ctx);
    if (topExpr7 != null) {
      final Cypher25Parser.ComparisonExpression6Context comp = topExpr7.comparisonExpression6();
      if (comp instanceof Cypher25Parser.StringAndListComparisonContext)
        return builder.parseStringComparisonExpression(topExpr7);
      if (comp instanceof Cypher25Parser.NullComparisonContext)
        return builder.parseIsNullExpression((Cypher25Parser.NullComparisonContext) comp);
      if (comp instanceof Cypher25Parser.LabelComparisonContext)
        return builder.parseLabelComparisonExpression(topExpr7);
      // GQL IS [NOT] TYPED type and :: type (issue #3365 section 3.3)
      if (comp instanceof Cypher25Parser.TypeComparisonContext)
        return builder.parseIsTypedExpression((Cypher25Parser.TypeComparisonContext) comp);
      // IS [NOT] [form] NORMALIZED (issue #9940)
      if (comp instanceof Cypher25Parser.NormalFormComparisonContext normalForm)
        return builder.parseIsNormalizedExpression(normalForm);
    }
    return null;
  }

  /**
   * Try to parse arithmetic expressions at top level (additive, multiplicative, exponentiation).
   * Returns null if not a top-level arithmetic expression.
   */
  Expression tryParseArithmetic(final Cypher25Parser.ExpressionContext ctx) {
    // Additive (+, -)
    final Cypher25Parser.Expression6Context topArith6 = ParseTreeSearch.findTopLevelExpression6(ctx);
    if (topArith6 != null)
      return builder.parseArithmeticExpression6(topArith6);

    // Multiplicative (*, /, %)
    final Cypher25Parser.Expression5Context topArith5 = ParseTreeSearch.findTopLevelExpression5(ctx);
    if (topArith5 != null)
      return builder.parseArithmeticExpression5(topArith5);

    // Exponentiation (^)
    final Cypher25Parser.Expression4Context topArith4 = ParseTreeSearch.findTopLevelExpression4(ctx);
    if (topArith4 != null)
      return builder.parseArithmeticExpression4(topArith4);

    return null;
  }

  /**
   * Try to parse unary expressions (-, +) at top level.
   * Returns null if not a top-level unary expression.
   */
  Expression tryParseUnary(final Cypher25Parser.ExpressionContext ctx) {
    final Cypher25Parser.Expression3Context topExpr3 = ParseTreeSearch.findTopLevelExpression3(ctx);
    if (topExpr3 != null)
      return builder.parseArithmeticExpression3(topExpr3);

    return null;
  }

  /**
   * Try to parse postfix expressions (property access, indexing, slicing) at top level.
   * Returns null if not a top-level postfix expression.
   */
  Expression tryParsePostfix(final Cypher25Parser.ExpressionContext ctx) {
    final Cypher25Parser.Expression2Context topExpr2 = ParseTreeSearch.findTopLevelExpression2(ctx);
    if (topExpr2 != null && !topExpr2.postFix().isEmpty())
      return builder.parseExpression2WithPostfix(topExpr2);

    return null;
  }

  /**
   * Try to parse primary expressions (function calls, list/map literals, parenthesized).
   * Returns null if not a primary expression.
   */
  Expression tryParsePrimary(final Cypher25Parser.ExpressionContext ctx) {
    // A parenthesized expression that spans the ENTIRE expression must be unwrapped and re-parsed
    // BEFORE the recursive function-invocation finder below. Otherwise an expression such as
    // (toString(null) IS NULL OR toString(null) = '') has its inner function call grabbed by
    // findFunctionInvocationRecursive, silently dropping the surrounding IS NULL / OR / comparison
    // and collapsing the whole expression to just the function result (issue #5383). The span guard
    // (same start and stop tokens) ensures we only unwrap a full-span wrapper, so cases like
    // (a) + (b) or (a) IS NULL - already handled by the arithmetic/comparison detectors above - are
    // left untouched.
    final Cypher25Parser.ParenthesizedExpressionContext fullParenCtx = ParseTreeSearch.findParenthesizedExpressionRecursive(ctx);
    if (fullParenCtx != null && fullParenCtx.getStart() == ctx.getStart() && fullParenCtx.getStop() == ctx.getStop())
      return builder.parseExpression(fullParenCtx.expression());

    // Check for vector functions BEFORE list literals, because vector functions
    // contain list literals as arguments (e.g., vector([1.0, 2.0], 2, FLOAT32))
    // and the recursive list finder would incorrectly match the inner list.
    final Cypher25Parser.Expression1Context vecExpr1 = findExpression1OnSpine(ctx);
    if (vecExpr1 != null) {
      final Expression nonFinite = CypherExpressionBuilder.parseNonFiniteLiteral(vecExpr1);
      if (nonFinite != null)
        return nonFinite;
      if (vecExpr1.vectorFunction() != null)
        return builder.parseVectorFunction(vecExpr1.vectorFunction());
      if (vecExpr1.vectorNormFunction() != null)
        return builder.parseVectorNormFunction(vecExpr1.vectorNormFunction());
      if (vecExpr1.vectorDistanceFunction() != null)
        return builder.parseVectorDistanceFunction(vecExpr1.vectorDistanceFunction());
      // trimFunction and normalizeFunction are special grammar rules in expression1.
      // Check them BEFORE findFunctionInvocationRecursive, which would otherwise find
      // an inner function (e.g., toLower inside trim(toLower(...))) and return it
      // instead of the outer trim/normalize.
      if (vecExpr1.trimFunction() != null)
        return builder.parseTrimFunction(vecExpr1.trimFunction());
      if (vecExpr1.normalizeFunction() != null)
        return builder.parseNormalizeFunction(vecExpr1.normalizeFunction());
      // A pattern expression is a boolean: whether the pattern has a match (issue #11888)
      if (vecExpr1.patternExpression() != null)
        return builder.parsePatternPredicate(vecExpr1.patternExpression());
    }

    // Check for top-level list literals BEFORE function invocations.
    // Otherwise, [date({...})] would be parsed as date() because findFunctionInvocationRecursive
    // finds the nested function call inside the list. For cases like tail([1,2,3]),
    // the function is at the top level and will be caught below.
    // Top-level only when its span is the whole expression, by tokens rather than by a text-length tolerance (issue #12327)
    final Cypher25Parser.ListLiteralContext fullListCtx = findSpanning(ctx, Cypher25Parser.ListLiteralContext.class);
    if (fullListCtx != null)
      return builder.parseListLiteral(fullListCtx);
    final Cypher25Parser.ListLiteralContext listCtx = ParseTreeSearch.findListLiteralRecursive(ctx);

    // Function invocations
    final Cypher25Parser.FunctionInvocationContext funcCtx = ParseTreeSearch.findFunctionInvocationRecursive(ctx);
    if (funcCtx != null)
      return builder.parseFunctionInvocation(funcCtx);

    // Map projections (before list fallback to avoid inner lists taking priority over maps)
    final Cypher25Parser.MapProjectionContext mapProjCtx = ParseTreeSearch.findMapProjectionRecursive(ctx);
    if (mapProjCtx != null)
      return builder.parseMapProjection(mapProjCtx);

    // Map literals (before list fallback)
    final Cypher25Parser.MapContext mapCtx = ParseTreeSearch.findMapRecursive(ctx);
    if (mapCtx != null)
      return builder.parseMapLiteralExpression(mapCtx);

    // List literals (non-top-level fallback, after map check)
    if (listCtx != null)
      return builder.parseListLiteral(listCtx);

    // Parenthesized expressions
    final Cypher25Parser.ParenthesizedExpressionContext parenCtx = ParseTreeSearch.findParenthesizedExpressionRecursive(ctx);
    if (parenCtx != null)
      return builder.parseExpression(parenCtx.expression());

    return null;
  }

  /**
   * Fallback parsing for arithmetic expressions using recursive search.
   */
  Expression tryParseFallbackArithmetic(final Cypher25Parser.ExpressionContext ctx) {
    final Cypher25Parser.Expression6Context arith6Ctx = ParseTreeSearch.findArithmeticExpression6Recursive(ctx);
    if (arith6Ctx != null)
      return builder.parseArithmeticExpression6(arith6Ctx);

    final Cypher25Parser.Expression5Context arith5Ctx = ParseTreeSearch.findArithmeticExpression5Recursive(ctx);
    if (arith5Ctx != null)
      return builder.parseArithmeticExpression5(arith5Ctx);

    return null;
  }

  /**
   * Fallback parsing for postfix expressions using recursive search.
   */
  Expression tryParseFallbackPostfix(final Cypher25Parser.ExpressionContext ctx) {
    final Cypher25Parser.Expression2Context expr2Ctx = ParseTreeSearch.findExpression2Recursive(ctx);
    if (expr2Ctx != null && !expr2Ctx.postFix().isEmpty())
      return builder.parseExpression2WithPostfix(expr2Ctx);

    return null;
  }

  /**
   * Walk the expression grammar spine (Expression → Expression11 → ... → Expression1) to find
   * the Expression1 context without branching into alternatives. Returns null if the spine
   * has branches (e.g., multiple Expression11 children indicating OR).
   */
  private Cypher25Parser.Expression1Context findExpression1OnSpine(final Cypher25Parser.ExpressionContext ctx) {
    final List<Cypher25Parser.Expression11Context> e11List = ctx.expression11();
    if (e11List.size() != 1)
      return null;
    final Cypher25Parser.Expression11Context e11 = e11List.get(0);
    final List<Cypher25Parser.Expression10Context> e10List = e11.expression10();
    if (e10List.size() != 1)
      return null;
    final Cypher25Parser.Expression10Context e10 = e10List.get(0);
    if (e10.expression9().size() != 1)
      return null;
    final Cypher25Parser.Expression9Context e9 = e10.expression9().get(0);
    final Cypher25Parser.Expression8Context e8 = e9.expression8();
    if (e8 == null || e8.expression7().size() != 1)
      return null;
    final Cypher25Parser.Expression7Context e7 = e8.expression7().get(0);
    final Cypher25Parser.Expression6Context e6 = e7.expression6();
    if (e6 == null || e6.expression5().size() != 1)
      return null;
    final Cypher25Parser.Expression5Context e5 = e6.expression5().get(0);
    if (e5.expression4().size() != 1)
      return null;
    final Cypher25Parser.Expression4Context e4 = e5.expression4().get(0);
    if (e4.expression3().size() != 1)
      return null;
    final Cypher25Parser.Expression3Context e3 = e4.expression3().get(0);
    final Cypher25Parser.Expression2Context e2 = e3.expression2();
    if (e2 == null || !e2.postFix().isEmpty())
      return null;
    return e2.expression1();
  }
}
