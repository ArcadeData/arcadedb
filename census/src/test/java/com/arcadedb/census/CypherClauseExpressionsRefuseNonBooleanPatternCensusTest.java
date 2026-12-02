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
package com.arcadedb.census;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #12657: a pattern expression ({@code (p)-->()}) that is not used as a boolean is refused in every clause that evaluates an
 * expression, as it is in a {@code WHERE}. The refusal is a parse-time walk of the clause's expression
 * ({@code BooleanExpressionBuilder.rejectNonBooleanPatternExpressions}, or {@code findBarePatternExpression} for the projections of
 * {@code RETURN}, {@code WITH} and {@code LET} and the values of {@code SET}), and it is wired by hand in the builder of each clause.
 * A clause added or rewritten later that hands its expression straight to the expression builder skips it with nothing failing to
 * say so: the first version of the fix missed two such clauses, and #13048 added a third ({@code SET m.n.q = v}) after it was
 * written.
 * <p>
 * The census ranges over the authority (#11288): every call of {@code CypherExpressionBuilder.parseExpression},
 * {@code parseExpressionFromText} and {@code parseExpressionText} in the compiled classes of every module
 * ({@link CompiledClasses}), keyed {@code class#method}. A call is accepted when the method that makes it also calls the walk
 * (read from the bytecode, so a method that loses the walk is red), or when the call is listed with why no row can reach it. The
 * methods of the expression layer itself are left out as a whole: they parse the pieces of an expression that the clause builder
 * walked before it parsed the whole.
 * <p>
 * What it does not see: a method that parses two expressions and walks only one of them. Every clause expression goes through
 * {@code CypherASTBuilder.parseClauseExpression} or {@code parseTargetExpression}, the two methods that do both, so a method that
 * needs a third spelling is the exception that earns a review.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherClauseExpressionsRefuseNonBooleanPatternCensusTest {
  private static final String PARSER             = "com/arcadedb/query/opencypher/parser/";
  private static final String EXPRESSION_BUILDER = PARSER + "CypherExpressionBuilder";
  private static final String BOOLEAN_BUILDER    = PARSER + "BooleanExpressionBuilder";
  private static final Set<String> PARSES = Set.of("parseExpression", "parseExpressionFromText", "parseExpressionText");
  private static final Set<String> WALKS  = Set.of("rejectNonBooleanPatternExpressions", "findBarePatternExpression");

  private static final String CLAUSES = "query/opencypher/parser/CypherASTBuilder#";
  private static final String LAYER   = "query/opencypher/parser/";

  /**
   * The classes of the expression layer, each with why its calls are not a clause's: they parse a piece of an expression that the
   * builder of the clause walked, as a whole, before it parsed it.
   */
  private static final Map<String, String> EXPRESSION_LAYER = new TreeMap<>(Map.of(//
      LAYER + "CypherExpressionBuilder#", "the expression builder: the operands, arguments and elements of an expression",//
      LAYER + "BooleanExpressionBuilder#",
      "the operands of a predicate, which parsePredicate walked before it built the boolean expression",//
      LAYER + "ExpressionPatternParser#",
      "the inline WHERE of a pattern (walked right before the call) and the property map of a pattern comprehension, "
          + "inside an expression that a clause walked",//
      LAYER + "ExpressionTypeDetector#", "reads the type of a part of an expression the clause already walked"));

  /** Calls outside the expression layer that no row reaches, each with why they need no refusal. */
  private static final Map<String, String> NO_ROW_IN_SCOPE = new TreeMap<>(Map.of(//
      CLAUSES + "buildSearchClause",
      "the index of a SEARCH, read from a $parameter's text: a name, not an expression of the row (the query vector goes through "
          + "parseClauseExpression)",//
      "query/opencypher/parser/CypherCommandBuilder#handleSessionCommand",
      "SET $parameter = expr of a session: no MATCH and no row, so no variable a pattern could be bound to",//
      "query/opencypher/parser/CypherCommandBuilder#transactionIdExpression",
      "the transaction ids of SHOW and TERMINATE TRANSACTIONS: an administration statement with no row"));

  @Test
  void noClauseHandsAnExpressionToTheBuilderWithoutTheRefusalOfANonBooleanPattern() throws Exception {
    final Map<String, byte[]> classes = CompiledClasses.ofEveryModule();
    final Map<String, Set<String>> parses = CompiledClasses.callSitesOf(classes,
        (owner, name, desc) -> EXPRESSION_BUILDER.equals(owner) && PARSES.contains(name));
    final Map<String, Set<String>> walks = CompiledClasses.callSitesOf(classes,
        (owner, name, desc) -> BOOLEAN_BUILDER.equals(owner) && WALKS.contains(name));

    // THE TWO METHODS A CLAUSE EXPRESSION GOES THROUGH PARSE AFTER THE WALK, IN THE SAME METHOD
    for (final String method : new String[] { "parseClauseExpression", "parseTargetExpression" }) {
      assertThat(parses).as("the census must reach CypherASTBuilder." + method + ", which parses a clause expression").containsKey(
          CLAUSES + method);
      assertThat(walks).as("CypherASTBuilder." + method + " must refuse a non-boolean pattern before it parses").containsKey(
          CLAUSES + method);
    }
    // THE PROJECTIONS AND THE VALUES OF SET REFUSE WITH THEIR OWN MESSAGES, IN THE METHOD THAT PARSES THEM
    assertThat(parses).as("the census must reach the projection of RETURN").containsKey(CLAUSES + "visitReturnClause");
    assertThat(walks).as("RETURN must refuse a bare pattern before it parses the projection").containsKey(CLAUSES + "visitReturnClause");

    for (final String layer : EXPRESSION_LAYER.keySet())
      assertThat(parses.keySet()).as("EXPRESSION_LAYER names a class that no longer calls the expression builder: remove " + layer)
          .anyMatch(site -> site.startsWith(layer));

    final Map<String, Set<String>> clauses = new TreeMap<>(parses);
    clauses.keySet().removeIf(site -> EXPRESSION_LAYER.keySet().stream().anyMatch(site::startsWith));
    clauses.keySet().removeIf(walks::containsKey);

    assertThat(CompiledClasses.unreviewed(clauses, NO_ROW_IN_SCOPE)).as(
        "a method hands an expression to CypherExpressionBuilder without refusing a pattern expression that is not a boolean (issue "
            + "#12657): parse it with CypherASTBuilder.parseClauseExpression (or parseTargetExpression for the base of a SET or REMOVE "
            + "target), or list the method in NO_ROW_IN_SCOPE with why no row reaches it").isEmpty();
    assertThat(CompiledClasses.stale(clauses, NO_ROW_IN_SCOPE)).as(
        "NO_ROW_IN_SCOPE names a method that no longer parses an expression, or that now refuses a pattern itself: remove it")
        .isEmpty();
  }
}
