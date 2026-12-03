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

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.utility.TimeBoundRegex;

import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Regular expression matching expression for WHERE clauses.
 * Uses the =~ operator.
 * Example: n.name =~ '.*Smith', n.email =~ '.*@example\\.com'
 */
public class RegexExpression implements BooleanExpression {
  // The deadline MUST live on the CommandContext (see execute() below), never as an instance field on this
  // class: unlike compiledPattern (content-addressed, safe to reuse across executions), a deadline is a point in
  // time tied to one execution. CypherStatementCache caches parsed queries - including this AST node - by query
  // text across repeated executions, so an instance-field deadline would be computed once on the first execution
  // and then, once it lapsed (trivially within ~1s at the default regexTimeout), make every later execution of
  // that same cached query text throw a spurious TimeoutException on any pattern, catastrophic or not.
  private final Expression expression;
  private final Expression pattern;
  // The last pattern compiled, reused while the pattern text stays the same. Read ONCE into a local per evaluation: the AST is
  // shared by every concurrent execution of the cached statement, and with a parameter as the pattern - a $param, or a literal
  // the statement cache extracted into one (issue #8307) - two executions can compile different patterns, so checking the
  // field and then reading it again could match against the other execution's pattern.
  private volatile Pattern compiledPattern;

  public RegexExpression(final Expression expression, final Expression pattern) {
    this.expression = expression;
    this.pattern = pattern;
  }

  @Override
  public boolean evaluate(final Result result, final CommandContext context) {
    // Filtering semantics: a null (unknown) result excludes the row, same as false.
    return Boolean.TRUE.equals(evaluateTernary(result, context));
  }

  @Override
  public Object evaluateTernary(final Result result, final CommandContext context) {
    final Object value = expression.evaluate(result, context);
    // Cypher three-valued logic: a null operand makes the match unknown (null), not false.
    if (value == null)
      return null;

    final Object patternObj = pattern.evaluate(result, context);
    if (patternObj == null)
      return null;

    // A non-string operand matches nothing, so the match is unknown (null), the way STARTS WITH, ENDS WITH and
    // CONTAINS answer it (see StringMatchExpression). Coercing the operand to text instead would make a regular
    // expression match a number or a boolean that Neo4j does not match: 42 =~ '4.*' is true here and unknown there.
    if (!(value instanceof String) || !(patternObj instanceof String))
      return null;

    final String patternStr = (String) patternObj;

    // Compile pattern if not already compiled or if pattern changed
    Pattern compiled = compiledPattern;
    if (compiled == null || !compiled.pattern().equals(patternStr)) {
      try {
        compiled = Pattern.compile(patternStr);
      } catch (final PatternSyntaxException e) {
        // A pattern that does not compile is the caller's error, refused as Neo4j refuses it: answering false filtered every
        // row out silently (issue #11975). A $parameter pattern can only be checked here, where it is compiled
        throw new CommandSemanticException("Invalid Regex: " + e.getMessage(), e);
      }
      compiledPattern = compiled;
    }

    // Match against value. context.getRegexDeadline() resolves context.getDatabase()'s per-database
    // override (falling back to the compiled-in default if a database is ever not bound to the context -
    // RegexExpression is, in practice, only ever constructed by the openCypher parser and evaluated with one
    // already bound). See MatchesCondition.matches() for why context.getConfiguration() would silently ignore a
    // per-database override here.
    final String valueStr = (String) value;
    return TimeBoundRegex.matchesUntil(compiled, valueStr, context.getRegexDeadline());
  }

  @Override
  public String getText() {
    return expression.getText() + " =~ " + pattern.getText();
  }

  public Expression getExpression() {
    return expression;
  }

  public Expression getPattern() {
    return pattern;
  }
}
