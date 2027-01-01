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
package com.arcadedb.query.sql.parser;

import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.QueryOperatorEquals;
import com.arcadedb.query.sql.executor.Result;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Expression representing a SQL CASE expression.
 * <p>
 * Two forms are supported:
 * <p>
 * 1. Simple form:
 * CASE
 * WHEN condition1 THEN result1
 * WHEN condition2 THEN result2
 * ELSE defaultResult
 * END
 * <p>
 * 2. Extended form:
 * CASE expression
 * WHEN value1 THEN result1
 * WHEN value2 THEN result2
 * ELSE defaultResult
 * END
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CaseExpression extends MathExpression {
  private final Expression caseExpression; // null for simple form
  private final List<CaseAlternative> alternatives;
  private final Expression elseExpression; // null if no ELSE clause
  /** The key of the memo an execution keeps {@link #recordFreeOperands} under, assigned at its first use. */
  private volatile String recordFreeKey;
  /** The property the operand reads, asked when a WHEN is a text compared with a date (issue #16391). Built at first use. */
  private transient volatile DateDayOperand caseDay;
  /** The property each WHEN reads, asked when the operand is a text compared with a date. Built at first use. */
  private transient volatile DateDayOperand[] whenDays;

  /**
   * Constructor for simple CASE form (no case expression).
   */
  public CaseExpression(final List<CaseAlternative> alternatives, final Expression elseExpression) {
    this.caseExpression = null;
    this.alternatives = alternatives;
    this.elseExpression = elseExpression;
  }

  @Override
  public Object execute(final Result currentRecord, final CommandContext context) {
    return evaluateCase(currentRecord, context);
  }

  @Override
  public Object execute(final Identifiable currentRecord, final CommandContext context) {
    return evaluateCase(currentRecord, context);
  }

  /**
   * Constructor for extended CASE form (with case expression).
   */
  public CaseExpression(final Expression caseExpression, final List<CaseAlternative> alternatives,
                        final Expression elseExpression) {
    this.caseExpression = caseExpression;
    this.alternatives = alternatives;
    this.elseExpression = elseExpression;
  }

  /**
   * Evaluate CASE expression with an Identifiable record.
   */
  private Object evaluateCase(final Identifiable currentRecord, final CommandContext context) {
    // Extended form: CASE expr WHEN value THEN result
    if (caseExpression != null) {
      final Object caseValue = caseExpression.execute(currentRecord, context);
      final boolean[] recordFree = recordFreeOperands(context);

      for (int i = 0; i < alternatives.size(); i++) {
        final CaseAlternative alternative = alternatives.get(i);
        final Object whenValue = alternative.getWhenExpression().execute(currentRecord, context);

        // Check equality
        if (caseEqualsWhen(currentRecord, context, caseValue, whenValue, i, recordFree))
          return alternative.getThenExpression().execute(currentRecord, context);
      }
    }
    // Simple form: CASE WHEN condition THEN result
    else {
      for (final CaseAlternative alternative : alternatives) {
        final Boolean whenResult = alternative.getWhenCondition().evaluateExpression(currentRecord, context);

        // Check if condition is true
        if (isTrue(whenResult))
          return alternative.getThenExpression().execute(currentRecord, context);
      }
    }

    // No match found - use ELSE or return null
    if (elseExpression != null)
      return elseExpression.execute(currentRecord, context);

    return null;
  }

  /**
   * Evaluate CASE expression with a Result record.
   */
  private Object evaluateCase(final Result currentRecord, final CommandContext context) {
    // Extended form: CASE expr WHEN value THEN result
    if (caseExpression != null) {
      final Object caseValue = caseExpression.execute(currentRecord, context);
      final boolean[] recordFree = recordFreeOperands(context);

      for (int i = 0; i < alternatives.size(); i++) {
        final CaseAlternative alternative = alternatives.get(i);
        final Object whenValue = alternative.getWhenExpression().execute(currentRecord, context);

        // Check equality
        if (caseEqualsWhen(currentRecord, context, caseValue, whenValue, i, recordFree))
          return alternative.getThenExpression().execute(currentRecord, context);
      }
    }
    // Simple form: CASE WHEN condition THEN result
    else {
      for (final CaseAlternative alternative : alternatives) {
        final Boolean whenResult = alternative.getWhenCondition().evaluateExpression(currentRecord, context);

        // Check if condition is true
        if (isTrue(whenResult))
          return alternative.getThenExpression().execute(currentRecord, context);
      }
    }

    // No match found - use ELSE or return null
    if (elseExpression != null)
      return elseExpression.execute(currentRecord, context);

    return null;
  }

  @Override
  public boolean isAggregate(final CommandContext ctx) {
    // CASE is aggregate if any of its expressions are aggregates
    if (caseExpression != null && caseExpression.isAggregate(ctx))
      return true;

    for (final CaseAlternative alternative : alternatives) {
      if (alternative.isSimpleForm() ? alternative.getWhenCondition().isAggregate(ctx) : alternative.getWhenExpression().isAggregate(ctx))
        return true;
      if (alternative.getThenExpression().isAggregate(ctx))
        return true;
    }

    return elseExpression != null && elseExpression.isAggregate(ctx);
  }

  /**
   * The CASE evaluated after the aggregation, every branch that reads an aggregate replaced by its split. The inherited split
   * walks {@code childExpressions}, which a CASE never fills, and answered an empty expression (issue #14846).
   */
  @Override
  public SimpleNode splitForAggregation(final AggregateProjectionSplit aggregateSplit, final CommandContext context) {
    if (!isAggregate(context))
      return this;

    final List<CaseAlternative> splitAlternatives = new ArrayList<>(alternatives.size());
    for (final CaseAlternative alternative : alternatives) {
      final Expression then = alternative.getThenExpression().splitForAggregation(aggregateSplit, context);
      splitAlternatives.add(alternative.isSimpleForm() ?
          new CaseAlternative(alternative.getWhenCondition().splitForAggregation(aggregateSplit, context), then) :
          new CaseAlternative(alternative.getWhenExpression().splitForAggregation(aggregateSplit, context), then));
    }
    final Expression splitElse = elseExpression == null ? null : elseExpression.splitForAggregation(aggregateSplit, context);

    return caseExpression == null ?
        new CaseExpression(splitAlternatives, splitElse) :
        new CaseExpression(caseExpression.splitForAggregation(aggregateSplit, context), splitAlternatives, splitElse);
  }

  @Override
  public boolean containsInputParameter() {
    // CASE branches sit outside {@code childExpressions}; the inherited walker would miss any
    // parameter inside CASE/WHEN/THEN/ELSE. Walk every branch explicitly. The simple-form
    // {@code WhenCondition} is a {@link WhereClause} - delegate to its baseExpression's own
    // {@code containsInputParameter} (BooleanExpression default is conservatively true; the
    // common shapes - BinaryCondition, AndBlock, OrBlock - override with precise walkers).
    if (caseExpression != null && caseExpression.containsInputParameter())
      return true;
    for (final CaseAlternative alternative : alternatives) {
      if (alternative.isSimpleForm()) {
        final WhereClause cond = alternative.getWhenCondition();
        if (cond != null && cond.getBaseExpression() != null
            && cond.getBaseExpression().containsInputParameter())
          return true;
      } else if (alternative.getWhenExpression() != null && alternative.getWhenExpression().containsInputParameter())
        return true;
      if (alternative.getThenExpression() != null && alternative.getThenExpression().containsInputParameter())
        return true;
    }
    return elseExpression != null && elseExpression.containsInputParameter();
  }

  /**
   * CASE branches sit outside {@code childExpressions}, so the inherited walker finds an empty list and answers
   * true for a CASE that reads the record on every branch. Walk every branch explicitly instead (issue #6179).
   * A simple-form WHEN is a {@link WhereClause}, and a boolean expression carries no record-free predicate of its
   * own, so a CASE built that way is never assumed to be computable without a record.
   *
   * @see Expression#isEarlyCalculated(CommandContext)
   */
  @Override
  public boolean isEarlyCalculated(final CommandContext context) {
    if (caseExpression != null && !caseExpression.isEarlyCalculated(context))
      return false;

    for (final CaseAlternative alternative : alternatives) {
      if (alternative.isSimpleForm())
        return false;
      if (alternative.getWhenExpression() == null || !alternative.getWhenExpression().isEarlyCalculated(context))
        return false;
      if (alternative.getThenExpression() == null || !alternative.getThenExpression().isEarlyCalculated(context))
        return false;
    }

    return elseExpression == null || elseExpression.isEarlyCalculated(context);
  }

  /**
   * @see Expression#isIndexKeyResolvable(CommandContext) for what an index key is and what it is not.
   */
  @Override
  public boolean isIndexKeyResolvable(final CommandContext context) {
    // the branches sit outside childExpressions, so the inherited walker would answer for an empty list
    if (caseExpression != null && !caseExpression.isIndexKeyResolvable(context))
      return false;

    for (final CaseAlternative alternative : alternatives) {
      if (alternative.isSimpleForm())
        return false;
      if (alternative.getWhenExpression() == null || !alternative.getWhenExpression().isIndexKeyResolvable(context))
        return false;
      if (alternative.getThenExpression() == null || !alternative.getThenExpression().isIndexKeyResolvable(context))
        return false;
    }

    return elseExpression == null || elseExpression.isIndexKeyResolvable(context);
  }

  /**
   * Same reason as above: the branches sit outside {@code childExpressions}, so the inherited walker would report
   * a CASE built entirely of literals as non-literal. A simple-form WHEN is a {@link WhereClause} and cannot be
   * read as a constant, so only the extended form can qualify.
   *
   * @see Expression#isLiteral(boolean)
   */
  @Override
  public boolean isLiteral(final boolean allowInputParameters) {
    if (caseExpression == null || !caseExpression.isLiteral(allowInputParameters))
      return false;

    for (final CaseAlternative alternative : alternatives) {
      if (alternative.isSimpleForm())
        return false;
      if (alternative.getWhenExpression() == null || !alternative.getWhenExpression().isLiteral(allowInputParameters))
        return false;
      if (alternative.getThenExpression() == null || !alternative.getThenExpression().isLiteral(allowInputParameters))
        return false;
    }

    return elseExpression == null || elseExpression.isLiteral(allowInputParameters);
  }

  /**
   * Whether the operand of {@code CASE <expression>} equals the value of the WHEN at {@code index}. A text against a DATE property
   * held as a {@code java.util.Date} or a {@code Calendar} is the day it names, as {@code =} reads it, whichever of the two the
   * property is (issue #16391).
   *
   * @param currentRecord the row the expression is evaluated on, an {@link Identifiable} or a {@link Result}
   */
  private boolean caseEqualsWhen(final Object currentRecord, final CommandContext context, Object caseValue, Object whenValue,
      final int index, final boolean[] recordFree) {
    if (DateDayOperand.applies(caseValue, whenValue)) {
      final DateDayOperand current = caseDay;
      final DateDayOperand day = DateDayOperand.of(current, caseExpression);
      if (day != current)
        caseDay = day;
      whenValue = day.dayOf(currentRecord, whenValue, null, context);
    } else if (DateDayOperand.applies(whenValue, caseValue)) {
      DateDayOperand[] days = whenDays;
      if (days == null || days.length != alternatives.size()) {
        days = new DateDayOperand[alternatives.size()];
        whenDays = days;
      }
      final DateDayOperand current = days[index];
      final DateDayOperand day = DateDayOperand.of(current, alternatives.get(index).getWhenExpression());
      if (day != current)
        // a benign race: two threads compute the same answer
        days[index] = day;
      caseValue = day.dayOf(currentRecord, caseValue, null, context);
    }
    return valuesEqual(context, caseValue, whenValue, recordFree[0], recordFree[index + 1]);
  }

  /**
   * Whether the operand of {@code CASE <expression>} equals the value of a WHEN: the SQL {@code =}, as
   * {@code CASE WHEN <expression> = <value>} reads it. So a {@code count(*)} (a long) matches {@code WHEN 2} (an integer)
   * (issue #14846), and a NULL on either side matches nothing, not even {@code WHEN null}, because {@code = null} is never
   * true (issue #14588). {@link QueryOperatorEquals#equals(Object, Object)} already answers false for a null operand. A string
   * against a DATE or a DATETIME is read in the database's format, as {@code =} reads it (issue #14885). As {@code =}, a value of the
   * record against a constant converts the constant to it, and two constants or two values of the record are compared by the values
   * alone (issue #14487).
   */
  private static boolean valuesEqual(final CommandContext context, final Object caseValue, final Object whenValue,
      final boolean caseRecordFree, final boolean whenRecordFree) {
    final Database database = context != null ? context.getDatabase() : null;
    if (whenRecordFree && !caseRecordFree)
      return QueryOperatorEquals.equalsAgainstConstant(database, caseValue, whenValue, null);
    if (caseRecordFree && !whenRecordFree)
      return QueryOperatorEquals.equalsAgainstConstant(database, whenValue, caseValue, null);
    return QueryOperatorEquals.equals(database, caseValue, whenValue, null);
  }

  /**
   * Which of the case operand (index 0) and the WHEN values (index 1 on) need no record ({@link OperandComparison#isRecordFree}), asked
   * once per execution and kept in the context, so a record does not walk the expressions again.
   */
  private boolean[] recordFreeOperands(final CommandContext context) {
    if (context == null)
      return classifyOperands(null);
    String key = recordFreeKey;
    if (key == null) {
      // A benign race, as the memo key of InCondition: two threads may give the node two keys, and the loser asks once more
      key = ConstantOperandConversion.newKey();
      recordFreeKey = key;
    }
    boolean[] known = (boolean[]) context.getCachedValue(key);
    if (known == null) {
      known = classifyOperands(context);
      context.setCachedValue(key, known);
    }
    return known;
  }

  private boolean[] classifyOperands(final CommandContext context) {
    final boolean[] recordFree = new boolean[alternatives.size() + 1];
    recordFree[0] = OperandComparison.isRecordFree(caseExpression, context);
    for (int i = 0; i < alternatives.size(); i++)
      recordFree[i + 1] = OperandComparison.isRecordFree(alternatives.get(i).getWhenExpression(), context);
    return recordFree;
  }

  /**
   * Check if a value is considered true.
   */
  private boolean isTrue(final Object value) {
    if (value == null)
      return false;
    if (value instanceof Boolean)
      return (Boolean) value;
    // Non-null, non-false values are considered true
    return true;
  }

  @Override
  public void toString(final Map<String, Object> params, final StringBuilder builder) {
    builder.append("CASE");
    if (caseExpression != null) {
      builder.append(" ");
      caseExpression.toString(params, builder);
    }
    for (final CaseAlternative alt : alternatives) {
      builder.append(" WHEN ");
      if (alt.isSimpleForm())
        alt.getWhenCondition().toString(params, builder);
      else
        alt.getWhenExpression().toString(params, builder);
      builder.append(" THEN ");
      alt.getThenExpression().toString(params, builder);
    }
    if (elseExpression != null) {
      builder.append(" ELSE ");
      elseExpression.toString(params, builder);
    }
    builder.append(" END");
  }

  /**
   * Without this override, identity fell back to the inherited {@link MathExpression#getIdentityElements()} -
   * {@code childExpressions} and {@code operators}, which this class never populates - so every {@code CASE}
   * expression's identity array held two empty lists, and two DIFFERENT {@code CASE WHEN} expressions compared
   * EQUAL to each other (issue #6409, item 3: not the under-match the issue's own sweep went looking for, but the
   * inverse failure the same corpus test catches just as well).
   */
  @Override
  protected Object[] getIdentityElements() {
    return new Object[] { caseExpression, alternatives, elseExpression };
  }

  /**
   * CASE branches sit outside {@code childExpressions}, so the inherited list was empty: {@link #refersToParent()}
   * answered false and {@link #isCacheable()} true for a CASE that reads {@code $parent} or runs a subquery in a branch
   * (issue #8442, same shape as the parenthesized boolean). List every branch.
   */
  @Override
  protected SimpleNode[] getCacheableElements() {
    final SimpleNode[] elements = new SimpleNode[2 + alternatives.size() * 2];
    int i = 0;
    elements[i++] = caseExpression;
    for (final CaseAlternative alternative : alternatives) {
      elements[i++] = alternative.isSimpleForm() ? alternative.getWhenCondition() : alternative.getWhenExpression();
      elements[i++] = alternative.getThenExpression();
    }
    elements[i] = elseExpression;
    return elements;
  }

  @Override
  public CaseExpression copy() {
    if (caseExpression != null) {
      // Extended form
      return new CaseExpression(
          caseExpression.copy(),
          alternatives, // CaseAlternative doesn't need deep copy as it's immutable
          elseExpression != null ? elseExpression.copy() : null
      );
    } else {
      // Simple form
      return new CaseExpression(
          alternatives,
          elseExpression != null ? elseExpression.copy() : null
      );
    }
  }
}
