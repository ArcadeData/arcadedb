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

import com.arcadedb.database.Document;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.executor.CypherValues;
import com.arcadedb.query.opencypher.temporal.*;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExpressionHeapLimit;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Expression representing an arithmetic operation.
 * Supports: +, -, *, /, %, ^ (power)
 * Example: n.age * 2, n.value + 10, n.count / 2
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class ArithmeticExpression implements Expression {
  public enum Operator {
    ADD("+"),
    SUBTRACT("-"),
    MULTIPLY("*"),
    DIVIDE("/"),
    MODULO("%"),
    POWER("^"),
    CONCAT("||");

    private final String symbol;

    Operator(final String symbol) {
      this.symbol = symbol;
    }

    public String getSymbol() {
      return symbol;
    }

    public static Operator fromString(final String str) {
      return switch (str) {
        case "+" -> ADD;
        case "-" -> SUBTRACT;
        case "*" -> MULTIPLY;
        case "/" -> DIVIDE;
        case "%" -> MODULO;
        case "^", "**" -> POWER;
        default -> throw new IllegalArgumentException("Unknown arithmetic operator: " + str);
      };
    }
  }

  private final Expression left;
  private final Operator operator;
  private final Expression right;
  private final String text;

  public ArithmeticExpression(final Expression left, final Operator operator, final Expression right) {
    this.left = left;
    this.operator = operator;
    this.right = right;
    this.text = operandText(left, operator, false) + " " + operator.getSymbol() + " " + operandText(right, operator, true);
  }

  /**
   * The text of an operand, in parentheses where printing it bare would read as another expression: the parser keeps the tree of
   * {@code 2.0 * (1.0 - s)} but not its parentheses, and the text built from the tree read {@code 2.0 * 1.0 - s}, which is what
   * EXPLAIN and PROFILE printed for it (issue #11820). A right operand of the same precedence is parenthesized too:
   * {@code 10 - (4 - 1)}.
   */
  private static String operandText(final Expression operand, final Operator parent, final boolean rightSide) {
    if (operand instanceof ArithmeticExpression child) {
      final int childPrecedence = precedence(child.operator);
      final int parentPrecedence = precedence(parent);
      if (childPrecedence < parentPrecedence || (rightSide && childPrecedence == parentPrecedence))
        return "(" + child.getText() + ")";
    }
    return operand.getText();
  }

  private static int precedence(final Operator operator) {
    return switch (operator) {
      case ADD, SUBTRACT, CONCAT -> 1;
      case MULTIPLY, DIVIDE, MODULO -> 2;
      case POWER -> 3;
    };
  }

  public ArithmeticExpression(final Expression left, final Operator operator, final Expression right, final String text) {
    this.left = left;
    this.operator = operator;
    this.right = right;
    this.text = text;
  }

  @Override
  public Object evaluate(final Result result, final CommandContext context) {
    return apply(operator, left.evaluate(result, context), right.evaluate(result, context), context);
  }

  /**
   * Applies an arithmetic operator to two already evaluated operands.
   * <p>
   * This is the single definition of what the Cypher arithmetic operators mean: null propagation, {@code ||}
   * strict typing (issue #5298), list concatenation and append (issue #4284), string concatenation, temporal
   * arithmetic and numeric promotion. Operand <i>evaluation</i> deliberately stays at each call site, because
   * {@code ExpressionEvaluator} resolves sub-expressions through itself so that an inline aggregator sees the
   * overrides {@code AggregationStep} / {@code GroupByAggregationStep} install (issue #4100) - and that two-line
   * difference is the entire reason a second copy of this method existed there. The rest of it was duplicated
   * verbatim, so every one of those semantics was a place where a fix could land on one path and not the other:
   * exactly the arrangement that hid the list-slice heap exhaustion until issue #6323. See issue #6354.
   *
   * @param operator   the operator to apply
   * @param leftValue  the already evaluated left operand
   * @param rightValue the already evaluated right operand
   *
   * @return the result of the operation, or {@code null} when either operand is {@code null}
   */
  public static Object apply(final Operator operator, final Object leftValue, final Object rightValue) {
    return apply(operator, leftValue, rightValue, null);
  }

  /**
   * {@link #apply(Operator, Object, Object)} for a running query, whose heap limits the text or list built is held to.
   */
  public static Object apply(final Operator operator, final Object leftValue, final Object rightValue,
      final CommandContext context) {
    // Handle null values
    if (leftValue == null || rightValue == null)
      return null;

    // GQL / Cypher 25 concatenation operator || (strict typing, no implicit coercion, issue #5298).
    if (operator == Operator.CONCAT)
      return concatenate(leftValue, rightValue, context);

    // List concatenation/append for + operator (must be checked before string concatenation).
    // Coerce List/Collection/array (incl. primitive arrays from numeric-array parameters, issue #4284) to a List.
    if (operator == Operator.ADD) {
      final List<Object> leftList = MultiValue.getMultiValueAsList(leftValue);
      final List<Object> rightList = MultiValue.getMultiValueAsList(rightValue);
      if (leftList != null || rightList != null)
        ExpressionHeapLimit.checkElements(context, "list concatenation",
            (leftList != null ? (long) leftList.size() : 1L) + (rightList != null ? rightList.size() : 1));
      if (leftList != null && rightList != null) {
        final List<Object> combined = new ArrayList<>(leftList);
        combined.addAll(rightList);
        return combined;
      }
      if (leftList != null) {
        final List<Object> appended = new ArrayList<>(leftList);
        appended.add(rightValue);
        return appended;
      }
      if (rightList != null) {
        final List<Object> prepended = new ArrayList<>();
        prepended.add(leftValue);
        prepended.addAll(rightList);
        return prepended;
      }
    }

    // String concatenation for + operator
    if (operator == Operator.ADD && (leftValue instanceof String || rightValue instanceof String)) {
      final String refusedType = notConcatenableTypeName(leftValue instanceof String ? rightValue : leftValue);
      if (refusedType != null)
        throw new TypeMismatchException("Type mismatch: expected Float, Integer, String or List<T> but was " + refusedType);
      final String leftText = concatenationText(leftValue);
      final String rightText = concatenationText(rightValue);
      ExpressionHeapLimit.checkText(context, "string concatenation", (long) leftText.length() + rightText.length());
      return leftText + rightText;
    }

    // Numeric operations. Temporal arithmetic - date/time ± duration, duration ± duration, duration * number -
    // is tried first, but only when an operand is not a Number: no temporal type is a Number, so every temporal
    // combination has at least one non-numeric operand and two numbers can never reach it.
    if (!(leftValue instanceof Number leftNum) || !(rightValue instanceof Number rightNum)) {
      final Object temporalResult = evaluateTemporalArithmetic(leftValue, rightValue, operator);
      if (temporalResult != null)
        return temporalResult;
      // A value of the wrong type: Neo4j's TypeError, as the concatenation refusal above (issue #13857)
      throw new TypeMismatchException(
          "Arithmetic operations require numeric operands, got: " + leftValue.getClass().getSimpleName() + " and " + rightValue.getClass().getSimpleName());
    }

    // Determine result type (preserve integer if possible)
    final boolean useInteger = isInteger(leftNum) && isInteger(rightNum) && operator != Operator.POWER;

    if (useInteger)
      return integerArithmetic(operator, leftNum.longValue(), rightNum.longValue());

    // Use double for division, power, and mixed types
    final double l = leftNum.doubleValue();
    final double r = rightNum.doubleValue();

    return switch (operator) {
      case ADD -> l + r;
      case SUBTRACT -> l - r;
      case MULTIPLY -> l * r;
      case DIVIDE -> l / r; // IEEE 754: 0.0/0.0=NaN, x/0.0=±Infinity (matches Neo4j / OpenCypher TCK)
      case MODULO -> r != 0 ? l % r : Double.NaN;
      case POWER -> Math.pow(l, r);
      case CONCAT -> throw new IllegalStateException("CONCAT is handled before numeric arithmetic");
    };
  }

  /**
   * Integer division/modulo by zero is an arithmetic error in Cypher (like Neo4j, and as required by the
   * OpenCypher TCK), not a silent {@code null}. Fail the query so callers can tell a real error from a
   * legitimate null (issue #5163). Floating-point division by zero is left to IEEE 754 semantics
   * ({@code Infinity}/{@code NaN}): the OpenCypher TCK requires {@code 0.0 / 0.0} to yield {@code NaN}.
   * <p>
   * Reported as an {@link ArithmeticErrorException}, so the caller's bad divisor is a 400 rather than a 500 -
   * the same classification Neo4j gives it and the same one integer overflow gets below (issue #5602).
   */
  public static void checkIntegerDivisorNotZero(final Operator op, final long divisor) {
    if (divisor == 0)
      throw new ArithmeticErrorException(op == Operator.MODULO ? "% by zero" : "/ by zero");
  }

  /**
   * Perform integer (64-bit) arithmetic that fails the query on overflow instead of silently wrapping around with
   * two's-complement semantics (issue #5164). Neo4j (the OpenCypher reference implementation) raises an arithmetic
   * error - {@code long overflow} - for {@code +}, {@code -} and {@code *} that exceed the {@code long} range, and
   * also for the single division overflow case {@code Long.MIN_VALUE / -1}. Silent wraparound produces
   * mathematically wrong results that look valid and can be persisted to storage, so we match Neo4j and throw.
   * <p>
   * Only pure-integer operations are checked here; mixed or floating-point arithmetic keeps IEEE 754 semantics
   * (overflow becomes {@code ±Infinity}), matching Neo4j.
   * <p>
   * The failure is an {@link ArithmeticErrorException} - still a {@code CommandExecutionException}, so code
   * written against #5164 keeps working, but singled out by the wire layers as the client error Neo4j calls
   * {@code Neo.ClientError.Statement.ArithmeticError} instead of an internal fault (issue #5602).
   */
  public static long integerArithmetic(final Operator op, final long l, final long r) {
    try {
      return switch (op) {
        case ADD -> Math.addExact(l, r);
        case SUBTRACT -> Math.subtractExact(l, r);
        case MULTIPLY -> Math.multiplyExact(l, r);
        case DIVIDE -> { checkIntegerDivisorNotZero(op, r); yield Math.divideExact(l, r); } // truncates toward zero, guards Long.MIN_VALUE / -1
        case MODULO -> { checkIntegerDivisorNotZero(op, r); yield l % r; }
        case POWER -> throw new IllegalStateException("POWER is not an integer operation");
        case CONCAT -> throw new IllegalStateException("CONCAT is not an integer operation");
      };
    } catch (final ArithmeticException e) {
      throw new ArithmeticErrorException("long overflow", e);
    }
  }

  /**
   * The text an operand of a {@code +} string concatenation contributes. A temporal prints as {@code toString()} prints it,
   * in the Neo4j 5 text (issue #13183): its Java text drops the seconds of a whole minute ({@code 10:00}) and keeps the
   * trailing zeros of a fraction ({@code .500}). A native temporal (a parameter, a stored property) prints as the Cypher
   * temporal it stands for, as {@code toString()} does.
   */
  private static String concatenationText(final Object operand) {
    if (operand instanceof String text)
      return text;
    if (operand instanceof Number || operand instanceof Boolean)
      return operand.toString();
    if (operand instanceof CypherTemporalValue temporal)
      return TemporalUtil.toCypherString(temporal);
    if (TemporalUtil.isNativeTemporal(operand) && TemporalUtil.fromCoreJavaType(operand) instanceof CypherTemporalValue temporal)
      return TemporalUtil.toCypherString(temporal);
    return operand.toString();
  }

  /**
   * The Neo4j name of the type of an operand that {@code +} must not concatenate with a STRING, or {@code null} when the
   * operand concatenates as its string form. Neo4j concatenates a STRING only with a storable value (a number, a boolean, a
   * string, a temporal value); a node, a relationship, a path, a map and a point are refused with a type error.
   * <p>
   * ArcadeDB used to answer the Java {@code toString()} of these: the {@code Map.toString()} form, which prints the internal
   * keys of a point (srid included) in a shape no point constructor accepts (issue #12397), and the record form of a node,
   * relationship or path ({@code #1:0[name=Alice]}), which leaks the internal RID and the storage spelling (issue #12622).
   * A plain document is a map of properties to the language, so it is refused as a map.
   */
  private static String notConcatenableTypeName(final Object operand) {
    if (operand instanceof Vertex)
      return "Node";
    if (operand instanceof Edge)
      return "Relationship";
    if (CypherFunctionHelper.isPathValue(operand))
      return "Path";
    if (operand instanceof Map<?, ?> map)
      return CypherValues.isPointShaped(map) ? "Point" : "Map";
    if (operand instanceof Document)
      return "Map";
    return null;
  }

  /**
   * GQL / Cypher 25 string-or-list concatenation operator {@code ||}. Unlike {@code +}, it does NOT implicitly
   * coerce operands: concatenating a STRING with a non-STRING (or a LIST with a non-LIST) is a type error in Neo4j
   * (the OpenCypher reference implementation), issue #5298. Both operands must be STRING, or both must be LIST;
   * {@code toString()} is required to concatenate non-STRING values. {@code null} operands propagate to {@code null}
   * and are handled by the callers before reaching here. Note that {@code +} can append a single element to a LIST,
   * while {@code ||} cannot - that too is a type error, matching Neo4j.
   */
  public static Object concatenate(final Object leftValue, final Object rightValue) {
    return concatenate(leftValue, rightValue, null);
  }

  private static Object concatenate(final Object leftValue, final Object rightValue, final CommandContext context) {
    final List<Object> leftList = MultiValue.getMultiValueAsList(leftValue);
    final List<Object> rightList = MultiValue.getMultiValueAsList(rightValue);
    if (leftList != null && rightList != null) {
      ExpressionHeapLimit.checkElements(context, "list concatenation", (long) leftList.size() + rightList.size());
      final List<Object> combined = new ArrayList<>(leftList);
      combined.addAll(rightList);
      return combined;
    }

    if (leftValue instanceof String leftText && rightValue instanceof String rightText) {
      ExpressionHeapLimit.checkText(context, "string concatenation", (long) leftText.length() + rightText.length());
      return leftText + rightText;
    }

    throw new CommandSemanticException(
        "Type mismatch: both operands of the '||' concatenation operator must be STRING or both must be LIST, but got "
            + leftValue.getClass().getSimpleName() + " and " + rightValue.getClass().getSimpleName()
            + " (use toString() to convert non-STRING values)");
  }

  /**
   * Evaluate temporal arithmetic with pre-evaluated operands.
   * Can be called from ExpressionEvaluator with already-resolved values.
   * <p>
   * A date or datetime moved out of the java.time range is an {@link ArithmeticErrorException}, a client error like every other
   * overflow, not the raw {@code DateTimeException} of {@code plusMonths()} (issue #12706).
   * <p>
   * A native temporal operand (a {@code java.time} value a driver sent as a parameter, a stored value, an element of a list
   * parameter, a {@code java.util.Date}) is the Cypher temporal its literal is: a Bolt {@code DateTime} arrives as a
   * {@code ZonedDateTime}, which used to be refused although the literal of the same value was accepted (issue #13569).
   *
   * @return the result, or null if not a temporal arithmetic operation
   */
  public static Object evaluateTemporalArithmetic(final Object leftValue, final Object rightValue, final Operator op) {
    try {
      return applyTemporalArithmetic(TemporalUtil.fromCoreJavaType(leftValue), TemporalUtil.fromCoreJavaType(rightValue), op);
    } catch (final DateTimeException | ArithmeticException e) {
      throw new ArithmeticErrorException("Temporal overflow: " + e.getMessage(), e);
    }
  }

  private static Object applyTemporalArithmetic(final Object leftValue, final Object rightValue, final Operator op) {
    // Duration + Duration or Duration - Duration
    if (leftValue instanceof CypherDuration ld && rightValue instanceof CypherDuration rd) {
      if (op == Operator.ADD)
        return ld.add(rd);
      if (op == Operator.SUBTRACT)
        return ld.subtract(rd);
    }

    // Duration * Number or Number * Duration. An INTEGER operand stays a long: as a double it loses every integer past 2^53
    // (issue #10198)
    if (op == Operator.MULTIPLY) {
      if (leftValue instanceof CypherDuration ld && rightValue instanceof Number factor)
        return isInteger(factor) ? ld.multiply(factor.longValue()) : ld.multiply(factor.doubleValue());
      if (leftValue instanceof Number factor && rightValue instanceof CypherDuration rd)
        return isInteger(factor) ? rd.multiply(factor.longValue()) : rd.multiply(factor.doubleValue());
    }

    // Duration / Number
    if (op == Operator.DIVIDE && leftValue instanceof CypherDuration ld && rightValue instanceof Number divisor)
      return isInteger(divisor) ? ld.divide(divisor.longValue()) : ld.divide(divisor.doubleValue());

    // Instant ± duration is only defined for + and -; * / % are a type error and must fall through (issue #9338).
    // + is also defined with the duration on the left, since duration + instant is the same operation.
    if (op == Operator.ADD && leftValue instanceof CypherDuration && isInstant(rightValue))
      return applyTemporalArithmetic(rightValue, leftValue, op);
    if (op != Operator.ADD && op != Operator.SUBTRACT)
      return null;

    // Date ± Duration
    if (leftValue instanceof CypherDate cd && rightValue instanceof CypherDuration dur) {
      // For dates, full days from the seconds component must be carried over
      final long extraDays = dur.getSeconds() / 86400;
      final long totalDays = dur.getDays() + extraDays;
      final LocalDate d = cd.getValue().plusMonths(op == Operator.ADD ? dur.getMonths() : -dur.getMonths())
          .plusDays(op == Operator.ADD ? totalDays : -totalDays);
      return new CypherDate(d);
    }

    // LocalTime ± Duration
    if (leftValue instanceof CypherLocalTime clt && rightValue instanceof CypherDuration dur) {
      final long clockNanos = clockNanosOfDay(dur);
      final LocalTime t = op == Operator.ADD ? clt.getValue().plusNanos(clockNanos) : clt.getValue().minusNanos(clockNanos);
      return new CypherLocalTime(t);
    }

    // Time ± Duration
    if (leftValue instanceof CypherTime ct && rightValue instanceof CypherDuration dur) {
      final long clockNanos = clockNanosOfDay(dur);
      final OffsetTime t = op == Operator.ADD ? ct.getValue().plusNanos(clockNanos) : ct.getValue().minusNanos(clockNanos);
      return new CypherTime(t);
    }

    // LocalDateTime ± Duration
    if (leftValue instanceof CypherLocalDateTime cldt && rightValue instanceof CypherDuration dur) {
      LocalDateTime dt = cldt.getValue()
          .plusMonths(op == Operator.ADD ? dur.getMonths() : -dur.getMonths())
          .plusDays(op == Operator.ADD ? dur.getDays() : -dur.getDays())
          .plusSeconds(op == Operator.ADD ? dur.getSeconds() : -dur.getSeconds())
          .plusNanos(op == Operator.ADD ? dur.getNanosAdjustment() : -dur.getNanosAdjustment());
      return new CypherLocalDateTime(dt);
    }

    // DateTime ± Duration
    if (leftValue instanceof CypherDateTime cdt && rightValue instanceof CypherDuration dur) {
      ZonedDateTime dt = cdt.getValue()
          .plusMonths(op == Operator.ADD ? dur.getMonths() : -dur.getMonths())
          .plusDays(op == Operator.ADD ? dur.getDays() : -dur.getDays())
          .plusSeconds(op == Operator.ADD ? dur.getSeconds() : -dur.getSeconds())
          .plusNanos(op == Operator.ADD ? dur.getNanosAdjustment() : -dur.getNanosAdjustment());
      return new CypherDateTime(dt);
    }

    return null; // Not a temporal arithmetic operation
  }

  private static boolean isInstant(final Object value) {
    return value instanceof CypherDate || value instanceof CypherDateTime || value instanceof CypherLocalDateTime
        || value instanceof CypherLocalTime || value instanceof CypherTime;
  }

  /**
   * The clock part of a duration reduced to a nanosecond of the day. {@code seconds * 1e9} overflowed a long at
   * 9223372037 seconds and moved the clock backwards by minutes (issue #9338); a time of day only depends on the
   * remainder of the duration modulo 24 hours, which is computed first.
   */
  private static long clockNanosOfDay(final CypherDuration dur) {
    return (dur.getSeconds() % 86400L) * 1_000_000_000L + dur.getNanosAdjustment();
  }

  private static boolean isInteger(final Number num) {
    return num instanceof Integer || num instanceof Long || num instanceof Short || num instanceof Byte;
  }

  @Override
  public boolean isAggregation() {
    return left.isAggregation() || right.isAggregation();
  }

  @Override
  public boolean containsAggregation() {
    return left.containsAggregation() || right.containsAggregation();
  }

  @Override
  public String getText() {
    return text;
  }

  public Expression getLeft() {
    return left;
  }

  public Operator getOperator() {
    return operator;
  }

  public Expression getRight() {
    return right;
  }
}
