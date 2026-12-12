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

import com.arcadedb.function.geo.CypherPointFunction;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.executor.CypherValues;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.query.opencypher.temporal.CypherTemporalValue;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.BinaryComparator;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.Temporal;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.List;
import java.util.Map;

/**
 * Comparison expression for WHERE clauses.
 * Supports: =, !=, <, >, <=, >=
 * Example: n.age > 30, n.name = 'Alice'
 */
public class ComparisonExpression implements BooleanExpression {
  public enum Operator {
    EQUALS("="),
    NOT_EQUALS("!="),
    LESS_THAN("<"),
    GREATER_THAN(">"),
    LESS_THAN_OR_EQUAL("<="),
    GREATER_THAN_OR_EQUAL(">=");

    private final String symbol;

    Operator(final String symbol) {
      this.symbol = symbol;
    }

    public String getSymbol() {
      return symbol;
    }

    public static Operator fromString(final String str) {
      return switch (str) {
        case "=" -> EQUALS;
        case "!=" -> NOT_EQUALS;
        case "<" -> LESS_THAN;
        case ">" -> GREATER_THAN;
        case "<=" -> LESS_THAN_OR_EQUAL;
        case ">=" -> GREATER_THAN_OR_EQUAL;
        default -> throw new IllegalArgumentException("Unknown operator: " + str);
      };
    }
  }

  // Element comparators of the list comparison below, shared rather than allocated per element pair: they carry no operand
  // and their memos are immutable snapshots behind a volatile, so concurrent evaluators can use them
  private static final ComparisonExpression ELEMENT_EQUALS       = valueComparator(Operator.EQUALS);
  private static final ComparisonExpression ELEMENT_LESS_THAN    = valueComparator(Operator.LESS_THAN);
  private static final ComparisonExpression ELEMENT_GREATER_THAN = valueComparator(Operator.GREATER_THAN);
  // listOrder() answer for two lists whose first pair that is not equal has no order
  private static final int                  UNORDERED            = 2;

  private final Expression left;
  private final Operator operator;
  private final Expression right;

  // Single-slot memo so an invariant temporal operand (e.g. a bound $parameter re-evaluated on every
  // scanned row) is wrapped into a CypherTemporalValue once instead of allocating a fresh wrapper per
  // row. volatile + an immutable {raw, coerced} pair keeps concurrent evaluators from seeing a torn pair.
  private volatile Object[] temporalCoercionMemo;
  // Single-slot memo of the zone adoption below, {raw, zone, adjusted}: the zone-less operand is typically an invariant
  // parameter and the stored datetimes it is compared with typically share one zone, so this keeps that comparison
  // allocation-free per row, like the coercion memo above.
  private volatile Object[] zoneAdoptionMemo;

  public ComparisonExpression(final Expression left, final Operator operator, final Expression right) {
    this.left = left;
    this.operator = operator;
    this.right = right;
  }

  @Override
  public boolean evaluate(final Result result, final CommandContext context) {
    final Object ternary = evaluateTernary(result, context);
    return Boolean.TRUE.equals(ternary);
  }

  @Override
  public Object evaluateTernary(final Result result, final CommandContext context) {
    final Object leftValue;
    final Object rightValue;

    if (left instanceof FunctionCallExpression || right instanceof FunctionCallExpression) {
      leftValue = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(left, result, context);
      rightValue = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(right, result, context);
    } else {
      leftValue = left.evaluate(result, context);
      rightValue = right.evaluate(result, context);
    }

    return evaluateWithValues(leftValue, rightValue, result, context);
  }

  /**
   * {@link #evaluateWithValues(Object, Object)} for a caller that evaluated this comparison's own operands against
   * {@code result}: also applies the declared-type coercion, which needs the row to find the record an operand reads.
   * Without a context only a property of a bound variable ({@code n.v}) is resolved; with one, every spelling of a stored
   * property read is (#9701).
   */
  public Object evaluateWithValues(final Object leftValue, final Object rightValue, final Result result) {
    return evaluateWithValues(leftValue, rightValue, result, null);
  }

  public Object evaluateWithValues(final Object leftValue, final Object rightValue, final Result result,
      final CommandContext context) {
    final Object plain = compareValuesTernary(leftValue, rightValue);

    // A declaration defines the text form of its values: a property declared STRING holds the text of what was written into
    // it ('1' for 1), any other declaration reads a text written into it as its own type (5 for '5' in an INTEGER). = and <>
    // also compare the stored value with what the other operand would be stored as, so a pattern finds what it stored
    // (issues #9695, #9794). On top of the plain comparison, not instead of it, so an equality it already grants (a RID
    // spelled as text against its id()) stands. Only a text met by a non-text pays for the schema lookup
    if (((operator == Operator.EQUALS && !Boolean.TRUE.equals(plain)) || (operator == Operator.NOT_EQUALS && !Boolean.FALSE.equals(
        plain))) && InlineProperties.isTextAgainstNonText(leftValue, rightValue)) {
      final Object storedRight = toDeclaredValue(left, rightValue, result, context);
      if (storedRight != rightValue)
        return compareValuesTernary(leftValue, storedRight);
      final Object storedLeft = toDeclaredValue(right, leftValue, result, context);
      if (storedLeft != leftValue)
        return compareValuesTernary(storedLeft, rightValue);
    }

    return plain;
  }

  /**
   * The value {@code operand} would be stored as in the property {@code propertySide} reads, when that is a property of a
   * record declared with a scalar type; the operand itself otherwise, so the Cypher typing of {@code =} is untouched
   * wherever no declaration says what the stored value stands for. Every spelling of the read counts ({@code n.v},
   * {@code n['v']}, {@code properties(n).v}, {@code a.link.v}, see {@link PropertyReadExpression}), so they all answer as
   * {@code n.v} does (#9701). A value projected first ({@code WITH n.v AS v}) carries no record, and keeps the Cypher typing.
   */
  static Object toDeclaredValue(final Expression propertySide, final Object operand, final Result result,
      final CommandContext context) {
    final PropertyReadExpression.PropertyRead read = PropertyReadExpression.of(propertySide, result, context);
    if (read == null || read.record() == null)
      return operand;
    final Object stored = InlineProperties.declaredValue(read.record(), read.key(), operand);
    return stored != null ? stored : operand;
  }

  /**
   * Compares two already evaluated values with this operator's Cypher semantics, without the declared-type coercion of
   * issues #9695 and #9794, which needs the row the operands were read from: a caller that evaluated this comparison's own operands
   * uses {@link #evaluateWithValues(Object, Object, Result)}.
   */
  public Object evaluateWithValues(final Object leftValue, final Object rightValue) {
    return compareValuesTernary(leftValue, rightValue);
  }

  /**
   * Returns a comparator that applies this operator's Cypher semantics to two already-evaluated values,
   * for callers that must agree with the operator but do not have operand expressions to hand (e.g. the
   * IN operator comparing the left operand against each list element, issue #5293). The result is usable
   * only through {@link #evaluateWithValues(Object, Object)}: it carries no operand expressions, so
   * {@link #evaluate(Result, CommandContext)}, {@link #evaluateTernary(Result, CommandContext)} and
   * {@link #getText()} do not apply to it. Reuse one instance per call site rather than allocating per
   * comparison, so the temporal coercion memo stays effective.
   */
  public static ComparisonExpression valueComparator(final Operator operator) {
    return new ComparisonExpression(null, operator, null);
  }

  private Object compareValuesTernary(final Object left, final Object right) {
    // In OpenCypher, any comparison involving null returns null
    if (left == null || right == null)
      return null;

    // id()/elementId() interop: id() now returns a Long-encoded RID (Neo4j-compatible, issue #4183).
    // Legacy queries still pass an RID string parameter (e.g. {@code WHERE id(n) = "#1:0"}). Coerce
    // the Long-encoded side to its RID-string form and compare as RIDs, so the legacy pattern keeps
    // working without forcing callers to migrate. Both equality and ordering use the encoded long so
    // ordering stays consistent with id() / RID natural order. Only the RID-string form is coerced -
    // numeric strings are ambiguous and treating them as ids would break the Cypher TCK invariant
    // that 5 = "5" returns false. The text stands for that long, compared as any number is: a FLOAT is not
    // truncated first, which made 1.5 equal to the id 1 (issue #11933).
    if (left instanceof Number && right instanceof String rightStr && RID.is(rightStr))
      return compareValuesTernary(left, IdFunction.encodeRidAsLong(new RID(rightStr)));
    if (left instanceof String leftStr && right instanceof Number && RID.is(leftStr))
      return compareValuesTernary(IdFunction.encodeRidAsLong(new RID(leftStr)), right);

    // Graph entities compare by record identity even when different implementations represent them.
    // This is common when a Graph Analytical View vertex is compared with a regular OLTP vertex (#6010).
    // Two parallel lightweight edges of one type over the same ordered pair share their RID but are two
    // relationships, which the RID cannot tell apart and LightEdgeRID.isSameEdge can (issue #10008)
    if (left instanceof Identifiable leftIdentifiable
        && right instanceof Identifiable rightIdentifiable) {
      final RID leftRid = leftIdentifiable.getIdentity();
      final RID rightRid = rightIdentifiable.getIdentity();
      // An embedded document has no RID and is equal to another by its content, which its own equals() compares; against a record
      // it is never equal (issue #10380)
      final boolean equal = leftRid != null && rightRid != null ? LightEdgeRID.isSameEdge(leftRid, rightRid)
          : leftRid == null && rightRid == null && leftIdentifiable.equals(rightIdentifiable);
      if (operator == Operator.EQUALS)
        return equal;
      if (operator == Operator.NOT_EQUALS)
        return !equal;
      return null;
    }

    // Temporal comparison. Coerce native java.time / java.util.Date operands into Cypher temporal
    // values first, so a native temporal parameter (e.g. a datetime sent over Bolt, which resolves to
    // a raw java.time value) compares against a stored temporal instead of silently not matching.
    // Hot path: coerceTemporal short-circuits on the common numeric/string/boolean operand with a
    // single instanceof pair, and memoizes an invariant temporal operand to avoid per-row allocation.
    Object leftTemporal = coerceTemporal(left);
    Object rightTemporal = coerceTemporal(right);
    // A java.util.Date or Instant carries an instant and no zone, and coerces to UTC only for want of one. Against a
    // zoned datetime it takes that operand's zone, so it equals every datetime at its instant rather than only the
    // UTC ones: datetimes at one instant in different zones are distinct values (issue #8300).
    // Only against a genuinely zoned operand: two zone-less ones are both UTC already.
    // A datetime read from a stored property is the same: it carries a zone the engine materialized, not one chosen
    // (issue #9325), and the property read has already wrapped it, so it is flagged zone-less on the wrapper.
    final boolean leftZoneless = left instanceof Date || left instanceof Calendar || left instanceof Instant || isStoredZoneless(left);
    final boolean rightZoneless = right instanceof Date || right instanceof Calendar || right instanceof Instant || isStoredZoneless(right);
    if (leftZoneless && !rightZoneless && rightTemporal instanceof CypherDateTime zoned)
      leftTemporal = adoptZone(left, (CypherDateTime) leftTemporal, zoned.getValue().getZone());
    else if (rightZoneless && !leftZoneless && leftTemporal instanceof CypherDateTime zoned)
      rightTemporal = adoptZone(right, (CypherDateTime) rightTemporal, zoned.getValue().getZone());
    if (leftTemporal instanceof CypherTemporalValue && rightTemporal instanceof CypherTemporalValue) {
      // Durations are equal or not, component by component (P1D <> PT24H), and are not comparable: neither is less than the
      // other, so < and > answer null, and <= and >= answer only what equality settles. Neo4j answers the same; the order
      // compareTo gives them is the ORDER BY order (issue #10200)
      if (leftTemporal instanceof CypherDuration || rightTemporal instanceof CypherDuration) {
        final boolean equal = leftTemporal.equals(rightTemporal);
        return switch (operator) {
          case EQUALS -> equal;
          case NOT_EQUALS -> !equal;
          case LESS_THAN_OR_EQUAL, GREATER_THAN_OR_EQUAL -> equal ? Boolean.TRUE : null;
          case LESS_THAN, GREATER_THAN -> null;
        };
      }
      try {
        // A local and a zoned datetime are two types: never equal, and not comparable (issue #10200, as in Neo4j). The
        // exception is a DATETIME read from storage, which ArcadeDB keeps as an instant and reads back as a local datetime
        // in UTC: it compares with a zoned datetime by instant, so a filter on a stored DATETIME against a datetime()
        // literal or parameter keeps working. A raw LocalDateTime operand comes from storage or a driver, never from a
        // localdatetime() of the query, and counts as stored: a java.time.LocalDateTime PARAMETER therefore compares with a
        // zoned datetime by instant (read as UTC) as well, a deliberate deviation from Neo4j, which answers null.
        final int cmp;
        if (leftTemporal instanceof CypherLocalDateTime local && rightTemporal instanceof CypherDateTime zoned) {
          if (!isStoredLocal(left, local) && !isInstantLike(right))
            return differentTypes();
          cmp = local.getValue().toInstant(ZoneOffset.UTC).compareTo(zoned.getValue().toInstant());
        } else if (leftTemporal instanceof CypherDateTime zoned && rightTemporal instanceof CypherLocalDateTime local) {
          if (!isStoredLocal(right, local) && !isInstantLike(left))
            return differentTypes();
          cmp = zoned.getValue().toInstant().compareTo(local.getValue().toInstant(ZoneOffset.UTC));
        } else
          cmp = ((CypherTemporalValue) leftTemporal).compareTo((CypherTemporalValue) rightTemporal);
        return switch (operator) {
          case EQUALS -> cmp == 0;
          case NOT_EQUALS -> cmp != 0;
          case LESS_THAN -> cmp < 0;
          case GREATER_THAN -> cmp > 0;
          case LESS_THAN_OR_EQUAL -> cmp <= 0;
          case GREATER_THAN_OR_EQUAL -> cmp >= 0;
        };
      } catch (final IllegalArgumentException e) {
        // Different temporal types: for equality, return false/true; for ordering, return null
        return differentTypes();
      }
    }

    // Numeric comparison
    if (left instanceof Number && right instanceof Number) {
      // Use long comparison when both are integer types to avoid precision loss
      if ((left instanceof Long || left instanceof Integer) &&
          (right instanceof Long || right instanceof Integer)) {
        final long leftNum = ((Number) left).longValue();
        final long rightNum = ((Number) right).longValue();
        return switch (operator) {
          case EQUALS -> leftNum == rightNum;
          case NOT_EQUALS -> leftNum != rightNum;
          case LESS_THAN -> leftNum < rightNum;
          case GREATER_THAN -> leftNum > rightNum;
          case LESS_THAN_OR_EQUAL -> leftNum <= rightNum;
          case GREATER_THAN_OR_EQUAL -> leftNum >= rightNum;
        };
      }
      // A LONG past 2^53 (or a BigInteger) against a BigDecimal/Double/Float cannot meet in double precision: 2^53 and
      // 2^53 + 1 collapse onto the same double and a scan answered two rows where the index answered one (issue #8888)
      if (needsExactComparison((Number) left, (Number) right))
        return numericCompare(exactCompare((Number) left, (Number) right), 0);
      if (left instanceof Float || right instanceof Float) {
        final boolean equal = floatAwareEquals((Number) left, (Number) right);
        if (operator == Operator.EQUALS)
          return equal;
        if (operator == Operator.NOT_EQUALS)
          return !equal;
        // a FLOAT equal to the bound is neither below nor above it, so the four ordering operators agree with `=` and with the
        // index, which converts the bound to its FLOAT key (issue #8919)
        if (equal)
          return operator == Operator.LESS_THAN_OR_EQUAL || operator == Operator.GREATER_THAN_OR_EQUAL;
      }
      // A Float reaches the comparison through its decimal form, as the SQL comparator does: the primitive widening
      // reproduces the single precision rounding error, so a FLOAT property holding 0.05 did not equal the literal
      // 0.05 - which Cypher reads as a 64-bit float. Neo4j has no 32-bit float to disagree with (issue #7609).
      final double leftNum = toComparableDouble((Number) left);
      final double rightNum = toComparableDouble((Number) right);
      return switch (operator) {
        case EQUALS -> leftNum == rightNum;
        case NOT_EQUALS -> leftNum != rightNum;
        case LESS_THAN -> leftNum < rightNum;
        case GREATER_THAN -> leftNum > rightNum;
        case LESS_THAN_OR_EQUAL -> leftNum <= rightNum;
        case GREATER_THAN_OR_EQUAL -> leftNum >= rightNum;
      };
    }

    // Boolean comparison (booleans only compare with booleans)
    if (left instanceof Boolean && right instanceof Boolean) {
      // false < true in Cypher
      final int cmp = Boolean.compare((Boolean) left, (Boolean) right);
      return switch (operator) {
        case EQUALS -> cmp == 0;
        case NOT_EQUALS -> cmp != 0;
        case LESS_THAN -> cmp < 0;
        case GREATER_THAN -> cmp > 0;
        case LESS_THAN_OR_EQUAL -> cmp <= 0;
        case GREATER_THAN_OR_EQUAL -> cmp >= 0;
      };
    }

    // String comparison (strings only compare with strings), by code point, as the index orders them (issue #8422)
    if (left instanceof String && right instanceof String) {
      final int comparison = BinaryComparator.compareStrings((String) left, (String) right);
      return switch (operator) {
        case EQUALS -> comparison == 0;
        case NOT_EQUALS -> comparison != 0;
        case LESS_THAN -> comparison < 0;
        case GREATER_THAN -> comparison > 0;
        case LESS_THAN_OR_EQUAL -> comparison <= 0;
        case GREATER_THAN_OR_EQUAL -> comparison >= 0;
      };
    }

    // BINARY values compare by their bytes, unsigned, as ORDER BY, min()/max() and SQL do, and a BINARY value is not a list: coerced to
    // one, its bytes were compared as signed numbers, so 0x80 was below 0x7f, and the value equalled the list of the same numbers,
    // which no DISTINCT or GROUP BY key can follow (issue #10380)
    if (left instanceof byte[] || right instanceof byte[]) {
      if (!(left instanceof byte[] leftBytes && right instanceof byte[] rightBytes))
        return differentTypes();
      final int comparison = BinaryComparator.compareBytes(leftBytes, rightBytes);
      return switch (operator) {
        case EQUALS -> comparison == 0;
        case NOT_EQUALS -> comparison != 0;
        case LESS_THAN -> comparison < 0;
        case GREATER_THAN -> comparison > 0;
        case LESS_THAN_OR_EQUAL -> comparison <= 0;
        case GREATER_THAN_OR_EQUAL -> comparison >= 0;
      };
    }

    // List comparison (element-wise with null propagation).
    // Coerce List/Collection/array (incl. primitive arrays from numeric-array parameters, issue #4284) to a List.
    final List<Object> leftList = MultiValue.getMultiValueAsList(left);
    final List<Object> rightList = MultiValue.getMultiValueAsList(right);
    if (leftList != null && rightList != null) {
      if (operator == Operator.EQUALS || operator == Operator.NOT_EQUALS) {
        if (leftList.size() != rightList.size())
          return operator == Operator.NOT_EQUALS;
        boolean hasNull = false;
        for (int i = 0; i < leftList.size(); i++) {
          final Object elemResult = ELEMENT_EQUALS.compareValuesTernary(leftList.get(i), rightList.get(i));
          if (elemResult == null)
            hasNull = true;
          else if (!Boolean.TRUE.equals(elemResult))
            return operator == Operator.NOT_EQUALS;
        }
        if (hasNull)
          return null;
        return operator == Operator.EQUALS;
      }
      // List ordering: lexicographic comparison with null propagation
      final int order = listOrder(leftList, rightList);
      if (order == UNORDERED)
        return null;
      return switch (operator) {
        case LESS_THAN -> order < 0;
        case GREATER_THAN -> order > 0;
        case LESS_THAN_OR_EQUAL -> order <= 0;
        case GREATER_THAN_OR_EQUAL -> order >= 0;
        default -> null;
      };
    }

    // Map comparison with 3VL null propagation
    if (left instanceof Map && right instanceof Map) {
      final Map<?, ?> leftMap = (Map<?, ?>) left;
      final Map<?, ?> rightMap = (Map<?, ?>) right;
      if (operator == Operator.EQUALS || operator == Operator.NOT_EQUALS) {
        final Boolean equal = mapsEqual(leftMap, rightMap);
        if (equal == null)
          return null;
        return operator == Operator.EQUALS ? equal : !equal;
      }
      // Points have no order under < and >, but two equal points are <= and >= each other, as in Neo4j (issue #12274)
      if ((operator == Operator.LESS_THAN_OR_EQUAL || operator == Operator.GREATER_THAN_OR_EQUAL)
          && CypherValues.isPointShaped(leftMap) && CypherValues.isPointShaped(rightMap)
          && Boolean.TRUE.equals(mapsEqual(leftMap, rightMap)))
        return true;
      if (CypherValues.isPointShaped(leftMap) || CypherValues.isPointShaped(rightMap))
        return null;
      // Two ordinary maps are ordered as Neo4j orders them (issue #14019)
      final int order = mapOrder(leftMap, rightMap);
      if (order == UNORDERED)
        return null;
      return switch (operator) {
        case LESS_THAN -> order < 0;
        case GREATER_THAN -> order > 0;
        case LESS_THAN_OR_EQUAL -> order <= 0;
        case GREATER_THAN_OR_EQUAL -> order >= 0;
        default -> null;
      };
    }

    // Same-type objects: use equals() for = and <> (handles nodes, relationships, etc.)
    if (left.getClass().equals(right.getClass())) {
      if (operator == Operator.EQUALS)
        return left.equals(right);
      if (operator == Operator.NOT_EQUALS)
        return !left.equals(right);
    }

    // For = and <>, different types are simply not equal (return false/true)
    if (operator == Operator.EQUALS)
      return false;
    if (operator == Operator.NOT_EQUALS)
      return true;

    // For ordering operators (<, >, <=, >=), incompatible types return null
    return null;
  }

  @Override
  public String getText() {
    return left.getText() + " " + operator.getSymbol() + " " + right.getText();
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

  /**
   * Wrap a native {@code java.time} / {@code java.util.Date} operand into its Cypher temporal type,
   * returning any other value unchanged. Non-temporal operands (the common numeric/string/boolean case)
   * short-circuit on two instanceof checks; an invariant temporal operand re-evaluated across rows
   * (typically a bound parameter) is coerced once and served from a single-slot memo thereafter.
   */
  private Object coerceTemporal(final Object value) {
    if (!TemporalUtil.isNativeTemporal(value))
      return value;
    if (value instanceof Timestamp)
      return TemporalUtil.fromCoreJavaType(value); // its nanos move below the millis the memo key checks, see dateMillis()
    final Object[] memo = temporalCoercionMemo;
    if (memo != null && memo[0] == value && (long) memo[2] == dateMillis(value))
      return memo[1];
    final Object coerced = TemporalUtil.fromCoreJavaType(value);
    temporalCoercionMemo = new Object[] { value, coerced, dateMillis(value) };
    return coerced;
  }

  /**
   * Lexicographic order of two lists: -1, 0 or 1, or {@link #UNORDERED} when the first pair that is not equal has no order (a null
   * element, NaN, values of two types). A nested pair of lists recurses here once, so the cost grows with the nesting depth and not
   * with 2 or 3 comparisons per level, which is what asking =, < and then > of each nested pair cost.
   */
  private static int listOrder(final List<Object> leftList, final List<Object> rightList) {
    final int minSize = Math.min(leftList.size(), rightList.size());
    for (int i = 0; i < minSize; i++) {
      final int order = elementOrder(leftList.get(i), rightList.get(i));
      if (order != 0)
        return order;
    }
    return Integer.signum(Integer.compare(leftList.size(), rightList.size()));
  }

  private static int elementOrder(final Object left, final Object right) {
    // Two lists reach the list branch of compareValuesTernary (a BINARY value is an array, yet compared by its bytes before it)
    if (left != null && right != null && !(left instanceof byte[]) && !(right instanceof byte[])) {
      final List<Object> leftList = MultiValue.getMultiValueAsList(left);
      if (leftList != null) {
        final List<Object> rightList = MultiValue.getMultiValueAsList(right);
        if (rightList != null)
          return listOrder(leftList, rightList);
      }
      // Two maps that are not points likewise recurse once (issue #14019)
      if (left instanceof Map<?, ?> leftMap && right instanceof Map<?, ?> rightMap && !CypherValues.isPointShaped(leftMap)
          && !CypherValues.isPointShaped(rightMap))
        return mapOrder(leftMap, rightMap);
    }
    final Object equal = ELEMENT_EQUALS.compareValuesTernary(left, right);
    if (equal == null)
      return UNORDERED; // null element makes ordering undefined
    if (Boolean.TRUE.equals(equal))
      return 0;
    final Object less = ELEMENT_LESS_THAN.compareValuesTernary(left, right);
    if (less == null)
      return UNORDERED;
    if (Boolean.TRUE.equals(less))
      return -1;
    // Not equal and not less is greater only when the pair can be ordered at all: NaN is neither (issue #13856), and a list holding
    // it has no order at that position, as Neo4j answers
    return Boolean.TRUE.equals(ELEMENT_GREATER_THAN.compareValuesTernary(left, right)) ? 1 : UNORDERED;
  }

  /**
   * Order of two maps that are not points, as Neo4j orders them (issue #14019): -1, 0 or 1, or {@link #UNORDERED}. The map with fewer
   * entries is the smaller; for the same size the keys, sorted, decide one by one; with the same keys the values decide in the order
   * of their keys, as {@link #elementOrder} orders them, so a null, a NaN or two values of two types make the answer unknown. The keys
   * are compared by their text, the same order {@code ORDER BY} gives maps ({@code CypherFunctionHelper.compareMaps}), and the values
   * are read with the map's own keys, so two keys of one text in a Java parameter map (1 and '1') are never merged into one entry.
   */
  private static int mapOrder(final Map<?, ?> leftMap, final Map<?, ?> rightMap) {
    final int size = leftMap.size();
    if (size != rightMap.size())
      return Integer.signum(Integer.compare(size, rightMap.size()));
    final Object[] leftKeys = sortedKeys(leftMap);
    final Object[] rightKeys = sortedKeys(rightMap);
    // A map that changed size under the comparison (a concurrent Java parameter map) is not ordered against the other
    if (leftKeys.length != size || rightKeys.length != size)
      return UNORDERED;
    for (int i = 0; i < size; i++) {
      final int order = compareKeys(leftKeys[i], rightKeys[i]);
      if (order != 0)
        return Integer.signum(order);
    }
    for (int i = 0; i < size; i++) {
      final int order = elementOrder(leftMap.get(leftKeys[i]), rightMap.get(rightKeys[i]));
      if (order != 0)
        return order;
    }
    return 0;
  }

  // One key array per map and comparison: an ordering of two maps is rare and the maps are a few keys long, so no cache is kept
  private static Object[] sortedKeys(final Map<?, ?> map) {
    final Object[] keys = map.keySet().toArray();
    if (keys.length > 1)
      Arrays.sort(keys, ComparisonExpression::compareKeys);
    return keys;
  }

  private static int compareKeys(final Object left, final Object right) {
    return BinaryComparator.compareStrings(String.valueOf(left), String.valueOf(right));
  }

  /** Values of two types: never equal, and neither less nor greater than the other. */
  private Boolean differentTypes() {
    return switch (operator) {
      case EQUALS -> false;
      case NOT_EQUALS -> true;
      default -> null;
    };
  }

  private static boolean isStoredLocal(final Object raw, final CypherLocalDateTime coerced) {
    return raw instanceof LocalDateTime || coerced.isStored();
  }

  /**
   * Whether the operand is an instant without a zone of its own: a {@code java.util.Date}, a {@code java.util.Calendar}
   * or a {@code java.time.Instant}. It carries no wall clock of its own, so against a local datetime it is read as UTC and
   * compares with it by instant, as the value a DATETIME column holds (issue #11575). A zoned datetime is not one of them:
   * it names a wall clock, so a local datetime is a different value from it and never equals it, as in Neo4j 5.26
   * (issue #13816).
   */
  private static boolean isInstantLike(final Object raw) {
    return raw instanceof Date || raw instanceof Calendar || raw instanceof Instant;
  }

  private static boolean isStoredZoneless(final Object value) {
    return value instanceof CypherDateTime dateTime && dateTime.isZoneless();
  }

  private CypherDateTime adoptZone(final Object raw, final CypherDateTime coerced, final ZoneId zone) {
    if (raw instanceof Timestamp)
      return new CypherDateTime(coerced.getValue().withZoneSameInstant(zone)); // not memoized, as in coerceTemporal()
    final Object[] memo = zoneAdoptionMemo;
    // A stored datetime is wrapped afresh per row: equal immutable wrappers share one adoption. equals() ignores the
    // zone-less flag, which is fine because an adoption only runs for the zone-less side of a comparison
    if (memo != null && (memo[0] == raw || (raw instanceof CypherDateTime && isStoredZoneless(raw) && isStoredZoneless(memo[0]) && raw.equals(memo[0]))) && (long) memo[3] == dateMillis(raw)
        && memo[1].equals(zone))
      return (CypherDateTime) memo[2];
    final CypherDateTime adjusted = new CypherDateTime(coerced.getValue().withZoneSameInstant(zone));
    zoneAdoptionMemo = new Object[] { raw, zone, adjusted, dateMillis(raw) };
    return adjusted;
  }

  /**
   * The memos key an operand by identity, which is enough for the immutable java.time values but not for a
   * java.util.Date: the same instance can be moved with setTime() between two evaluations and would be answered from
   * the memo with the value it had before. Its millis are part of the key; any other operand keys as 0.
   */
  private static long dateMillis(final Object value) {
    if (value instanceof Date date)
      return date.getTime();
    return value instanceof Calendar calendar ? calendar.getTimeInMillis() : 0L;
  }

  private Boolean numericCompare(final long leftNum, final long rightNum) {
    return switch (operator) {
      case EQUALS -> leftNum == rightNum;
      case NOT_EQUALS -> leftNum != rightNum;
      case LESS_THAN -> leftNum < rightNum;
      case GREATER_THAN -> leftNum > rightNum;
      case LESS_THAN_OR_EQUAL -> leftNum <= rightNum;
      case GREATER_THAN_OR_EQUAL -> leftNum >= rightNum;
    };
  }

  /**
   * Whether the pair must be compared as decimals because double precision cannot tell its members apart. The answer is
   * deliberately not transitive across types, as in SQL: a Double is read through its shortest decimal form, so
   * {@code 2^53 + 1} (long) differs from {@code 2^53.0} (double) while {@code 0.1d} equals the decimal {@code 0.1}.
   */
  private static boolean needsExactComparison(final Number left, final Number right) {
    // the common Double/Float pairs leave at once: only a long, a BigInteger or a BigDecimal can lose precision
    if (!(left instanceof Long || left instanceof BigInteger || left instanceof BigDecimal || right instanceof Long
        || right instanceof BigInteger || right instanceof BigDecimal))
      return false;
    if (!isFinite(left) || !isFinite(right))
      return false;
    if (left instanceof BigInteger || right instanceof BigInteger || isLongBeyondDoublePrecision(left)
        || isLongBeyondDoublePrecision(right))
      return true;
    // An exact long still collides with a decimal that is not exact as a double: 2^53 against 2^53 + 1 as a BigDecimal.
    // Two decimals compare as decimals. A BigDecimal against a Double deliberately stays in double precision, as SQL does
    // (Type.numbersEqual): 0.1d must equal the decimal 0.1
    return left instanceof BigDecimal && (isIntegral(right) || right instanceof BigDecimal)
        || right instanceof BigDecimal && isIntegral(left);
  }

  private static boolean isIntegral(final Number value) {
    return value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte;
  }

  private static boolean isLongBeyondDoublePrecision(final Number value) {
    return value instanceof Long l && !Type.isExactAsDouble(l);
  }

  private static boolean isFinite(final Number value) {
    return !(value instanceof Double || value instanceof Float) || Double.isFinite(value.doubleValue());
  }

  private static int exactCompare(final Number left, final Number right) {
    // A floating point number meeting an integer is read by its BINARY value: past 2^53 its shortest decimal is not the
    // number it holds (2^60 prints as 1.152921504606847E18), which would order it wrongly against a neighbouring long
    final boolean binary = !(left instanceof BigDecimal) && !(right instanceof BigDecimal);
    return toExactDecimal(left, binary).compareTo(toExactDecimal(right, binary));
  }

  /**
   * Reads a Double through its shortest decimal form ({@code BigDecimal.valueOf}) against a BigDecimal, as
   * {@link Type#normalizeNumberForKey} does for GROUP BY and the indexes, so {@code 0.1d} meets the decimal 0.1. Against
   * an integer ({@code binary}) it reads the exact binary value instead.
   */
  private static BigDecimal toExactDecimal(final Number value, final boolean binary) {
    return switch (value) {
      case BigDecimal bigDecimal -> bigDecimal;
      case BigInteger bigInteger -> new BigDecimal(bigInteger);
      case Double d -> binary ? new BigDecimal(d) : BigDecimal.valueOf(d);
      case Float f -> binary ? new BigDecimal(Type.widenFloat(f)) : BigDecimal.valueOf(Type.widenFloat(f));
      default -> BigDecimal.valueOf(value.longValue());
    };
  }

  /** Cypher equality where a FLOAT also equals the double that narrows to it (issue #8882): 0 equals -0, NaN equals nothing. */
  public static boolean floatAwareEquals(final Number left, final Number right) {
    // An integer past 2^53 (or a BigInteger, or a decimal) against a floating point number is read in exact arithmetic, as the
    // comparison operators do: 2^53 + 1 and 2^53.0 collapse onto one double, and the inline maps of MERGE and of relationship
    // patterns, which compare through here, took them for the same number
    if (needsExactComparison(left, right))
      return exactCompare(left, right) == 0;
    final double l = toComparableDouble(left);
    final double r = toComparableDouble(right);
    if (Double.isNaN(l) || Double.isNaN(r))
      return false;
    return l == r || Type.numbersEqual(left, right);
  }

  /**
   * Widens a number for comparison, reading a {@link Float} through its decimal form rather than its bits. See
   * {@link Type#widenFloat}: this evaluator is the authoritative answer for a Cypher predicate, so it has to agree
   * with what the SQL comparator answers over the same records.
   *
   * @param value the operand (never {@code null})
   *
   * @return the operand as a double
   */
  private static double toComparableDouble(final Number value) {
    return value instanceof Float float1 ? Type.widenFloat(float1) : value.doubleValue();
  }


  /**
   * Equality of two maps with 3VL null propagation: {@code false} when the key sets or any pair of values differ, {@code null}
   * when no pair differs but a pair holds a null, {@code true} otherwise.
   */
  private static Boolean mapsEqual(final Map<?, ?> leftMap, final Map<?, ?> rightMap) {
    // Different key sets means definitely not equal
    if (!leftMap.keySet().equals(rightMap.keySet()))
      return Boolean.FALSE;
    // Same key set: compare values with 3VL
    boolean hasNull = false;
    for (final Object key : leftMap.keySet()) {
      final Object lv = leftMap.get(key);
      final Object rv = rightMap.get(key);
      // A point stored before issue #11113 spells its crs WGS-84, one built since wgs-84: the same reference system. Both maps
      // hold a crs here, so a point is a map with numeric x/y: an ordinary map with a crs key compares as written.
      if ("crs".equals(key) && lv instanceof String lc && rv instanceof String rc && lc.equalsIgnoreCase(rc)
          && CypherPointFunction.sridOfCrs(lc) != null && CypherValues.isPointShaped(leftMap) && CypherValues.isPointShaped(rightMap))
        continue;
      final Object cmp = new ComparisonExpression(
          new LiteralExpression(lv, ""), Operator.EQUALS,
          new LiteralExpression(rv, "")).evaluateTernary(null, null);
      if (cmp == null)
        hasNull = true;
      else if (!Boolean.TRUE.equals(cmp))
        return Boolean.FALSE;
    }
    return hasNull ? null : Boolean.TRUE;
  }
}
