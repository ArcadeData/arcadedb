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

import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.LongRangeList;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.ref.WeakReference;
import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * IN expression for WHERE clauses.
 * Example: n.name IN ['Alice', 'Bob', 'Charlie']
 * <p>
 * There is no negated form of this node, because Cypher has no {@code NOT IN} operator - Neo4j has none either,
 * and this parser rejects {@code x NOT IN list} outright. The negation is written {@code NOT x IN list} and parses
 * as a {@code TernaryLogicalExpression(NOT)} around this node, so neither of the two places that build it ever had
 * a second shape to pass. It carried an {@code isNot} flag anyway, fixed at false at both, which made every
 * three-valued answer below read as a choice it was not making.
 */
public class InExpression implements BooleanExpression {
  /** {@code 2^53}: the first magnitude at which a double stops representing every long exactly. */
  private static final double EXACT_DOUBLE_LIMIT = 9007199254740992d;

  /**
   * The size above which a list met again on a later row is answered from a {@link ListLookup}. A short list is walked: the
   * walk costs less than the hash, and the memo is then never written, so a small list built per row ({@code x IN [a, b]})
   * pays nothing for it.
   */
  private static final int LOOKUP_MIN_SIZE = 16;

  /** The contexts a {@link ListMemo} remembers at most, beyond which it forgets them and they build their lookup again. */
  private static final int MAX_MEMO_OWNERS = 64;

  /**
   * The key the right sides a context evaluated once for its whole execution are kept under (see {@link #constantFor}).
   * Space-prefixed like every internal name, so no Cypher or SQL variable can read or shadow it.
   */
  private static final String EXECUTION_CONSTANTS_KEY = " cypherInConstants";

  /**
   * The expression types a right side evaluated once per execution may be built from (see {@link #isConstantPerExecution}): they
   * compute their value from their operands and read nothing else. Matched by exact class, so a subclass is not one of them.
   * {@code ListIndexExpression} is not one: {@code $doc['name']} reads a property of the record a parameter holds, as
   * {@code $doc.name} does.
   */
  private static final Set<Class<?>> PURE_EXPRESSIONS = Set.of(LiteralExpression.class, ParameterExpression.class,
      VariableExpression.class, ListExpression.class, MapExpression.class, ArithmeticExpression.class,
      ListComprehensionExpression.class, ListSliceExpression.class, FunctionCallExpression.class, BooleanWrapperExpression.class,
      ComparisonExpressionWrapper.class);

  /** The predicate types such a right side may hold, in the filter of a comprehension. */
  private static final Set<Class<?>> PURE_PREDICATES = Set.of(ComparisonExpression.class, LogicalExpression.class,
      IsNullExpression.class);

  /**
   * The functions such a right side may call: they answer from their arguments alone, the same on every call, and read no record
   * (which {@code keys()} or {@code labels()} of a parameter would, and a statement may change it between two rows). Only a
   * deterministic function that reads nothing but its arguments may be added: {@code rand()}, {@code timestamp()} or any function
   * reading the database would be answered once for every row.
   */
  private static final Set<String> PURE_FUNCTIONS = Set.of("range", "tostring", "tointeger", "tofloat", "toboolean", "tolower",
      "toupper", "trim", "ltrim", "rtrim", "replace", "substring", "left", "right", "split", "reverse", "abs", "coalesce");

  private final Expression expression;
  private final List<Expression> list;

  /**
   * The right side when it is a list literal of literals ({@code x IN ['a', 'b', ...]}): one list for every row, so the
   * lookup built for it is reused (issue #11682). Evaluating the literal builds a new list per row, which no lookup would
   * ever recognize. Null for any other right side.
   */
  private final List<Object> literalList;

  /**
   * Whether the right side is the same on every row of one execution without being a list of literals (see
   * {@link #isConstantPerExecution}): it is then evaluated once per execution, and answered from the lookup built for that value
   * (issue #12725). The literals of a cached statement are extracted into parameters, so {@code x IN ['a', 'b', ...]} reaches this
   * node as {@code x IN [$p0, $p1, ...]}: it is not a list of literals any more, and evaluating it built a new list on every row,
   * which was walked, never hashed.
   */
  private final boolean constantPerExecution;

  /**
   * Whether the right side is one value whose type is only known at run time, see {@link #listOperand(Object, boolean)}. Set when
   * the node is built from the expression alone, and widened once by {@link #markRightSideTypedAtRunTime} when the statement is
   * parsed, from what its variables are bound to, before any execution can read it. Volatile for the rule every node of a parallel
   * scan holds (final or volatile, issue #11926).
   */
  private volatile boolean rightSideTypedAtRunTime;

  /**
   * The list the last row was asked about, and its lookup once built; see {@link #lookupFor}. One immutable holder in a
   * volatile field, because the node of a cached plan is shared by concurrent executions, and the rows of one execution can
   * be evaluated by several threads, each in its own context (the workers of a parallel scan) or in one (a parallel walk).
   */
  private volatile ListMemo listMemo;

  /**
   * The identity hash of the last list {@link #lookupFor} was asked about and did not find in the memo; a heuristic, racy on
   * purpose: a lost or stale value only hashes a list one row early or one row late, never changes an answer. Volatile so the
   * node keeps the rule every node of a parallel scan holds (final or volatile, issue #11926), but read and written through
   * {@link #LAST_SEEN_IDENTITY} in opaque mode: no fence on the per-row {@code x IN n.tags} path, which writes it on every
   * row, while the value still reaches the other threads.
   */
  private volatile int lastSeenIdentity;

  private static final VarHandle LAST_SEEN_IDENTITY;

  static {
    try {
      LAST_SEEN_IDENTITY = MethodHandles.lookup().findVarHandle(InExpression.class, "lastSeenIdentity", int.class);
    } catch (final ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  // Membership is equality against each element, so the element check reuses the = operator's
  // comparator (issue #5293) rather than a second, drifting implementation. Held per AST node so no
  // wrapper is allocated per element per row.
  private final ComparisonExpression equalityComparator = ComparisonExpression.valueComparator(ComparisonExpression.Operator.EQUALS);

  public InExpression(final Expression expression, final List<Expression> list) {
    this.expression = expression;
    this.list = list;
    this.literalList = literalList(list);
    this.constantPerExecution = literalList == null && isConstantPerExecution(list);
    this.rightSideTypedAtRunTime = list.size() == 1 && isTypedAtRunTime(list.get(0));
  }

  @Override
  public boolean evaluate(final Result result, final CommandContext context) {
    final Object ternary = evaluateTernary(result, context);
    return Boolean.TRUE.equals(ternary);
  }

  @Override
  public Object evaluateTernary(final Result result, final CommandContext context) {
    final Object value = evaluateOperand(expression, result, context);

    // Iterable of values to compare against. For lists/Object[]/collections this is a zero-copy view;
    // primitive arrays (long[], double[], ...) are auto-boxed by getMultiValueAsList in a single pass.
    final Iterable<?> valuesToCheck;

    if (list.size() == 1) {
      // Single expression on RHS (e.g., x IN listVar, x IN func(), x IN [1,2,3]). Evaluate and unwrap.
      final Expression listItem = list.get(0);
      final ExecutionConstant constant = constantPerExecution && context != null ? constantFor(listItem, result, context) : null;
      final Object listValue;
      if (literalList != null)
        listValue = literalList;
      else if (constant != null)
        listValue = constant.value;
      else
        listValue = evaluateOperand(listItem, result, context);

      if (listValue == null)
        return null; // x IN null -> null

      // A list that is the same on every row (a parameter, a literal, a value bound before the MATCH) is answered from a
      // hash built once, instead of walked once per row: an index seek on c.key IN $ids re-checks every id it found against
      // the whole list, which made the statement quadratic in the list (issue #11682). A right side evaluated once per
      // execution carries the lookup built for it then (issue #12725)
      if (value != null) {
        final ListLookup lookup = constant != null ? constant.lookup() : lookupFor(listValue, context);
        if (lookup != null) {
          final Boolean known = lookup.contains(value);
          if (known != null)
            return known;
        }
      }
      // A list is its own elements whatever the right side is: the flag, a volatile, is read only for a value that is none
      valuesToCheck = listValue instanceof Collection<?> collection ? collection : listOperand(listValue, rightSideTypedAtRunTime);
    } else {
      // Multiple expressions (parsed list literal items)
      final List<Object> evaluated = new ArrayList<>(list.size());
      for (final Expression listItem : list)
        evaluated.add(evaluateOperand(listItem, result, context));
      valuesToCheck = evaluated;
    }

    // Answers the walk below would pay O(n) for. Its cost is the POSITION of the match, and a miss walks all of
    // it, so on the lazy range() of advisory GHSA-xmjm-8q85-g778 an element near the end costs seconds (#6323).
    if (value == null)
      // Every comparison against null is null, whatever the elements are, so only their number matters: a
      // non-empty list makes this uncertain, an empty one leaves nothing to be uncertain about.
      return valuesToCheck.iterator().hasNext() ? null : Boolean.FALSE;

    // A declaration defines the text form of its values ('1' for 1 in a STRING, 5 for '5' in an INTEGER), so membership
    // compares the stored value with what each element would be stored as, like = does (issues #9695, #9794). The
    // declaration is looked up once, and only for a text met by a non-text
    Property declared = null;
    boolean declaredResolved = false;

    if (valuesToCheck instanceof LongRangeList range) {
      Boolean found = rangeMembership(range, value);
      // A range holds longs: a text declared STRING is also a member when it is the canonical spelling of one of them
      if (!Boolean.TRUE.equals(found) && value instanceof String text) {
        declared = declaredProperty(result, context);
        declaredResolved = true;
        if (declared != null && declared.getType() == Type.STRING) {
          final Object number = canonicalLong(text);
          if (number != value)
            found = rangeMembership(range, number);
        }
      }
      if (found != null)
        return found;
    }

    // 3VL: null IN [1,2,3] -> null, 5 IN [1,null,3] -> null (if not found otherwise)
    boolean foundNull = false;
    for (final Object element : valuesToCheck) {
      Boolean cmp = valuesCompare(value, element);
      if (!Boolean.TRUE.equals(cmp) && InlineProperties.isTextAgainstNonText(value, element)) {
        if (!declaredResolved) {
          declared = declaredProperty(result, context);
          declaredResolved = true;
        }
        final Object stored = declared != null ?
            InlineProperties.declaredValue(declared, context != null ? context.getDatabase() : null, element) :
            null;
        if (stored != null)
          cmp = valuesCompare(value, stored);
      }
      if (cmp == null)
        foundNull = true;
      else if (cmp)
        return Boolean.TRUE;
    }

    if (foundNull)
      return null;

    return Boolean.FALSE;
  }

  /**
   * The elements of the right side of an {@code IN} that is a single value (a variable, a parameter, a function call), or the refusal of
   * a value that is not a list. Shared with the index seek that answers an {@code IN} without evaluating this node, so that a right side
   * that is no list is refused by both and not answered with no rows by one of them (issue #10541).
   * <p>
   * For a collection or an array this is a zero-copy view; primitive arrays ({@code long[]}, {@code double[]}, ...) are auto-boxed in a
   * single pass.
   *
   * @param listValue the right side, not {@code null}: {@code x IN null} is null, which is decided before this
   *
   * @throws IllegalArgumentException when the value is not a list
   */
  public static Iterable<?> listOperand(final Object listValue) {
    if (listValue instanceof Collection<?> coll)
      return coll;
    if (MultiValue.isSequenceArray(listValue))
      // Includes primitive arrays (long[], int[], double[], ...) coming from JSON numeric-array query parameters (issue #4284). A
      // byte[] (BINARY) is deliberately excluded: it is one opaque value everywhere in openCypher, the same rule UNWIND already
      // applies (issue #8098).
      return MultiValue.getMultiValueAsList(listValue);
    throw new IllegalArgumentException(
        "InvalidArgumentType: IN requires a list on the right side, got " + CypherFunctionHelper.cypherTypeName(listValue));
  }

  /**
   * {@link #listOperand(Object)} for a right side whose type may only be known at run time (see {@link #isTypedAtRunTime}): Neo4j
   * cannot type {@code n.p} before it runs, so {@code x IN n.p} compares a scalar {@code p} with x as a one-element list, where a
   * literal or a parameter, whose type it does know, is refused (issues #10541, #13563). Shared with the index seek, so that the
   * seek and this node answer {@code b.k IN $m.k} alike.
   *
   * @param listValue      the right side, not {@code null}
   * @param typedAtRunTime whether the expression the value comes from is typed at run time only
   *
   * @throws IllegalArgumentException when the value is not a list and its type is known before the run, or it is a BINARY value
   */
  public static Iterable<?> listOperand(final Object listValue, final boolean typedAtRunTime) {
    // A BINARY value stays refused: it is one opaque value that is no list (issue #8098)
    if (typedAtRunTime && !(listValue instanceof Collection<?>) && !(listValue instanceof byte[]) && !MultiValue.isSequenceArray(
        listValue))
      return List.of(listValue);
    return listOperand(listValue);
  }

  /**
   * Whether a value that is neither a collection nor a sequence array, read for the list operand of a list comprehension, a list
   * predicate ({@code any/all/none/single}) or {@code reduce()}, is a one-element list rather than refused: the rule of
   * {@link #listOperand(Object, boolean)}, so that {@code [x IN n.p | x]} and {@code x IN n.p} read a stored scalar alike (issues
   * #13563, #13851). Neo4j cannot type {@code n.p} before it runs, where a literal or a parameter, whose type it knows, is refused.
   * A BINARY value stays one opaque value that is no list (issue #8098).
   *
   * @param listExpression the expression the value was read from
   * @param listValue      the value, not {@code null}
   */
  public static boolean isReadAsOneElementList(final Expression listExpression, final Object listValue) {
    return isTypedAtRunTime(listExpression) && !(listValue instanceof byte[]);
  }

  /**
   * Whether the right side of an {@code IN} reads a value out of a record, a map or a list ({@code n.p}, {@code n['p']},
   * {@code m.k}, {@code a.b.c}, {@code $m.k}, {@code $ids[0]}), whose type is only known at run time.
   */
  public static boolean isTypedAtRunTime(final Expression rightSide) {
    return isTypedAtRunTime(rightSide, Set.of(), Set.of());
  }

  /**
   * Whether the right side is a value whose type Neo4j does not know before the run, given the variables bound to one: a read out of
   * a record, a map or a list, one of those variables, or {@code coalesce}, {@code head}, {@code last}, {@code max}, {@code min}, a
   * CASE or a {@code +} over such a value (issues #14912, #15406). An allow-list: anything else (a literal, a parameter, a variable
   * bound to either, a function whose result has one type such as {@code toInteger}) keeps the refusal of a value that is no list, as
   * Neo4j refuses it.
   *
   * @param values the variables in scope bound to a value whose type is only known at run time
   * @param lists  the variables in scope bound to a list of such values (see {@link #holdsTypedAtRunTime})
   */
  public static boolean isTypedAtRunTime(final Expression rightSide, final Set<String> values, final Set<String> lists) {
    return switch (rightSide) {
      case PropertyReadExpression ignored -> true;
      case VariableExpression variable -> values.contains(variable.getVariableName());
      case FunctionCallExpression call -> switch (call.getFunctionName()) {
        case "coalesce" -> anyTypedAtRunTime(call.getArguments(), values, lists);
        case "head", "last" -> call.getArguments().size() == 1 && holdsTypedAtRunTime(call.getArguments().getFirst(), values, lists);
        // the aggregates that answer one of the values they read have the type of that value (issue #15406); count, sum, avg and the
        // others answer a number whatever they read
        case "max", "min" -> call.getArguments().size() == 1 && isTypedAtRunTime(call.getArguments().getFirst(), values, lists);
        default -> false;
      };
      // A CASE answers the value of one of its branches, so it is typed at run time as soon as one of them is
      case CaseExpression caseExpression ->
          isTypedAtRunTime(caseExpression.getElseExpression(), values, lists) || anyBranchTypedAtRunTime(caseExpression, values, lists);
      // + of a value typed at run time may be a list concatenation as well as a sum
      case ArithmeticExpression arithmetic -> arithmetic.getOperator() == ArithmeticExpression.Operator.ADD && (
          isTypedAtRunTime(arithmetic.getLeft(), values, lists) || isTypedAtRunTime(arithmetic.getRight(), values, lists));
      case null, default -> false;
    };
  }

  /**
   * Whether {@code expression} is a list whose elements are typed at run time: a list literal holding such a value, or a list next to
   * other elements ({@code [5, [5]]}, whose elements Neo4j types as ANY), {@code collect()} of such a value, or a variable bound to one
   * of these. What {@code head()}, {@code last()} and {@code UNWIND} take out of it is typed at run time. A stored list ({@code n.l})
   * is not one: Neo4j types its elements as the scalars a property can hold, and refuses {@code 5 IN head(n.l)}.
   */
  public static boolean holdsTypedAtRunTime(final Expression expression, final Set<String> values, final Set<String> lists) {
    return switch (expression) {
      case ListExpression list -> anyElementTypedAtRunTime(list.getElements(), values, lists);
      case FunctionCallExpression call when "collect".equals(call.getFunctionName()) -> anyTypedAtRunTime(call.getArguments(), values, lists);
      case VariableExpression variable -> lists.contains(variable.getVariableName());
      case null, default -> false;
    };
  }

  /**
   * Widens the right side to typed at run time when it is so given the variables bound to such a value; called once per node when
   * the statement is parsed (issue #14912).
   */
  public void markRightSideTypedAtRunTime(final Set<String> values, final Set<String> lists) {
    if (!rightSideTypedAtRunTime && list.size() == 1 && isTypedAtRunTime(list.getFirst(), values, lists))
      rightSideTypedAtRunTime = true;
  }

  /**
   * A copy of this node over rewritten operands, keeping what {@link #markRightSideTypedAtRunTime} learned of the right side: the
   * rewriters run after the statement was parsed, and a rewritten right side holds the same value.
   */
  public InExpression withOperands(final Expression expression, final List<Expression> list) {
    final InExpression copy = new InExpression(expression, list);
    if (rightSideTypedAtRunTime && list.size() == 1)
      copy.rightSideTypedAtRunTime = true;
    return copy;
  }

  // Plain loops, no stream: the check without variables is asked on every row by a slice and by a comprehension
  private static boolean anyTypedAtRunTime(final List<Expression> expressions, final Set<String> values, final Set<String> lists) {
    for (int i = 0; i < expressions.size(); i++)
      if (isTypedAtRunTime(expressions.get(i), values, lists))
        return true;
    return false;
  }

  private static boolean anyElementTypedAtRunTime(final List<Expression> elements, final Set<String> values,
      final Set<String> lists) {
    for (int i = 0; i < elements.size(); i++)
      if (elements.get(i) instanceof ListExpression || isTypedAtRunTime(elements.get(i), values, lists))
        return true;
    return false;
  }

  private static boolean anyBranchTypedAtRunTime(final CaseExpression caseExpression, final Set<String> values,
      final Set<String> lists) {
    final List<CaseAlternative> alternatives = caseExpression.getAlternatives();
    for (int i = 0; i < alternatives.size(); i++)
      if (isTypedAtRunTime(alternatives.get(i).getThenExpression(), values, lists))
        return true;
    return false;
  }

  /**
   * The declared property the left operand reads, when it reads a stored property of a record in any spelling
   * ({@link PropertyReadExpression}, #9701) and the property is declared with a scalar type; otherwise null.
   */
  private Property declaredProperty(final Result result, final CommandContext context) {
    final PropertyReadExpression.PropertyRead read = PropertyReadExpression.of(expression, result, context);
    return read != null && read.record() != null ? InlineProperties.declaredProperty(read.record(), read.key()) : null;
  }

  /**
   * The long a text is the canonical spelling of ({@code "12"}, not {@code "012"}, {@code "+12"} or {@code "-0"}), as the text an
   * integer is stored as; or the text itself, which no long equals, when it is not one. The stored text of an integer is
   * {@code Long.toString} because {@code Type.convert} to {@code String} is {@code toString()} for a number: this inverts it.
   */
  private static Object canonicalLong(final String text) {
    // Only digits after an optional sign are parsed, so an ordinary text never costs a thrown exception
    final int start = text.startsWith("-") ? 1 : 0;
    if (start == text.length() || text.length() - start > 19)
      return text;
    for (int i = start; i < text.length(); i++)
      if (text.charAt(i) < '0' || text.charAt(i) > '9')
        return text;
    try {
      final long parsed = Long.parseLong(text);
      return Long.toString(parsed).equals(text) ? parsed : text;
    } catch (final NumberFormatException e) {
      return text;
    }
  }

  /**
   * Membership in a lazy range, answered from its start, step and size, or null when it cannot be answered that
   * way and the walk has to run. Never returns the 3VL {@code null} answer: a range holds longs and no nulls, and
   * a null left operand is answered before this is called, so uncertainty is impossible here.
   * <p>
   * What the walk asks per element is {@link #valuesCompare}, i.e. the {@code =} operator against a {@code Long}.
   * The branches of {@code ComparisonExpression.compareValuesTernary} that a {@code Long} right operand can reach
   * are exactly the three below - the RID-string interop, the numeric comparison, and "different types are not
   * equal" for everything else (a Long is not {@code Identifiable}, not temporal, and
   * {@code MultiValue.getMultiValueAsList} does not turn it into a list, so those branches cannot fire). A new
   * coercion added there and not learned here would make this diverge, which is what
   * {@code CypherInRangeMembershipTest.answersExactlyAsTheWalkDoes} exists to catch.
   */
  private static Boolean rangeMembership(final LongRangeList range, final Object value) {
    if (range.isEmpty())
      return Boolean.FALSE;

    // Integral types, answered as longs. The = operator's own long-vs-long branch covers only a Long/Integer
    // pair, so a Short or a Byte is compared there through doubleValue() instead - which reaches the same answer:
    // a value of at most 15 bits converts to a double exactly, and so does any element that could equal it, since
    // an element large enough to lose precision is far larger than any Short or Byte.
    if (value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte)
      return range.containsLong(((Number) value).longValue());

    if (value instanceof Number number) {
      // Any other numeric pair is compared by = through doubleValue(), so this has to be too.
      final double asDouble = number.doubleValue();
      if (Double.isNaN(asDouble) || Double.isInfinite(asDouble))
        // NaN equals nothing, not even itself (issue #5293), and no long is infinite.
        return Boolean.FALSE;
      if (Math.abs(asDouble) >= EXACT_DOUBLE_LIMIT)
        // From 2^53 up a double no longer distinguishes adjacent longs, so which elements it equals stops being a
        // question of one value: leave it to the walk, which is the definition of the answer. The bound is
        // inclusive because 2^53 ITSELF is already ambiguous - 2^53+1 is not representable and rounds ties-to-even
        // down onto 2^53, so both longs convert to this same double, and picking one of them would answer FALSE
        // for a range that holds only the other.
        return null;
      if (asDouble != Math.rint(asDouble))
        return Boolean.FALSE;
      // Below 2^53 every element is converted to a double exactly, so equality of the doubles is equality of the
      // longs, and no element at or above 2^53 can equal a double below it.
      return range.containsLong((long) asDouble);
    }

    // The = operator reads a RID-shaped string against a number as the id it denotes (Neo4j-compatible id()
    // interop): the same coercion, not a second one. A text no id encodes equals no number (issue #15795).
    if (value instanceof String string) {
      final Long id = IdFunction.encodeRidTextAsLong(string);
      return id != null ? range.containsLong(id) : Boolean.FALSE;
    }

    // Anything else is of a different type than a Long, and for = that is simply not equal.
    return Boolean.FALSE;
  }

  /**
   * The lookup answering membership in {@code listValue}, or null when the list is walked. A list is hashed the second time a
   * row asks about it: a list built per row ({@code x IN n.tags}) is never met twice, and so never pays for a hash it would
   * not reuse.
   * <p>
   * A lookup is reused only in the contexts that built it or found it equal to what they built. A context is one execution,
   * or one worker of it, and a caller may hand the same list object, changed in between, to a later execution of this cached
   * plan: that execution builds its own lookup, once, and replaces a stale one. The workers of a parallel scan each build it
   * once too, and then share the memo instead of evicting each other's.
   */
  private ListLookup lookupFor(final Object listValue, final CommandContext context) {
    if (context == null || listValue instanceof LongRangeList || sizeOf(listValue) <= LOOKUP_MIN_SIZE)
      return null;

    final ListMemo memo = listMemo;
    if (memo == null || memo.list() != listValue) {
      // Not the list of the memo: it is hashed only when it is the one the previous call saw. The identity hash is a plain
      // int, so a list that differs on every row (x IN n.tags) allocates nothing and writes only that int, without a fence; a
      // collision only hashes a list one row early
      final int identity = System.identityHashCode(listValue);
      if ((int) LAST_SEEN_IDENTITY.getOpaque(this) != identity) {
        LAST_SEEN_IDENTITY.setOpaque(this, identity);
        return null;
      }
      final ListLookup built = ListLookup.of(listOperand(listValue));
      listMemo = new ListMemo(listValue, built, new CommandContext[] { context });
      return built;
    }
    if (memo.isOwnedBy(context))
      return memo.lookup();

    // A benign race: two threads may both build it, and a context an update loses only builds it again
    final ListLookup built = ListLookup.of(listOperand(listValue));
    final boolean unchanged = built.sameAs(memo.lookup());
    listMemo = new ListMemo(listValue, built, unchanged ? memo.withOwner(context) : new CommandContext[] { context });
    return built;
  }

  /**
   * The right side as this context evaluated it, for a right side that is the same on every row of an execution (see
   * {@link #constantPerExecution}): evaluated on the first row the context asks about, then reused for every later row of it.
   * <p>
   * Kept in the context, not in this node. The node of a cached plan is shared by the concurrent executions of every statement
   * that differs from it only in its literals, each with its own parameters: one slot here made two of them take it from each
   * other at every batch, evaluating and hashing the right side again each time, more than the walk it replaced. In the context,
   * each execution evaluates its right side once whatever runs beside it, and the value and its hash are released with the
   * execution rather than held by the plan cache. The workers of a parallel scan each have a context of their own, so each
   * evaluates it once.
   */
  private ExecutionConstant constantFor(final Expression rightSide, final Result result, final CommandContext context) {
    final ExecutionConstants constants = ExecutionConstants.of(context);
    final ExecutionConstant constant = constants.values.get(this);
    if (constant != null)
      return constant;

    // Not computeIfAbsent: the evaluation may reach another IN of the statement, which asks the same map
    final ExecutionConstant evaluated = new ExecutionConstant(evaluateOperand(rightSide, result, context));
    final ExecutionConstant raced = constants.values.putIfAbsent(this, evaluated);
    return raced != null ? raced : evaluated;
  }

  /** An operand evaluated as the expression evaluator has it for a function call, so its aggregation overrides apply. */
  private static Object evaluateOperand(final Expression operand, final Result result, final CommandContext context) {
    if (operand instanceof FunctionCallExpression)
      return OpenCypherQueryEngine.getExpressionEvaluator().evaluate(operand, result, context);
    return operand.evaluate(result, context);
  }

  /** The number of elements of a right side that is a list, or 0 for any other value, which {@link #listOperand} refuses. */
  private static int sizeOf(final Object listValue) {
    if (listValue instanceof Collection<?> collection)
      return collection.size();
    return MultiValue.isSequenceArray(listValue) ? Array.getLength(listValue) : 0;
  }

  /** The values of a right side written as a list literal of literals only, see {@link #literalList}; null otherwise. */
  private static List<Object> literalList(final List<Expression> list) {
    if (list.size() != 1 || !(list.get(0) instanceof ListExpression literal))
      return null;
    final List<Object> values = new ArrayList<>(literal.getElements().size());
    for (final Expression element : literal.getElements()) {
      if (!(element instanceof LiteralExpression constant))
        return null;
      values.add(constant.getValue());
    }
    return Collections.unmodifiableList(values);
  }

  /**
   * Whether the right side gives the same value on every row of an execution, see {@link #constantPerExecution}: a list literal of
   * literals and parameters, or a value that reads no variable of the row and is built only from literals, parameters,
   * the {@link #PURE_EXPRESSIONS} and the {@link #PURE_FUNCTIONS}, such as {@code [x IN range(1, 100) | 'n' + toString(x)]}. A bare
   * parameter is not one: it is one object already, which {@link #lookupFor} recognizes on its own.
   */
  private static boolean isConstantPerExecution(final List<Expression> list) {
    return list.size() == 1 && isConstantList(list.get(0));
  }

  /**
   * Whether {@code rightSide}, the whole right side of an IN, gives the same list on every row of an execution and is built only
   * from literals, parameters, the {@link #PURE_EXPRESSIONS} and the {@link #PURE_FUNCTIONS}: {@code range(1, 3)},
   * {@code [1, 2] + [3]}, {@code [x IN range(1, 3) | x * 10]}. The rule this node evaluates such a right side once per execution
   * by, shared with the planner, which seeks an index with it (issue #11890). Its items are numbers, texts, booleans or what the
   * parameters hold: none of the {@link #PURE_FUNCTIONS} builds a Cypher temporal. A bare parameter is not one.
   */
  public static boolean isConstantList(final Expression rightSide) {
    if (rightSide instanceof ListExpression literal && onlyLiteralsAndParameters(literal))
      return true;
    if (!(rightSide instanceof ListExpression) && !(rightSide instanceof ListComprehensionExpression)
        && !(rightSide instanceof FunctionCallExpression) && !(rightSide instanceof ArithmeticExpression))
      return false;

    // The names a comprehension binds for itself are no variable of the row
    final CypherReferencedVariables free = CypherReferencedVariables.freeOf(rightSide);
    if (!free.isComplete() || !free.getNames().isEmpty())
      return false;

    final boolean[] pure = { true };
    CypherExpressionWalker.walk(rightSide, new CypherExpressionWalker.Visitor() {
      @Override
      public void visit(final Expression node) {
        // A function an application bound to an allowed name is not the built-in, and is not known to answer from its
        // arguments alone. Asked once, as the call site resolves its function once for the life of the AST
        if (!PURE_EXPRESSIONS.contains(node.getClass())
            || node instanceof FunctionCallExpression call && (call.isDistinct() || !PURE_FUNCTIONS.contains(call.getFunctionName())
            || !CypherFunctionRegistry.isBuiltInOrUnregistered(call.getFunctionName())))
          pure[0] = false;
      }

      @Override
      public void visitPattern(final PathPattern pattern) {
        pure[0] = false;
      }

      @Override
      public void visitPredicate(final BooleanExpression predicate) {
        if (!PURE_PREDICATES.contains(predicate.getClass()))
          pure[0] = false;
      }

      @Override
      public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
        pure[0] = false;
        return null;
      }
    });
    return pure[0];
  }

  private static boolean onlyLiteralsAndParameters(final ListExpression literal) {
    for (final Expression element : literal.getElements())
      if (!(element instanceof LiteralExpression) && !(element instanceof ParameterExpression))
        return false;
    return true;
  }

  /**
   * The key a value is hashed under when {@code =} compares it the way {@link Object#equals} compares the key: a boolean as
   * itself, an integral number as a {@code Long}, a {@code Double} holding a long exactly as that {@code Long}, since
   * {@code 1 = 1.0}. Null for anything else, a text included, which is hashed as itself apart from these.
   * <p>
   * Any two numbers keyed here meet in {@code =} either as longs or as doubles that are exact, below {@code 2^53}, so equal
   * keys are exactly the equal numbers. A {@code Float} is not keyed: {@code =} widens it through its decimal form.
   */
  private static Object hashKey(final Object value) {
    if (value instanceof Boolean || value instanceof Long)
      return value;
    if (value instanceof Integer || value instanceof Short || value instanceof Byte)
      return ((Number) value).longValue();
    if (value instanceof Double number) {
      final double asDouble = number;
      if (asDouble == Math.rint(asDouble) && Math.abs(asDouble) < EXACT_DOUBLE_LIMIT)
        return (long) asDouble;
    }
    return null;
  }

  /**
   * Whether {@code x IN rightSide} is answered in constant time per record by the filter of a scan that reads a property indexed
   * with {@code keyType}: a range from its bounds, any other list from the hash {@link ListLookup} builds of it once the filter has
   * met it twice. A scan that trades a long computed list for a seek asks this first, as the filter otherwise pays the walk of the
   * list for every record it reads (issue #13966). That takes:
   * <ul>
   * <li>a right side the filter does not build again for every record: a pure one it evaluates once per execution
   * ({@link #isConstantList}), or a variable or a parameter, whose list is the same object on every record. A comprehension that reads the row
   * ({@code [x IN range(0, 9) | x + n.offset]}) is built anew for every record;</li>
   * <li>a range for any property but a {@code DOUBLE}, {@code FLOAT} or {@code DECIMAL} one, whose values from {@code 2^53} up
   * {@link #rangeMembership} leaves to the walk;</li>
   * <li>a list of texts only for a {@code STRING} property, or of booleans and numbers {@link #hashKey} keys only for an integral
   * or boolean one. A list holding a null, a NaN, a fraction, a temporal, a list or a map, mixing texts with other values, or of
   * another kind than the values of the property (a text meeting a number is compared as the declared property stores it), is
   * walked for every record instead, at a cost of its length.</li>
   * </ul>
   * Walks the list once and allocates nothing for a collection.
   *
   * @param rightSide the whole right side of the IN
   * @param listValue its value, a list
   * @param keyType   the type of the property the index keys, null when unknown: only a range is answered then
   */
  public static boolean isAnsweredInConstantTime(final Expression rightSide, final Object listValue, final Type keyType) {
    if (listValue instanceof LongRangeList)
      // A fractional property can hold a number from 2^53 up, which rangeMembership leaves to the walk of the range
      return keyType != Type.DOUBLE && keyType != Type.FLOAT && keyType != Type.DECIMAL;
    if (keyType == null || !(rightSide instanceof VariableExpression) && !(rightSide instanceof ParameterExpression) && !isConstantList(
        rightSide))
      return false;
    boolean hasText = false;
    boolean hasNonText = false;
    for (final Object element : listOperand(listValue)) {
      if (element instanceof String text) {
        if (ListLookup.hasIsolatedSurrogate(text))
          return false;
        hasText = true;
      } else if (hashKey(element) == null)
        return false;
      else
        hasNonText = true;
      if (hasText && hasNonText)
        return false;
    }
    if (hasText)
      return keyType == Type.STRING;
    if (hasNonText)
      return switch (keyType) {
        case LONG, INTEGER, SHORT, BYTE, BOOLEAN -> true;
        default -> false;
      };
    return true;
  }

  /**
   * A list as met by {@link #lookupFor}, its lookup (null until the list is met a second time), and the contexts that met it
   * with the content the lookup was built from.
   */
  private static final class ListMemo {
    // The list and the contexts are held weakly: the node lives as long as the cached plan, and the memo must not keep the
    // list, nor the database, variables and parameters of a finished execution, reachable after the query ends
    private final WeakReference<Object>           listRef;
    private final ListLookup                      lookup;
    private final WeakReference<CommandContext>[] owners;

    private ListMemo(final Object list, final ListLookup lookup, final WeakReference<CommandContext>[] owners) {
      this.listRef = new WeakReference<>(list);
      this.lookup = lookup;
      this.owners = owners;
    }

    ListMemo(final Object list, final ListLookup lookup, final CommandContext[] contexts) {
      this(list, lookup, weak(contexts));
    }

    Object list() {
      return listRef.get();
    }

    ListLookup lookup() {
      return lookup;
    }

    @SuppressWarnings("unchecked")
    private static WeakReference<CommandContext>[] weak(final CommandContext[] contexts) {
      final WeakReference<CommandContext>[] refs = new WeakReference[contexts.length];
      for (int i = 0; i < contexts.length; i++)
        refs[i] = new WeakReference<>(contexts[i]);
      return refs;
    }

    boolean isOwnedBy(final CommandContext context) {
      for (final WeakReference<CommandContext> owner : owners)
        if (owner.get() == context)
          return true;
      return false;
    }

    /** The owners when the context is one of them, or those that are still alive with it. */
    CommandContext[] withOwner(final CommandContext context) {
      final CommandContext[] alive = new CommandContext[owners.length + 1];
      int n = 0;
      for (final WeakReference<CommandContext> owner : owners) {
        final CommandContext existing = owner.get();
        if (existing == context)
          return owners();
        if (existing != null)
          alive[n++] = existing;
      }
      if (n >= MAX_MEMO_OWNERS)
        return new CommandContext[] { context };
      alive[n++] = context;
      return Arrays.copyOf(alive, n);
    }

    private CommandContext[] owners() {
      final CommandContext[] alive = new CommandContext[owners.length];
      int n = 0;
      for (final WeakReference<CommandContext> owner : owners) {
        final CommandContext existing = owner.get();
        if (existing != null)
          alive[n++] = existing;
      }
      return Arrays.copyOf(alive, n);
    }
  }

  /**
   * The right sides one context evaluated once for its whole execution, by node (see {@link #constantFor}). Tied to the context
   * it was made for: {@code getCachedValue} also answers from a parent or a child context, whose parameters can differ, and the
   * copy a parallel-scan worker gets shares its parent and child with the context it was copied from.
   * <p>
   * A context is read by one thread at a time (each worker of a parallel scan has its own copy), but not always by the same one:
   * a result set can be pulled by another thread than the one that pulled its first rows. The map is concurrent so that neither
   * case needs a check per row; a context read by two threads at once would at worst evaluate the right side twice.
   */
  private static final class ExecutionConstants {
    private final CommandContext                                     context;
    private final ConcurrentHashMap<InExpression, ExecutionConstant> values = new ConcurrentHashMap<>(4);

    private ExecutionConstants(final CommandContext context) {
      this.context = context;
    }

    /** The constants of {@code context}, created on its first use. */
    static ExecutionConstants of(final CommandContext context) {
      if (context.getCachedValue(EXECUTION_CONSTANTS_KEY) instanceof ExecutionConstants existing && existing.context == context)
        return existing;
      final ExecutionConstants created = new ExecutionConstants(context);
      context.setCachedValue(EXECUTION_CONSTANTS_KEY, created);
      return created;
    }
  }

  /**
   * A right side as one execution evaluated it, and its lookup. The lookup is built the second time a row asks about the value, as
   * {@link #lookupFor} builds it: a context that asks once (the body of a subquery run for one outer row) walks it as before and
   * pays for no hash it would not reuse.
   */
  private static final class ExecutionConstant {
    private final    Object     value;
    private volatile ListLookup lookup;
    /** The rows that asked for the lookup, up to 2; racy on purpose: a lost increment only builds the lookup a row later. */
    private          int        asked;

    private ExecutionConstant(final Object value) {
      this.value = value;
    }

    /** The lookup answering membership in the value, or null when it is walked: a short list, a range, a value that is no list. */
    ListLookup lookup() {
      // A short list is walked, as lookupFor leaves it; a range is answered from its bounds; a value that is no list is refused
      if (asked < 2 && ++asked == 2 && !(value instanceof LongRangeList) && sizeOf(value) > LOOKUP_MIN_SIZE)
        lookup = ListLookup.of(listOperand(value));
      return lookup;
    }
  }

  /**
   * Membership in a list answered from a hash set of its elements (issue #11682), for the lists whose answer the hash can give
   * exactly as the walk does, and for the values it can give it for; {@link #contains} answers null for the rest, which the
   * walk then answers.
   * <p>
   * Only a list of texts, booleans and numbers keyed by {@link #hashKey} is hashed. A list holding a null is not: a miss there
   * is null, not false. Neither is one holding a NaN, a fraction, a list, a map, a temporal or any other value, whose equality
   * is not that of a hash key. A text against a list holding a non-text, and a non-text against a list holding a text, are
   * walked as well: the walk compares a stored value with what the element would be stored as in a declared property
   * (issues #9695, #9794), and a RID spelled as text with the id it denotes. So is a text holding an isolated surrogate, as a
   * probe or as an element: = compares it by its UTF-8 bytes, where the surrogate is the replacement byte '?'
   * ({@code BinaryComparator.compareStrings}), so it equals texts that String.equals tells apart.
   */
  private static final class ListLookup {
    /** The lookup of a list that cannot be hashed: it answers nothing, and the list is walked. */
    private static final ListLookup UNHASHABLE = new ListLookup(null, false, false);

    private final Set<Object> members;
    private final boolean     hasText;
    private final boolean     hasNonText;

    private ListLookup(final Set<Object> members, final boolean hasText, final boolean hasNonText) {
      this.members = members;
      this.hasText = hasText;
      this.hasNonText = hasNonText;
    }

    static ListLookup of(final Iterable<?> elements) {
      final Set<Object> members = new HashSet<>();
      boolean hasText = false;
      boolean hasNonText = false;
      for (final Object element : elements) {
        if (element instanceof String text) {
          if (hasIsolatedSurrogate(text))
            return UNHASHABLE;
          hasText = true;
          members.add(element);
          continue;
        }
        final Object key = hashKey(element);
        if (key == null)
          return UNHASHABLE;
        hasNonText = true;
        members.add(key);
      }
      return new ListLookup(members, hasText, hasNonText);
    }

    /** Whether the two answer every value alike: they hold the same keys, or neither holds any. */
    boolean sameAs(final ListLookup other) {
      if (members == null || other.members == null)
        return members == null && other.members == null;
      return hasText == other.hasText && hasNonText == other.hasNonText && members.equals(other.members);
    }

    /** Whether the value is an element, or null when the walk has to answer it. */
    Boolean contains(final Object value) {
      if (members == null)
        return null;
      if (value instanceof String text) {
        if (hasNonText)
          return null;
        // A text found is equal under the comparator too (identical units compare equal), so only a miss pays the scan
        // for an isolated surrogate, where the comparator can equal two texts that String.equals tells apart
        if (members.contains(value))
          return Boolean.TRUE;
        return hasIsolatedSurrogate(text) ? null : Boolean.FALSE;
      }
      if (hasText)
        return null;
      final Object key = hashKey(value);
      return key == null ? null : members.contains(key);
    }

    /** Whether the text holds a surrogate that is not half of a pair. */
    private static boolean hasIsolatedSurrogate(final String text) {
      final int length = text.length();
      for (int i = 0; i < length; i++) {
        final char c = text.charAt(i);
        if (Character.isHighSurrogate(c) && i + 1 < length && Character.isLowSurrogate(text.charAt(i + 1)))
          ++i;
        else if (Character.isSurrogate(c))
          return true;
      }
      return false;
    }
  }

  /**
   * Three-valued comparison of one list element against the left operand.
   * Returns Boolean.TRUE if definitely equal, Boolean.FALSE if definitely not equal,
   * null if uncertain (involves null comparisons where non-null elements match).
   * <p>
   * Membership is defined in terms of equality, so this delegates to the {@code =} operator's
   * comparator instead of re-implementing it (issue #5293). The previous hand-rolled version tried
   * {@code a.equals(b)} before dispatching on type, which imported Java's Double.equals contract
   * (NaN equals itself) and Java's Map.equals contract (null equals null) into Cypher, making
   * {@code NaN IN [NaN]} return true while {@code NaN = NaN} returns false. Delegating also gives IN
   * the temporal coercion, array coercion and map 3VL that {@code =} already implements.
   */
  private Boolean valuesCompare(final Object a, final Object b) {
    final Object cmp = equalityComparator.evaluateWithValues(a, b);
    return cmp == null ? null : (Boolean) cmp;
  }

  @Override
  public String getText() {
    final StringBuilder sb = new StringBuilder();
    sb.append(expression.getText());
    sb.append(" IN [");
    for (int i = 0; i < list.size(); i++) {
      if (i > 0) sb.append(", ");
      sb.append(list.get(i).getText());
    }
    sb.append("]");
    return sb.toString();
  }

  public Expression getExpression() {
    return expression;
  }

  public List<Expression> getList() {
    return list;
  }
}
