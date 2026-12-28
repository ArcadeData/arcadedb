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
package com.arcadedb.function.cypher;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.geo.CypherPointFunction;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.CypherTypeName;
import com.arcadedb.query.opencypher.executor.CypherValues;
import com.arcadedb.query.opencypher.temporal.CypherDate;
import com.arcadedb.query.opencypher.temporal.CypherDateTime;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.query.opencypher.temporal.CypherLocalTime;
import com.arcadedb.query.opencypher.temporal.CypherTemporalValue;
import com.arcadedb.query.opencypher.temporal.CypherTime;
import com.arcadedb.query.opencypher.temporal.TemporalMapFields;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExpressionHeapLimit;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.serializer.BinaryComparator;
import com.arcadedb.utility.NumberUtils;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Utility class with shared static helper methods for Cypher functions.
 */
public final class CypherFunctionHelper {

  /**
   * Input domain shared by every function declared as {@code f(input :: INTEGER | FLOAT)}, phrased for error messages.
   */
  public static final String NUMERIC_DOMAIN = "an INTEGER or a FLOAT";

  /**
   * Input domain shared by every function declared as {@code f(input :: STRING)}, phrased for error messages.
   */
  public static final String STRING_DOMAIN = "a STRING";

  /**
   * Value of {@link NumericSignature#numericArgs()} meaning "every argument this function takes is numeric", which is the
   * case for the whole family except {@code round()}.
   */
  public static final int ALL_ARGUMENTS = Integer.MAX_VALUE;

  /**
   * Key of the epoch-milliseconds entry of the statement clock built by {@link #getStatementTime(CommandContext)},
   * the value {@code timestamp()} answers with.
   */
  public static final String TIMESTAMP = "timestamp";

  /**
   * The type names Neo4j renders a union of list element types in, from the first to the last: the union of the element
   * types of {@code [1,'a']} is rendered {@code "STRING NOT NULL | INTEGER NOT NULL"} and the union of the element types
   * of {@code [1,'a',true]} adds BOOLEAN before the other two, whatever order the elements came in (issue #12395).
   */
  private static final List<String> TYPE_ORDER = List.of("BOOLEAN", "STRING", "INTEGER", "FLOAT", "DATE", "LOCAL TIME",
      "ZONED TIME", "LOCAL DATETIME", "ZONED DATETIME", "DURATION", "POINT", "NODE", "RELATIONSHIP", "MAP", "LIST", "PATH");

  /**
   * The place every type of {@link #TYPE_ORDER} takes in it, so that the order is looked up and not searched.
   */
  private static final Map<String, Integer> TYPE_ORDER_INDEX = IntStream.range(0, TYPE_ORDER.size())
      .boxed()
      .collect(Collectors.toMap(TYPE_ORDER::get, index -> index));

  /**
   * A numeric Cypher function: its canonical spelling - the one the runtime check uses, so both the parse-time and the
   * runtime path phrase an error identically - and which of its arguments are declared {@code INTEGER | FLOAT}: the
   * {@code numericArgs} positions starting at {@code startArg}. {@code startArg} is 0 for the whole family except
   * {@code left()}/{@code right()}/{@code substring()}, whose leading argument is the STRING being sliced and whose
   * numeric arguments start at position 1. {@code numericArgs} covers every remaining argument for the whole family
   * except {@code round(value, precision, mode)}, whose third argument is the STRING name of a rounding mode.
   *
   * @param name        canonical function name, without parentheses
   * @param startArg    zero-based position of the first numeric argument
   * @param numericArgs number of arguments, starting at {@code startArg}, that must be numeric, or {@link #ALL_ARGUMENTS}
   */
  public record NumericSignature(String name, int startArg, int numericArgs) {
    public NumericSignature(final String name, final int numericArgs) {
      this(name, 0, numericArgs);
    }

    /**
     * Whether argument position {@code index} falls in this signature's numeric range.
     */
    public boolean isNumericPosition(final int index) {
      return index >= startArg && (numericArgs == ALL_ARGUMENTS || index < startArg + numericArgs);
    }
  }

  /**
   * The numeric Cypher functions, keyed by the lower-case name the parser produces, so that an argument already readable in
   * the query text can be rejected before the query runs, as Neo4j does. Kept in step with the numeric entries of
   * {@code CypherFunctionFactory.createCypherSpecificExecutor()}, which is what supplies the matching runtime check - a test
   * asserts the two agree in both directions. See issue #5484 (the pure-numeric family) and #6609 (left/right/substring's
   * trailing numeric arguments).
   */
  public static final Map<String, NumericSignature> NUMERIC_ARGUMENT_FUNCTIONS = Stream.of(//
          allArgumentsNumeric(//
              "abs", "ceil", "ceiling", "floor", "sqrt", "sign", "isNaN", //
              "exp", "log", "ln", "log10", //
              "sin", "cos", "tan", "asin", "acos", "atan", "atan2", "cot", "coth", "sinh", "cosh", "tanh", //
              "degrees", "radians", "haversin"), //
          // round(value, precision, mode): only the first two arguments are numeric.
          Stream.of(new NumericSignature("round", 2)), //
          // left(string, length) / right(string, length): the length is numeric, the leading string is not.
          Stream.of(new NumericSignature("left", 1, 1), new NumericSignature("right", 1, 1)), //
          // substring(string, start, length): start and the optional length are numeric, the leading string is not.
          Stream.of(new NumericSignature("substring", 1, 2)))//
      .flatMap(stream -> stream)//
      .collect(Collectors.toUnmodifiableMap(signature -> signature.name().toLowerCase(Locale.ROOT), signature -> signature));

  private static Stream<NumericSignature> allArgumentsNumeric(final String... names) {
    return Stream.of(names).map(name -> new NumericSignature(name, ALL_ARGUMENTS));
  }

  private CypherFunctionHelper() {
    // utility class
  }

  /**
   * True for a path value. Every Cypher path is a {@link TraversalPath} (issue #9913), including the one a
   * {@code shortestPath()} / {@code allShortestPaths()} pattern binds (issue #9940): any list is a LIST, even one that
   * alternates vertices and edges.
   */
  public static boolean isPathValue(final Object value) {
    return value instanceof TraversalPath;
  }

  /**
   * The type a refused operand is named by in a type error: {@link #cypherTypeName}, except that a link is a LINK. Reading a link as the
   * NODE or RELATIONSHIP it points to is right for valueType(), but a write or a label check that refuses the link would then report
   * "expected Node but was NODE" (#15011): the error must say the value is a link, which is why it is refused.
   */
  public static String cypherTypeNameForError(final Object value) {
    return value instanceof RID ? "LINK" : cypherTypeName(value);
  }

  /**
   * Returns the Cypher name of the runtime type of a value: INTEGER, FLOAT, STRING, BOOLEAN, LIST&lt;ANY&gt;, MAP,
   * NODE, RELATIONSHIP, PATH, DATE, LOCAL DATETIME, ZONED DATETIME, LOCAL TIME, ZONED TIME, DURATION, POINT or NULL. Used to
   * phrase type errors (and by valueType()) with the vocabulary of the language instead of Java class names. A map is
   * a POINT when it has the shape point() gives it: three key lookups, so classifying a map stays cheap.
   * <p>
   * The values ArcadeDB holds natively are named by what the language does with them (issue #15011): a DECIMAL or a big
   * number is a FLOAT, as every operator computes it as a double; a document that is neither a vertex nor an edge (an
   * EMBEDDED property) is a MAP, as {@code keys()} and {@code .x} read it; a LINK is the NODE or RELATIONSHIP it points to,
   * as property access and equality read it. Any other class is ANY: a Java class name is never a Cypher type.
   */
  public static String cypherTypeName(final Object value) {
    return switch (value) {
      case null -> "NULL";
      case Long ignored -> "INTEGER";
      case Integer ignored -> "INTEGER";
      case Short ignored -> "INTEGER";
      case Byte ignored -> "INTEGER";
      case Double ignored -> "FLOAT";
      case Float ignored -> "FLOAT";
      case String ignored -> "STRING";
      case Boolean ignored -> "BOOLEAN";
      case Vertex ignored -> "NODE";
      case Edge ignored -> "RELATIONSHIP";
      case Document ignored -> "MAP";
      case RID rid -> linkedTypeName(rid);
      case BigDecimal ignored -> "FLOAT";
      case BigInteger ignored -> "FLOAT";
      case TraversalPath ignored -> "PATH";
      case List ignored -> "LIST<ANY>";
      // the temporal values by Neo4j's names, whether Cypher built them or the Java API stored them (#9709)
      case CypherDate ignored -> "DATE";
      case LocalDate ignored -> "DATE";
      case CypherLocalDateTime ignored -> "LOCAL DATETIME";
      case LocalDateTime ignored -> "LOCAL DATETIME";
      case CypherDateTime ignored -> "ZONED DATETIME";
      case ZonedDateTime ignored -> "ZONED DATETIME";
      case OffsetDateTime ignored -> "ZONED DATETIME";
      case CypherLocalTime ignored -> "LOCAL TIME";
      case LocalTime ignored -> "LOCAL TIME";
      case CypherTime ignored -> "ZONED TIME";
      case OffsetTime ignored -> "ZONED TIME";
      case CypherDuration ignored -> "DURATION";
      case Duration ignored -> "DURATION";
      case Period ignored -> "DURATION";
      // a point is a map at runtime: point() builds one, and the storage returns one
      case Map<?, ?> map -> CypherValues.isPointShaped(map) ? "POINT" : "MAP";
      default -> value.getClass().isArray() ? "LIST<ANY>" : "ANY";
    };
  }

  /**
   * The type of the record a link points to. This names the operands of type errors too, so it never throws: a link whose
   * record is gone, or that the user is not allowed to read, is ANY (both alike, so the answer tells nothing about a record the
   * user cannot read).
   */
  private static String linkedTypeName(final RID rid) {
    try {
      return cypherTypeName(rid.getRecord());
    } catch (final NeedRetryException e) {
      // a concurrent write the read could not get past: the record exists, so the caller retries rather than reads ANY
      throw e;
    } catch (final ArcadeDBException | SecurityException e) {
      return "ANY";
    }
  }

  /**
   * The type of a value, as Neo4j's {@code valueType()} renders it: the name of the type, followed by
   * {@code " NOT NULL"} when the value is not null. A list reports the type of its elements the way Neo4j reports it:
   * {@code LIST<INTEGER NOT NULL> NOT NULL} for {@code [1,2]}, {@code LIST<NOTHING> NOT NULL} for an empty list,
   * {@code LIST<INTEGER> NOT NULL} for {@code [1,null]} and {@code LIST<STRING NOT NULL | INTEGER NOT NULL> NOT NULL}
   * for {@code [1,'a']} (issue #12395).
   * <p>
   * The union of the element types is normalized as Neo4j normalizes it (issue #14878): a member that another member
   * encapsulates is absorbed, so {@code [[1,2],[]]} is a {@code LIST<LIST<INTEGER NOT NULL> NOT NULL> NOT NULL}.
   */
  public static String cypherValueType(final Object value) {
    if (value == null)
      return "NULL";
    return normalize(valueTypeOf(value)).description();
  }

  /**
   * The value as the list valueType() reports on: a List, or an array, which {@link #asListOrNull} already reads as a list
   * (primitive arrays reach the engine as the value of a numeric-array parameter, issue #4284) and which {@link #cypherTypeName}
   * already names a list. A Set or another collection keeps the name it had.
   */
  private static List<?> listOrNull(final Object value) {
    if (value instanceof List<?> list)
      return list;
    return value != null && value.getClass().isArray() ? asListOrNull(value) : null;
  }

  /**
   * The type of a value before it is normalized: a list is the list of the union of the types of its elements, an empty
   * list the list of NOTHING, as Neo4j's {@code CypherTypeValueMapper} maps a value.
   */
  private static ValueType valueTypeOf(final Object value) {
    if (value == null)
      return ValueType.NULL;
    final List<?> list = listOrNull(value);
    if (list == null)
      return ValueType.simple(cypherTypeName(value));
    if (list.isEmpty())
      return ValueType.list(ValueType.NOTHING, false);
    final Set<ValueType> members = new LinkedHashSet<>();
    for (final Object element : list)
      members.add(valueTypeOf(element));
    return ValueType.list(ValueType.union(members), false);
  }

  /**
   * Normalizes a type as Neo4j's {@code CypherType.normalizeTypes} does (CIP-100): the members of a union are normalized
   * until they no longer change.
   */
  private static ValueType normalize(final ValueType type) {
    final ValueType simplified = type.simplify();
    if (simplified.isUnion()) {
      List<ValueType> updated = simplified.members();
      List<ValueType> previous;
      do {
        previous = updated;
        updated = normalizeMembers(previous);
      } while (!previous.equals(updated));
      return ValueType.union(updated).simplify();
    }
    if (simplified.isList())
      return ValueType.list(normalize(simplified.inner()), simplified.nullable());
    return simplified;
  }

  /**
   * One normalization step of the members of a union: each member is normalized, a member that a later one (in the order
   * of the types) encapsulates is dropped, and when NOT NULL and nullable members are mixed every member becomes nullable.
   */
  private static List<ValueType> normalizeMembers(final List<ValueType> types) {
    final List<ValueType> sorted = new ArrayList<>(types.size());
    for (final ValueType type : types)
      sorted.add(normalize(type));
    sorted.sort(ValueType::compare);

    final List<ValueType> combined = new ArrayList<>(sorted.size());
    for (final ValueType current : sorted) {
      // the order puts a supertype after its subtypes, except for ANY: a list of ANY sorts before a list of a union it encapsulates
      if (isEncapsulatedByAnAny(current, combined))
        continue;
      combined.removeIf(kept -> kept.isSubtypeOf(current));
      combined.add(current);
    }

    boolean anyNullable = false;
    boolean anyNotNull = false;
    for (final ValueType type : combined)
      if (type.nullable())
        anyNullable = true;
      else
        anyNotNull = true;
    if (anyNullable && anyNotNull)
      combined.replaceAll(type -> type.withNullable(true));
    combined.sort(ValueType::compare);
    return combined;
  }

  /** Whether {@code type} is a subtype of a member of {@code kept} that is ANY or a list of ANY, at any depth. */
  private static boolean isEncapsulatedByAnAny(final ValueType type, final List<ValueType> kept) {
    for (final ValueType member : kept)
      if (member.endsInAny() && type.isSubtypeOf(member))
        return true;
    return false;
  }

  /**
   * The place a type name takes in the order Neo4j sorts types: NOTHING, NULL, then BOOLEAN to PATH as
   * {@link #TYPE_ORDER} lists them; a type the order does not name comes after them, and a union after every type.
   */
  private static int typeOrder(final String typeName) {
    final Integer index = TYPE_ORDER_INDEX.get(typeName);
    return index != null ? index + 2 : TYPE_ORDER.size() + 2;
  }

  /**
   * A type as valueType() sees it, a port of the part of Neo4j's type model a value can produce: NOTHING (the element type of
   * an empty list), NULL, a simple type, a list of a type, or a union of types (kept sorted, without duplicates).
   *
   * @param order    the place of the type in the order Neo4j sorts types
   * @param name     the name of a simple type, NULL or NOTHING; null for a list or a union
   * @param nullable false when the type is rendered with " NOT NULL"
   * @param inner    the element type of a list, null otherwise
   * @param members  the members of a union, null otherwise
   */
  private record ValueType(int order, String name, boolean nullable, ValueType inner, List<ValueType> members) {
    private static final int       LIST_ORDER  = typeOrder(CypherTypeName.LIST);
    private static final int       UNION_ORDER = TYPE_ORDER.size() + 3;
    private static final ValueType NOTHING     = new ValueType(0, "NOTHING", false, null, null);
    private static final ValueType NULL        = new ValueType(1, "NULL", true, null, null);

    /** One instance per type the order names, so that the elements of a long list do not allocate one type each. */
    private static final Map<String, ValueType> SIMPLE_TYPES = TYPE_ORDER.stream()
        .collect(Collectors.toUnmodifiableMap(name -> name, name -> new ValueType(typeOrder(name), name, false, null, null)));

    /** The NOT NULL type of a value that is not a list, by its Cypher name. */
    private static ValueType simple(final String name) {
      final ValueType type = SIMPLE_TYPES.get(name);
      return type != null ? type : new ValueType(typeOrder(name), name, false, null, null);
    }

    private static ValueType list(final ValueType inner, final boolean nullable) {
      return new ValueType(LIST_ORDER, null, nullable, inner, null);
    }

    private static ValueType union(final Collection<ValueType> types) {
      final List<ValueType> members = new ArrayList<>(new LinkedHashSet<>(types));
      members.sort(ValueType::compare);
      return new ValueType(UNION_ORDER, null, members.getFirst().nullable(), null, members);
    }

    private boolean isList() {
      return inner != null;
    }

    private boolean isUnion() {
      return members != null;
    }

    /** A union of one type is that type, and a union inside a union is flattened. */
    private ValueType simplify() {
      if (isUnion()) {
        final Set<ValueType> flattened = new LinkedHashSet<>();
        for (final ValueType member : members)
          if (member.isUnion())
            for (final ValueType nested : member.members)
              flattened.add(nested.simplify());
          else
            flattened.add(member.simplify());
        return flattened.size() == 1 ? flattened.iterator().next() : union(flattened);
      }
      if (isList() && (inner.isUnion() || inner.isList()))
        return list(inner.simplify(), nullable);
      return this;
    }

    private ValueType withNullable(final boolean value) {
      if (isUnion()) {
        final List<ValueType> updated = new ArrayList<>(members.size());
        for (final ValueType member : members)
          updated.add(member.withNullable(value));
        return union(updated);
      }
      if (this == NOTHING || this == NULL || nullable == value)
        return this;
      return new ValueType(order, name, value, inner, null);
    }

    /**
     * Whether this type is encapsulated by the other one, as Neo4j's {@code isSubtypeOf} answers it. A list of lists is
     * compared with the whole other list rather than with its element type, as Neo4j does, so {@code [[[1]],[[1,null]]]}
     * keeps both member types.
     */
    private boolean isSubtypeOf(final ValueType other) {
      if (this == NOTHING)
        return true;
      if (this == NULL)
        return other.nullable;
      if (isUnion()) {
        for (final ValueType member : members)
          if (other.isUnion() ? !member.isSubtypeOfAnyOf(other.members) : !member.isSubtypeOf(other))
            return false;
        return true;
      }
      // ANY is the supertype of every type (CIP-100), so a union that holds it normalizes to it. A value takes it only when it is of a
      // Java class the language has no type for (#15011)
      if (other.isAny())
        return nullableSubtypeOf(other);
      if (isList()) {
        if (other.isUnion())
          return isSubtypeOfAnyOf(other.members);
        if (!other.isList())
          return false;
        if (other.inner.endsInAny())
          return inner.isSubtypeOf(other.inner) && nullableSubtypeOf(other);
        if (inner.isUnion()) {
          if (!other.inner.isUnion())
            return false;
          for (final ValueType member : inner.members)
            if (!member.isSubtypeOfAnyOf(other.inner.members))
              return false;
          return true;
        }
        if (inner.isList())
          return inner.isSubtypeOf(other);
        if (inner == NOTHING || (inner == NULL && other.inner.nullable))
          return true;
        return inner.isSubtypeOf(other.inner) && nullableSubtypeOf(other);
      }
      if (other.isUnion()) {
        for (final ValueType member : other.members)
          if (isSubtypeOf(member) && nullableSubtypeOf(member))
            return true;
        return false;
      }
      return !other.isList() && name.equals(other.name) && nullableSubtypeOf(other);
    }

    private boolean isAny() {
      return "ANY".equals(name);
    }

    /** ANY, or a list of ANY at any depth. */
    private boolean endsInAny() {
      return isList() ? inner.endsInAny() : isAny();
    }

    private boolean isSubtypeOfAnyOf(final List<ValueType> types) {
      for (final ValueType type : types)
        if (isSubtypeOf(type))
          return true;
      return false;
    }

    private boolean nullableSubtypeOf(final ValueType other) {
      return !nullable || other.nullable;
    }

    /**
     * The order Neo4j sorts types in: by type, NOT NULL before nullable; a list by its element type, so a list of one
     * type comes before a list of a union; a union by its members, the one with fewer first.
     * <p>
     * It answers 0 only for equal types, at every depth: two types Neo4j does not name share one place in the order and
     * are told apart by their names, inside a list or a union as well. A tie left between two different types would make
     * the union depend on the order of the elements, and would break the contract of the sort.
     */
    private static int compare(final ValueType x, final ValueType y) {
      if (x.isList() && y.isList())
        return compareLists(x, y);
      if (x.isUnion() && y.isUnion())
        return compareMembers(x.members, y.members);
      if (x.order != y.order)
        return Integer.compare(x.order, y.order);
      final int comparison = Boolean.compare(x.nullable, y.nullable);
      return comparison != 0 || x.name == null || y.name == null ? comparison : x.name.compareTo(y.name);
    }

    /** Two lists, by their element types first, then NOT NULL before nullable. */
    private static int compareLists(final ValueType x, final ValueType y) {
      final int comparison = compare(x.inner, y.inner);
      return comparison != 0 ? comparison : Boolean.compare(x.nullable, y.nullable);
    }

    /**
     * Neo4j's {@code compareInnerLists}: the union with fewer members first, then the first pair of members that differ
     * decides.
     */
    private static int compareMembers(final List<ValueType> x, final List<ValueType> y) {
      if (x.size() != y.size())
        return Integer.compare(x.size(), y.size());
      for (int i = 0; i < x.size(); i++) {
        final int comparison = compare(x.get(i), y.get(i));
        if (comparison != 0)
          return comparison;
      }
      return 0;
    }

    /** The type as Neo4j renders it: a union joins its members with " | " and carries no suffix of its own. */
    private String description() {
      if (isUnion()) {
        final StringBuilder rendered = new StringBuilder();
        for (final ValueType member : members) {
          if (!rendered.isEmpty())
            rendered.append(" | ");
          rendered.append(member.description());
        }
        return rendered.toString();
      }
      if (this == NOTHING || this == NULL)
        return name;
      final String type = isList() ? "LIST<" + inner.description() + ">" : name;
      return nullable ? type : type + " NOT NULL";
    }
  }

  /**
   * Resolves the single argument of a LIST-typed Cypher function (head(), last(), tail(), ...) to a List.
   * <p>
   * Cypher declares those functions as {@code f(list :: LIST<ANY>)}, so anything that is not a list is a
   * client-facing type error in Neo4j and Memgraph: answering {@code null} instead would make a wrong query
   * look like a successful one with no value (issue #5476). {@code null} is the one exception, because Cypher
   * null semantics propagate it through every function.
   *
   * @return the argument as a List, or {@code null} when the argument itself is {@code null}
   *
   * @throws TypeMismatchException when the argument is neither {@code null} nor a list
   */
  public static List<Object> requireListArgument(final Object value, final String functionName) {
    if (value == null)
      return null;

    final List<Object> list = asListOrNull(value);
    if (list != null)
      return list;

    throw typeMismatch(functionName, "a LIST<ANY>", value);
  }

  /**
   * Returns the value as a List when Cypher considers it a LIST, or {@code null} when it is anything else, so the caller can
   * decide whether that is a type error (head(), last(), tail()) or just another accepted shape (size(), which also takes
   * STRING and MAP).
   * <p>
   * A MAP is not a LIST here: iterating a map yields nothing meaningful for a list function. Functions that do accept maps
   * handle them before calling this method.
   */
  public static List<Object> asListOrNull(final Object value) {
    if (value == null || value instanceof Map)
      return null;

    // Accept List/Collection/array (incl. primitive arrays from numeric-array parameters, issue #4284).
    final List<Object> list = MultiValue.getMultiValueAsList(value);
    if (list != null)
      return list;

    // Lazily-produced sequences are lists too, once materialized. Identifiable is excluded on purpose: a
    // record is a NODE/RELATIONSHIP even when it happens to be iterable.
    if (!(value instanceof Identifiable)) {
      if (value instanceof Iterable<?> iterable)
        return materialize(iterable.iterator());
      if (value instanceof Iterator<?> iterator)
        return materialize(iterator);
    }

    return null;
  }

  /**
   * Answers a number read from the input as one of the two numeric types Cypher has: an INTEGER (a {@code Long}) for a
   * {@code Long}, {@code Integer}, {@code Short} or {@code Byte}, a FLOAT (a {@code Double}) for anything else. A stored
   * property keeps the Java type of its schema type ({@code Integer}, {@code Float}, {@code BigDecimal} ...), so an
   * aggregation that answers one of its input values (a percentile, issue #13794) must not hand that type back as it is.
   */
  public static Number asCypherNumber(final Number value) {
    if (value instanceof Long)
      return value;
    if (value instanceof Integer i)
      return i.longValue();
    if (value instanceof Short s)
      return s.longValue();
    if (value instanceof Byte b)
      return b.longValue();
    if (value instanceof Double)
      return value;
    return value.doubleValue();
  }

  /**
   * Resolves the argument of a numeric Cypher function - {@code abs()}, {@code sqrt()}, {@code sign()}, {@code round()},
   * the trigonometric and logarithmic ones - to a Number.
   * <p>
   * Cypher declares those functions as {@code f(input :: INTEGER | FLOAT)}, so anything else is a client-facing type error
   * in Neo4j ({@code Neo.ClientError.Statement.TypeError}). Reporting it as a {@link CommandExecutionException} instead made
   * the HTTP layer answer 500 "internal server error" for what is the caller's mistake (issue #5484). {@code null} is the one
   * exception, because Cypher null semantics propagate it through every function.
   *
   * @return the argument as a Number, or {@code null} when the argument itself is {@code null}
   *
   * @throws TypeMismatchException when the argument is neither {@code null} nor a number
   */
  public static Number requireNumberArgument(final Object value, final String functionName) {
    if (value == null)
      return null;
    if (value instanceof Number number)
      return number;

    throw typeMismatch(functionName, NUMERIC_DOMAIN, value);
  }

  /**
   * Reads an argument a Cypher function declares as an INTEGER (a length, an index, a count, a depth, an amount) as a
   * long, refusing a value that is not a whole number instead of reading it as a different one: {@code Number.intValue()}
   * truncates {@code 2.9} to 2 and wraps {@code 3000000000} to a negative int, and {@code longValue()} truncates the same
   * way, so a wrong argument used to answer as a plausible one (issue #10850). A whole FLOAT such as {@code 2.0} is
   * accepted, as the parse-time check accepts an INTEGER | FLOAT there. A value past the int range is a valid Cypher
   * INTEGER, so it is returned as it is: the caller decides what it means (past the end of a string or a list, usually).
   * The caller handles {@code null} first, as each one propagates it in its own way.
   *
   * @throws TypeMismatchException when the argument is not a number; CommandSemanticException when it is not a whole one in the long range
   */
  public static long requireWholeNumberArgument(final Object value, final String functionName, final String argumentName) {
    // the same wording as requireNumberArgument, which the parse-time check of left()/right()/substring() shares (#6609)
    if (!(value instanceof Number number))
      throw typeMismatch(functionName, NUMERIC_DOMAIN, value);
    try {
      return NumberUtils.toLongWhole(number);
    } catch (final ArithmeticException e) {
      throw new CommandSemanticException(
          functionName + "() requires a whole number <" + argumentName + ">, but received " + NumberUtils.describeRejectedNumber(value));
    }
  }

  /**
   * As {@link #requireWholeNumberArgument}, for the functions that also accept the number as text ({@code '5'}): a text is
   * parsed as a long, and one that is not a whole number ({@code '1.5'}, {@code 'abc'}) is the same client error as a
   * fractional number instead of a raw {@code NumberFormatException} (issue #10954).
   *
   * @throws CommandSemanticException when the argument is neither a whole number nor a text holding one
   */
  public static long requireWholeNumberOrTextArgument(final Object value, final String functionName, final String argumentName) {
    if (value instanceof Number)
      return requireWholeNumberArgument(value, functionName, argumentName);
    try {
      return Long.parseLong(value.toString());
    } catch (final NumberFormatException e) {
      throw new CommandSemanticException(
          functionName + "() requires a whole number <" + argumentName + ">, but received " + NumberUtils.describeRejectedNumber(value));
    }
  }

  /**
   * As {@link #requireWholeIntArgument}, for the functions that also accept the number as text (issue #10954).
   *
   * @throws CommandSemanticException when the argument is neither a whole number in the int range nor a text holding one
   */
  public static int requireWholeIntOrTextArgument(final Object value, final String functionName, final String argumentName) {
    if (value instanceof Number)
      return requireWholeIntArgument(value, functionName, argumentName);
    final long whole = requireWholeNumberOrTextArgument(value, functionName, argumentName);
    if (whole != (int) whole)
      throw new CommandSemanticException(
          functionName + "() requires a whole number <" + argumentName + "> in the int range, but received "
              + NumberUtils.describeRejectedNumber(value));
    return (int) whole;
  }

  /**
   * As {@link #requireWholeNumberArgument}, for an argument that has to fit an int because what it drives cannot be
   * larger (a scale, a padding length, a character index): a value past the int range is refused rather than wrapped.
   *
   * @throws CommandSemanticException when the argument is not a number, or not a whole one in the int range
   */
  public static int requireWholeIntArgument(final Object value, final String functionName, final String argumentName) {
    final long whole = requireWholeNumberArgument(value, functionName, argumentName);
    if (whole != (int) whole)
      throw new CommandSemanticException(
          functionName + "() requires a whole number <" + argumentName + "> in the int range, but received "
              + NumberUtils.describeRejectedNumber(value));
    return (int) whole;
  }

  /**
   * Resolves the primary text argument of a STRING-only Cypher function - {@code toUpper()}, {@code toLower()},
   * {@code trim()}/{@code btrim()}, {@code lTrim()}, {@code rTrim()}, {@code split()}, {@code replace()} - to a String.
   * <p>
   * Cypher declares those functions as {@code f(input :: STRING)}, so silently converting any other value via
   * {@code Object.toString()} made {@code toUpper(5)} and the explicit conversion {@code toUpper(toString(5))}
   * observationally identical, hiding an invalid type usage as a "successful" result (issue #5798). {@code null} is
   * the one exception, because Cypher null semantics propagate it through every function.
   *
   * @return the argument as a String, or {@code null} when the argument itself is {@code null}
   *
   * @throws TypeMismatchException when the argument is neither {@code null} nor a String
   */
  public static String requireStringArgument(final Object value, final String functionName) {
    if (value == null)
      return null;
    if (value instanceof String s)
      return s;

    throw typeMismatch(functionName, STRING_DOMAIN, value);
  }

  /**
   * Number of Unicode characters (code points) of a string, as Cypher counts them: a character outside the BMP is one
   * character even though it takes two UTF-16 code units (issue #8998).
   */
  public static int codePointLength(final CharSequence text) {
    return Character.codePointCount(text, 0, text.length());
  }

  /**
   * The first {@code length} code points of the string; never splits a surrogate pair.
   */
  public static String leftCodePoints(final String str, final int length) {
    if (length >= str.length())
      return str;
    // walk at most length code points instead of counting the whole string: left(bigText, 3) stays O(3)
    int end = 0;
    for (int i = 0; i < length && end < str.length(); i++)
      end += Character.charCount(str.codePointAt(end));
    return str.substring(0, end);
  }

  /**
   * The last {@code length} code points of the string; never splits a surrogate pair.
   */
  public static String rightCodePoints(final String str, final int length) {
    if (length >= str.length())
      return str;
    // walk back at most length code points instead of counting the whole string: right(bigText, 3) stays O(3)
    int begin = str.length();
    for (int i = 0; i < length && begin > 0; i++)
      begin -= Character.charCount(str.codePointBefore(begin));
    return str.substring(begin);
  }

  /**
   * {@code length} code points starting at code point {@code startCodePoint} (use {@link Long#MAX_VALUE} for "to the
   * end"), clamped to the string; never splits a surrogate pair. Walks only as far as it has to, so a short window of a
   * long text costs the window, not the whole string.
   */
  public static String substringCodePoints(final String str, final int startCodePoint, final long length) {
    final int size = str.length();
    int begin = 0;
    for (int i = 0; i < startCodePoint; i++) {
      if (begin >= size)
        return "";
      begin += Character.charCount(str.codePointAt(begin));
    }
    if (begin >= size)
      return "";
    if (length >= size - begin)
      return begin == 0 ? str : str.substring(begin);
    int end = begin;
    for (long i = 0; i < length && end < size; i++)
      end += Character.charCount(str.codePointAt(end));
    return str.substring(begin, end);
  }

  /**
   * The UTF-16 offset of the code point at index {@code codePointIndex}, clamped to the string: an index at or below 0 is 0 and an
   * index past the last code point is the string length. A surrogate that is not part of a pair counts as one code point.
   * <p>
   * The cost is that of the position, not of the string, and constant for Latin-1 text. Text with other characters is walked up to
   * the position, so a loop that reads every character of a long one by position is quadratic; such a loop is better off with
   * {@code codePoints()}.
   */
  public static int charOffsetOfCodePoint(final String str, final int codePointIndex) {
    if (codePointIndex <= 0)
      return 0;
    final int size = str.length();
    final int limit = Math.min(codePointIndex, size);
    // No surrogate pair before the limit, and none straddling it: a unit per code point, so the answer is the limit itself. The
    // count is a constant-time answer for Latin-1 text, which is how the JVM stores most of it
    if (str.codePointCount(0, limit) == limit && !(limit < size && Character.isHighSurrogate(str.charAt(limit - 1))
        && Character.isLowSurrogate(str.charAt(limit))))
      return limit;
    int offset = 0;
    for (int i = 0; i < codePointIndex && offset < size; i++)
      offset += Character.charCount(str.codePointAt(offset));
    return offset;
  }

  /**
   * The code point at index {@code codePointIndex} as a one-character string, or {@code null} when the index is out of range; never
   * returns half of a surrogate pair.
   */
  public static String charAtCodePoint(final String str, final int codePointIndex) {
    if (codePointIndex < 0)
      return null;
    final int offset = charOffsetOfCodePoint(str, codePointIndex);
    if (offset >= str.length())
      return null;
    return str.substring(offset, offset + Character.charCount(str.codePointAt(offset)));
  }

  /**
   * Index, counted in code points, of the first occurrence of {@code toFind} at or after code point {@code fromCodePoint}, or -1.
   * A match never starts or ends inside a surrogate pair.
   */
  public static int indexOfCodePoints(final String str, final String toFind, final int fromCodePoint) {
    int from = charOffsetOfCodePoint(str, fromCodePoint);
    while (true) {
      final int index = str.indexOf(toFind, from);
      if (index < 0)
        return -1;
      if (!splitsSurrogatePair(str, index, index + toFind.length()))
        return str.codePointCount(0, index);
      from = index + 1;
    }
  }

  /**
   * Index, counted in code points, of the last occurrence of {@code toFind} starting at or before code point {@code fromCodePoint}
   * (pass {@link Integer#MAX_VALUE} for "anywhere"), or -1. A match never starts or ends inside a surrogate pair.
   */
  public static int lastIndexOfCodePoints(final String str, final String toFind, final int fromCodePoint) {
    if (fromCodePoint < 0)
      return -1;
    int from = charOffsetOfCodePoint(str, fromCodePoint);
    while (true) {
      final int index = str.lastIndexOf(toFind, from);
      if (index < 0)
        return -1;
      if (!splitsSurrogatePair(str, index, index + toFind.length()))
        return str.codePointCount(0, index);
      from = index - 1;
      if (from < 0)
        return -1;
    }
  }

  /**
   * Splits {@code str} around every occurrence of the literal {@code delimiter}, as openCypher {@code split()} does, and as every
   * other split of this engine now does (issue #10485): the pieces are the ones {@code String.split(Pattern.quote(delimiter), -1)}
   * returns - every occurrence, left to right and not overlapping, with the empty leading, inner and trailing pieces kept - except
   * that a surrogate pair is never cut.
   * <ul>
   * <li>An empty delimiter splits into characters, a pair being one: {@code "a😀"} is {@code ["a", "😀"]}, where the regex matches
   * between UTF-16 units and answers the two lone halves of the emoji. The empty string is the one piece {@code [""]}.</li>
   * <li>The delimiter is found with {@code indexOf}, not a regex compiled on every call, which a quoted pattern never gets out of.
   * {@code indexOf} compares UTF-16 units and the regex compares code points: an occurrence that starts or ends inside a pair of
   * {@code str}, which only a delimiter with a lone surrogate at that end can produce, is not one.</li>
   * </ul>
   *
   * @return an unmodifiable list
   */
  public static List<String> splitLiteral(final String str, final String delimiter) {
    if (delimiter.isEmpty()) {
      if (str.isEmpty())
        return List.of("");
      final List<String> characters = new ArrayList<>(str.length());
      for (int begin = 0; begin < str.length(); ) {
        final int end = begin + Character.charCount(str.codePointAt(begin));
        characters.add(str.substring(begin, end));
        begin = end;
      }
      return Collections.unmodifiableList(characters);
    }

    final List<String> pieces = new ArrayList<>();
    int from = 0;
    int at = str.indexOf(delimiter);
    while (at >= 0) {
      final int end = at + delimiter.length();
      if (splitsSurrogatePair(str, at, end)) {
        at = str.indexOf(delimiter, at + 1);
        continue;
      }
      pieces.add(str.substring(from, at));
      from = end;
      at = str.indexOf(delimiter, from);
    }
    pieces.add(str.substring(from));
    return Collections.unmodifiableList(pieces);
  }

  /**
   * Splits {@code str} around every occurrence of any of the literal {@code delimiters}, as openCypher
   * {@code split(original, splitDelimiters)} does (issue #12396): the text is cut at the leftmost place where any
   * delimiter of the list is found and, when two of them are found at the same place, the first of the list wins. The
   * delimiters are literals, never patterns, and the empty pieces are kept.
   * <ul>
   *   <li>An empty list of delimiters splits nothing: the text is the one piece.</li>
   *   <li>An empty delimiter splits the text into its characters and the other delimiters of the list are cut out of
   *   the text before that, as Neo4j 5 does: {@code split('abc', ['','a'])} is {@code ["b","c"]}.</li>
   * </ul>
   * As the single-delimiter split, a surrogate pair is never cut.
   *
   * @return an unmodifiable list
   */
  public static List<String> splitLiteral(final String str, final List<String> delimiters) {
    if (delimiters.isEmpty())
      return List.of(str);

    boolean withEmptyDelimiter = false;
    for (final String delimiter : delimiters)
      if (delimiter.isEmpty()) {
        withEmptyDelimiter = true;
        break;
      }

    if (withEmptyDelimiter) {
      String text = str;
      for (final String delimiter : delimiters)
        if (!delimiter.isEmpty())
          text = replaceLiteral(text, delimiter, "", null);
      // Cutting the other delimiters out of a text can leave nothing, and the characters of nothing are no piece, as in Neo4j 5:
      // split('aaa', ['','a']) is [], while the empty text itself is the one empty piece, split('', ['']) is [""]
      if (text.isEmpty() && !str.isEmpty())
        return List.of();
      return splitLiteral(text, "");
    }

    final String[] candidates = delimiters.toArray(new String[0]);
    // The next place each delimiter is found at or after 'at': searched again only once 'at' has passed it, and never again once it
    // is not found any more. Searching every delimiter from 'at' on each cut scanned the rest of the text for a delimiter that is
    // absent after every cut, which was quadratic on a long text with a list like [",", ";"] (review of #12403)
    final int[] nextIndex = new int[candidates.length];
    Arrays.fill(nextIndex, -1);
    final List<String> pieces = new ArrayList<>();
    int from = 0;
    int at = 0;
    while (true) {
      int foundAt = -1;
      String found = null;
      for (int i = 0; i < candidates.length; i++) {
        final String delimiter = candidates[i];
        if (nextIndex[i] < at) {
          final int looked = str.indexOf(delimiter, at);
          nextIndex[i] = looked < 0 ? Integer.MAX_VALUE : looked;
        }
        final int index = nextIndex[i];
        if (index == Integer.MAX_VALUE)
          continue;
        if (foundAt < 0 || index < foundAt) {
          foundAt = index;
          found = delimiter;
        } else if (index == foundAt && splitsSurrogatePair(str, foundAt, foundAt + found.length())
            && !splitsSurrogatePair(str, index, index + delimiter.length()))
          // the delimiter that comes first in the list would cut a surrogate pair, this one at the same place does not
          found = delimiter;
      }
      if (foundAt < 0)
        break;

      final int end = foundAt + found.length();
      if (splitsSurrogatePair(str, foundAt, end)) {
        // no delimiter of the list can be used here: look for the next one
        at = foundAt + 1;
        continue;
      }
      pieces.add(str.substring(from, foundAt));
      from = end;
      at = end;
    }
    pieces.add(str.substring(from));
    return Collections.unmodifiableList(pieces);
  }

  /**
   * Replaces every occurrence of the literal {@code search} in {@code str}, as {@code String.replace(CharSequence, CharSequence)}
   * does, except that a surrogate pair is never cut (issue #10485, #10484): an empty {@code search} puts the replacement before
   * every character and after the last - {@code "-a-😀-"} for {@code ("a😀", "", "-")}, never between the two halves of the emoji -
   * and an occurrence that starts or ends inside a pair, which only a search with a lone surrogate at that end can produce, is not
   * one. The string itself is returned when nothing is replaced.
   */
  public static String replaceLiteral(final String str, final String search, final String replacement,
      final CommandContext context) {
    if (search.isEmpty()) {
      // Sized in a long and capped: a long text with a long replacement is a size an int cannot hold, which the builder reports
      // when it outgrows its limit and not as a negative capacity here
      final long expected = str.length() + (long) (codePointLength(str) + 1) * replacement.length();
      ExpressionHeapLimit.checkText(context, "replace()", expected);
      final StringBuilder result = new StringBuilder((int) Math.min(expected, 1 << 20));
      for (int begin = 0; begin < str.length(); ) {
        final int end = begin + Character.charCount(str.codePointAt(begin));
        result.append(replacement).append(str, begin, end);
        begin = end;
      }
      return result.append(replacement).toString();
    }

    int at = str.indexOf(search);
    if (at < 0)
      return str;

    checkReplacedLength(str, search, replacement, at, context);

    StringBuilder result = null;
    int from = 0;
    while (at >= 0) {
      final int end = at + search.length();
      if (splitsSurrogatePair(str, at, end)) {
        at = str.indexOf(search, at + 1);
        continue;
      }
      if (result == null)
        result = new StringBuilder(str.length());
      result.append(str, from, at).append(replacement);
      from = end;
      at = str.indexOf(search, from);
    }
    return result == null ? str : result.append(str, from, str.length()).toString();
  }

  /**
   * Checks the length of the text {@link #replaceLiteral} is about to build. The occurrences are counted only when the answer can
   * be both longer than the text and large: any other replace pays two comparisons.
   */
  private static void checkReplacedLength(final String str, final String search, final String replacement, final int first,
      final CommandContext context) {
    final long growth = (long) replacement.length() - search.length();
    if (growth <= 0 || str.length() + str.length() / search.length() * growth < ExpressionHeapLimit.SMALL_BYTES)
      return;

    long occurrences = 0;
    int at = first;
    while (at >= 0) {
      final int end = at + search.length();
      if (splitsSurrogatePair(str, at, end))
        at = str.indexOf(search, at + 1);
      else {
        ++occurrences;
        at = str.indexOf(search, end);
      }
    }
    ExpressionHeapLimit.checkText(context, "replace()", str.length() + occurrences * growth);
  }

  /**
   * Answers whether cutting {@code str} at {@code begin} or at {@code end} (UTF-16 offsets) would separate the two halves of a
   * surrogate pair.
   */
  private static boolean splitsSurrogatePair(final String str, final int begin, final int end) {
    final int size = str.length();
    return begin > 0 && begin < size && Character.isLowSurrogate(str.charAt(begin)) && Character.isHighSurrogate(str.charAt(begin - 1))
        || end > 0 && end < size && Character.isHighSurrogate(str.charAt(end - 1)) && Character.isLowSurrogate(str.charAt(end));
  }

  /**
   * Answers whether an optional argument was written as an explicit {@code null} rather than left out, so that a
   * function can propagate it instead of falling back on its default.
   * <p>
   * The two are not the same thing. Omitting a trailing argument asks for the function's default; writing {@code null}
   * there is subject to the usual null-in/null-out rule, exactly as the first argument already is. Reading an explicit
   * {@code null} as "argument omitted" let {@code normalize('x', null)} normalize as NFC while {@code normalize(null)}
   * answered {@code null}, so the same absent value meant two different things depending on the position it landed in
   * (issue #5629).
   * <p>
   * Neo4j documents the propagating reading for every optional argument it defines one for: {@code round()} "returns
   * null if any of its input parameters are null", and the same is said of {@code replace()}'s limit and
   * {@code btrim()}'s trim character. It is also what {@code CypherSubstringFunction} already did, decided the same way
   * for the same reason in issue #5193.
   * <p>
   * Call this rather than re-deciding per function: settling it one function at a time is how the arity declarations
   * drifted in issue #5484, and how {@code normalize()} and {@code isNormalized()} came to disagree about their input
   * domain in issue #5602.
   *
   * @param args     the argument array as received by {@code execute}, which is {@code null} for a function declaring
   *                 {@code getMinArgs() == 0} that was called with no arguments at all
   * @param position the zero-based index of the optional argument
   */
  public static boolean isExplicitNull(final Object[] args, final int position) {
    return args != null && args.length > position && args[position] == null;
  }

  /**
   * Builds the error raised when a function is handed an argument outside its input domain, e.g. {@code size(42)}
   * (issue #5477) or {@code head(42)} (issue #5476). Answering {@code null} instead would be indistinguishable from legal
   * Cypher null propagation, so a wrong query would look like a successful one. A {@link TypeMismatchException} is a client
   * error: the HTTP layer reports 400 Bad Request with this message rather than a 500, and Bolt reports Neo4j's
   * {@code TypeError}, the code of a value of the wrong type found while the query runs (issue #13859).
   *
   * @param functionName  function name without parentheses, e.g. {@code "size"}
   * @param expectedTypes the input domain, phrased for the message, e.g. {@code "a STRING, a LIST<ANY> or a MAP"}
   * @param value         the offending argument (never {@code null}: null propagation is not a type error)
   */
  public static TypeMismatchException typeMismatch(final String functionName, final String expectedTypes,
      final Object value) {
    return new TypeMismatchException(
        "Type mismatch: " + functionName + "() expects " + expectedTypes + " argument but got " + cypherTypeName(value));
  }

  /**
   * {@link #typeMismatch} for an argument whose type is readable in the query text (a literal, a map or a list constructor): it is
   * refused when the statement is parsed, before anything runs, so it is a {@link CommandSemanticException}, the nearest of Neo4j's
   * compile-time refusal (a {@code SyntaxError}, issue #4999) that ArcadeDB has. A value only known at run time is a
   * {@link TypeMismatchException} (issue #13859).
   */
  public static CommandSemanticException staticTypeMismatch(final String functionName, final String expectedTypes,
      final Object value) {
    return new CommandSemanticException(
        "Type mismatch: " + functionName + "() expects " + expectedTypes + " argument but got " + cypherTypeName(value));
  }

  private static List<Object> materialize(final Iterator<?> iterator) {
    final List<Object> list = new ArrayList<>();
    while (iterator.hasNext())
      list.add(iterator.next());
    return list;
  }

  /** {@link #cypherTypeRank(Object)} of a path, and of any value Cypher has no type for. */
  public static final int TYPE_RANK_PATH_OR_OTHER = 4;
  /** {@link #cypherTypeRank(Object)} of a point, the map point() returns (issue #11949). */
  public static final int TYPE_RANK_POINT          = TYPE_RANK_PATH_OR_OTHER + 1;
  /** {@link #cypherTypeRank(Object)} of the first temporal type, DATETIME: the six follow in {@link #temporalTypeRank(Object)} order. */
  public static final int TYPE_RANK_FIRST_TEMPORAL = TYPE_RANK_POINT + 1;
  /** {@link #cypherTypeRank(Object)} of the last temporal type, DURATION. */
  public static final int TYPE_RANK_LAST_TEMPORAL  = TYPE_RANK_FIRST_TEMPORAL + 5;
  public static final int TYPE_RANK_STRING         = TYPE_RANK_LAST_TEMPORAL + 1;
  public static final int TYPE_RANK_BOOLEAN        = TYPE_RANK_STRING + 1;
  public static final int TYPE_RANK_NUMBER         = TYPE_RANK_BOOLEAN + 1;
  public static final int TYPE_RANK_NAN            = TYPE_RANK_NUMBER + 1;
  public static final int TYPE_RANK_NULL           = TYPE_RANK_NAN + 1;

  /**
   * Returns the Cypher type order rank for mixed-type comparison.
   * Order: MAP(0) < NODE(1) < RELATIONSHIP(2) < LIST(3) < PATH(4) < POINT(5) < the six temporal types (6-11, see
   * {@link #temporalTypeRank(Object)}) < STRING(12) < BOOLEAN(13) < NUMBER(14) < NaN(15) < NULL(16)
   */
  public static int cypherTypeRank(final Object value) {
    if (value == null)
      return TYPE_RANK_NULL;
    if (value instanceof Number) {
      final double d = ((Number) value).doubleValue();
      return Double.isNaN(d) ? TYPE_RANK_NAN : TYPE_RANK_NUMBER;
    }
    if (value instanceof Boolean)
      return TYPE_RANK_BOOLEAN;
    if (value instanceof String)
      return TYPE_RANK_STRING;
    if (value instanceof List)
      return 3;
    if (value instanceof Vertex)
      return 1;
    if (value instanceof Edge)
      return 2;
    // A point is the map point() returns, ordered after LIST and PATH and before the temporal types, not among the maps
    // (issue #11949)
    if (value instanceof Map<?, ?> map)
      return CypherValues.isPointShaped(map) ? TYPE_RANK_POINT : 0;
    // An array that is not a BINARY value is a sequence, ordered with the lists (issue #10380)
    if (MultiValue.isSequenceArray(value))
      return 3;
    // After the common graph and collection values, which are never temporal, so a sort over them skips the temporal checks
    final int temporal = temporalTypeRank(value);
    if (temporal >= 0)
      return TYPE_RANK_FIRST_TEMPORAL + temporal;
    return TYPE_RANK_PATH_OR_OTHER;
  }

  /** Whether a {@link #cypherTypeRank(Object)} is the rank of a temporal type. */
  public static boolean isTemporalTypeRank(final int rank) {
    return rank >= TYPE_RANK_FIRST_TEMPORAL && rank <= TYPE_RANK_LAST_TEMPORAL;
  }

  /**
   * The rank of a temporal value among the temporal types in the Cypher order of values: DATETIME(0) < LOCAL DATETIME(1) <
   * DATE(2) < TIME(3) < LOCAL TIME(4) < DURATION(5), all of them after PATH and before STRING, as Neo4j orders them. Values of
   * two different temporal types are ordered by this rank and never by their content: comparing them used to throw
   * "Cannot compare DateTime with CypherDate" out of ORDER BY (issue #10200). A native {@code java.time} or
   * {@code java.util.Date} value, or a {@code java.time.Duration} / {@code Period} parameter, ranks as the Cypher type it is
   * read as; -1 for any other value.
   */
  public static int temporalTypeRank(final Object value) {
    switch (value) {
    case CypherDateTime ignored:
      return 0;
    case CypherLocalDateTime ignored:
      return 1;
    case CypherDate ignored:
      return 2;
    case CypherTime ignored:
      return 3;
    case CypherLocalTime ignored:
      return 4;
    case CypherDuration ignored:
      return 5;
    case Duration ignored:
      return 5;
    case Period ignored:
      return 5;
    case null, default:
      break;
    }
    if (!TemporalUtil.isNativeTemporal(value))
      return -1;
    // A native java.time / java.util.Date value ranks as the Cypher type it is wrapped in
    return TemporalUtil.fromCoreJavaType(value) instanceof CypherTemporalValue wrapped ? temporalTypeRank(wrapped) : -1;
  }

  /**
   * The Cypher order of two maps, as Neo4j orders them: by size, then by their keys in ascending order, then by the values of
   * those keys in that order, each compared by {@code values}. Two points order as points, see {@link #comparePoints}, and an
   * ordinary map sorts before a point, as Neo4j orders MAP before POINT: comparing a point with a map by its keys made the
   * order cyclic.
   */
  public static int compareMaps(final Map<?, ?> a, final Map<?, ?> b, final Comparator<Object> values) {
    final boolean pointA = CypherValues.isPointShaped(a);
    final boolean pointB = CypherValues.isPointShaped(b);
    if (pointA && pointB)
      return comparePoints(a, b);
    if (pointA != pointB)
      return pointA ? 1 : -1;
    if (a.size() != b.size())
      return Integer.compare(a.size(), b.size());
    final List<Object> keysA = sortedKeys(a);
    final List<Object> keysB = sortedKeys(b);
    for (int i = 0; i < keysA.size(); i++) {
      final int cmp = BinaryComparator.compareStrings(String.valueOf(keysA.get(i)), String.valueOf(keysB.get(i)));
      if (cmp != 0)
        return cmp;
    }
    for (int i = 0; i < keysA.size(); i++) {
      final int cmp = values.compare(a.get(keysA.get(i)), b.get(keysB.get(i)));
      if (cmp != 0)
        return cmp;
    }
    return 0;
  }

  /**
   * The Cypher order of two points, as Neo4j orders them: by coordinate reference system (srid 4326, 4979, 7203, 9157), then
   * by x, y and z. A point is a map in ArcadeDB, and the map order put a WGS-84 point's latitude before its longitude and
   * points of different systems in the order of their key counts (issue #12274). A crs name that is not one of the four, on a point
   * with no srid, sorts after them, and two such names order by the name: it is all there is to tell the systems apart.
   */
  public static int comparePoints(final Map<?, ?> a, final Map<?, ?> b) {
    final double sridA = pointSrid(a);
    int cmp = BinaryComparator.compareDoubles(sridA, pointSrid(b));
    if (cmp == 0 && sridA == UNKNOWN_SRID)
      cmp = BinaryComparator.compareStrings(String.valueOf(a.get("crs")), String.valueOf(b.get("crs")));
    if (cmp != 0)
      return cmp;
    cmp = BinaryComparator.compareDoubles(((Number) a.get("x")).doubleValue(), ((Number) b.get("x")).doubleValue());
    if (cmp != 0)
      return cmp;
    cmp = BinaryComparator.compareDoubles(((Number) a.get("y")).doubleValue(), ((Number) b.get("y")).doubleValue());
    if (cmp != 0)
      return cmp;
    final Object za = a.get("z");
    final Object zb = b.get("z");
    if (za instanceof Number na && zb instanceof Number nb)
      return BinaryComparator.compareDoubles(na.doubleValue(), nb.doubleValue());
    return Boolean.compare(za instanceof Number, zb instanceof Number);
  }

  /** The srid of a point whose crs is not one of the four and that carries none: after every srid there is. */
  private static final double UNKNOWN_SRID = Double.MAX_VALUE;

  private static double pointSrid(final Map<?, ?> point) {
    if (point.get("srid") instanceof Number srid)
      return srid.doubleValue();
    final Integer srid = point.get("crs") instanceof String crs ? CypherPointFunction.sridOfCrs(crs) : null;
    return srid != null ? srid : UNKNOWN_SRID;
  }

  // The original keys sorted by their string form: a Java parameter map may hold non-String keys, and looking its values up by
  // the string form would find none (#11657)
  private static List<Object> sortedKeys(final Map<?, ?> map) {
    final List<Object> keys = new ArrayList<>(map.keySet());
    keys.sort((x, y) -> BinaryComparator.compareStrings(String.valueOf(x), String.valueOf(y)));
    return keys;
  }

  @SuppressWarnings({ "unchecked", "rawtypes" })
  public static int cypherCompare(final Object a, final Object b) {
    if (a == null && b == null)
      return 0;
    if (a == null)
      return 1;
    if (b == null)
      return -1;
    final int rankA = cypherTypeRank(a);
    final int rankB = cypherTypeRank(b);
    if (rankA != rankB)
      return Integer.compare(rankA, rankB);
    // Two values of one temporal type, either of them possibly a native java.time value: temporalTypeRank ranks a native value
    // by the Cypher class fromCoreJavaType wraps it in, so one rank is one class and the cast holds
    if (isTemporalTypeRank(rankA))
      return ((CypherTemporalValue) TemporalUtil.fromCoreJavaType(a)).compareTo((CypherTemporalValue) TemporalUtil.fromCoreJavaType(b));
    // Numbers by value: an INTEGER past 2^53 is not the double it rounds to, so reading both as double made 1500000000000000001 and
    // 1500000000000000003 equal and min() / max() answered the first row (issue #12673). The numeric entry point, not compareTo:
    // this runs once per row of every min() / max(), and compareTo tests a dozen other kinds before it reaches the numbers
    if (a instanceof Number numberA && b instanceof Number numberB)
      return BinaryComparator.compareNumbers(numberA, numberB);
    if (a instanceof String && b instanceof String)
      return BinaryComparator.compareStrings((String) a, (String) b);
    if (a instanceof Boolean && b instanceof Boolean)
      return Boolean.compare((Boolean) a, (Boolean) b);
    // BINARY values order by their bytes, unsigned, as SQL and the index order them. A byte[] is not Comparable, so without this arm
    // every pair of them tied and min() / max() kept the first row (issue #10380)
    if (a instanceof byte[] bytesA && b instanceof byte[] bytesB)
      return BinaryComparator.compareBytes(bytesA, bytesB);
    // A Map is not Comparable: without this arm every pair of maps tied and min() / max() kept the first row
    if (a instanceof Map<?, ?> mapA && b instanceof Map<?, ?> mapB)
      return compareMaps(mapA, mapB, CypherFunctionHelper::cypherCompare);
    if ((a instanceof List || MultiValue.isSequenceArray(a)) && (b instanceof List || MultiValue.isSequenceArray(b))) {
      final List<?> la = MultiValue.getMultiValueAsList(a);
      final List<?> lb = MultiValue.getMultiValueAsList(b);
      for (int i = 0; i < Math.min(la.size(), lb.size()); i++) {
        final int cmp = cypherCompare(la.get(i), lb.get(i));
        if (cmp != 0)
          return cmp;
      }
      return Integer.compare(la.size(), lb.size());
    }
    if (a instanceof Comparable && b instanceof Comparable) {
      try {
        return ((Comparable) a).compareTo(b);
      } catch (final ClassCastException e) {
        return 0;
      }
    }
    return 0;
  }

  /**
   * Name of the context variable holding the {@link StatementClock} of the statement being executed.
   */
  private static final String STATEMENT_CLOCK_VARIABLE = "$statementTime";

  /**
   * The single instant every clock-reading Cypher function in one statement answers from.
   * <p>
   * The instant is read on first use rather than when the clock is created, so a statement that never calls a
   * temporal function pays for one empty holder and nothing else. Sharing the holder - rather than the frozen
   * map - is what lets a nested plan join a statement clock its enclosing plan has not needed yet.
   * <p>
   * Not synchronized, exactly like the context variable it replaces: one statement's expressions are evaluated
   * by the thread executing it. The one machinery that would break that assumption - {@code BasicCommandContext.copy()}
   * handing each parallel worker a shallow copy of the variables map, as {@code FetchFromTypeExecutionStep}'s
   * parallel bucket scan does - is reachable only from the SQL planners, and every function reading this clock is
   * Cypher-only. A parallel scan on the Cypher side would have to revisit this.
   */
  private static final class StatementClock {
    private Map<String, Object> values;
    // Whether the statement is the first of its transaction, whose statement clock is the transaction's (issue #15389). Decided when the
    // statement starts (see inheritStatementTime), never when its rows are read: a statement begun since must not change it
    private boolean             firstOfTransaction;
    // Whether the statement's transaction was looked for when its clock was first read (see getStatementTime)
    private boolean             transactionAsked;

    private StatementClock() {
    }

    /** A clock fixed at {@code instant}: the transaction clock, which is the instant the transaction began at (issue #15389). */
    private StatementClock(final ZonedDateTime instant) {
      values = freeze(instant);
    }

    private Map<String, Object> values() {
      if (values == null)
        values = freeze(readWallClock());
      return values;
    }

    /** One clock reading, every entry derived from it. */
    private static Map<String, Object> freeze(final ZonedDateTime now) {
      final Map<String, Object> frozen = new HashMap<>();
      frozen.put(TIMESTAMP, now.toInstant().toEpochMilli());
      for (final String type : CLOCK_TYPES)
        frozen.put(type, clockValue(now, type));
      return frozen;
    }
  }

  /** The temporal types with a clock: the no-argument constructors and their {@code .statement/.transaction/.realtime} forms. */
  private static final String[] CLOCK_TYPES = { "date", "localtime", "time", "localdatetime", "datetime" };

  /**
   * The single wall-clock reading every Cypher clock is taken from: the statement clock once per statement, and
   * {@code X.realtime()} at each evaluation. One source keeps the two clocks in the same zone, so
   * {@code localdatetime.realtime()} and {@code localdatetime()} never differ by a zone offset, and {@code datetime.realtime()}
   * carries the zone {@code datetime()} carries (issue #13853).
   * <p>
   * The reading is in UTC, not in the JVM's default zone: the reference implementation's clock answers UTC whatever the host's
   * time zone is (its default statement time zone is {@code Z}), so {@code datetime()} renders {@code ...Z} with timezone
   * {@code Z}, and {@code date()}, {@code localtime()} and {@code localdatetime()} answer the UTC calendar day and wall time
   * (issue #13822).
   */
  private static ZonedDateTime readWallClock() {
    return ZonedDateTime.now(ZoneOffset.UTC);
  }

  /**
   * The value the no-argument constructor of the temporal {@code type} answers for the instant {@code now}. Shared by the
   * statement clock and the realtime clock, so both derive each type the same way: {@code time} has always reported the
   * time of day at UTC.
   */
  private static Object clockValue(final ZonedDateTime now, final String type) {
    return switch (type) {
      case "date" -> new CypherDate(now.toLocalDate());
      case "localtime" -> new CypherLocalTime(now.toLocalTime());
      case "time" -> new CypherTime(now.toInstant().atOffset(ZoneOffset.UTC).toOffsetTime());
      case "localdatetime" -> new CypherLocalDateTime(now.toLocalDateTime());
      case "datetime" -> new CypherDateTime(now);
      default -> throw new IllegalArgumentException("Not a clock type: " + type);
    };
  }

  /**
   * What {@code X.realtime()} answers with no argument: the wall clock read at this very evaluation, derived exactly as the
   * statement clock derives {@code X()} (issue #13853).
   *
   * @param type one of {@code date}, {@code localtime}, {@code time}, {@code localdatetime}, {@code datetime}
   */
  public static Object getRealtimeValue(final String type) {
    return clockValue(readWallClock(), type);
  }

  /**
   * Get or initialize the statement clock shared by every clock-reading Cypher function.
   * <p>
   * In Cypher, {@code date()}, {@code localtime()}, {@code datetime()}, {@code timestamp()} and friends must all
   * answer from the same frozen instant for the whole query: Neo4j pins them to the transaction clock, so
   * {@code RETURN timestamp() AS a, timestamp() AS b} always reports {@code a = b} and repeated calls inside one
   * statement never advance.
   * <p>
   * Every entry is derived from a <b>single</b> {@link ZonedDateTime#now()} reading. Building them from one
   * {@code now()} call per entry made the "frozen" time five successive instants instead of one, so
   * {@code date()} and {@code datetime()} in the same statement could straddle midnight and disagree about the
   * day, and {@code datetime()} and {@code localdatetime()} could disagree by a millisecond (issue #7052). Each
   * derivation is value-identical to the {@code now()} factory it replaces, including {@code time()}, which has
   * always reported the time of day at UTC.
   */
  public static Map<String, Object> getStatementTime(final CommandContext context) {
    final StatementClock clock = statementClock(context);
    // The first statement of a transaction answers the transaction clock as its own, as in Neo4j (issues #15230, #15389). Asked once
    // per statement clock, so a row-by-row evaluation of datetime() pays for a flag and nothing else
    if (!clock.transactionAsked) {
      clock.transactionAsked = true;
      if (clock.values == null) {
        final TransactionContext transaction = outermostActiveTransaction(context);
        // A transaction no statement has begun in is one this statement opened for itself (a write outside a transaction): its
        // first statement too
        if (transaction != null && (clock.firstOfTransaction || ((DatabaseInternal) context.getDatabase()).statementsBegunInTransaction() == 0))
          clock.values = transactionClock(context, transaction).values();
      }
    }
    return clock.values();
  }

  /**
   * The statement clock's instant seen from {@code zone}: what a temporal constructor given only a timezone
   * ({@code datetime('Europe/Rome')}, {@code date('UTC')}, ...) answers, so it agrees with its no-argument form and
   * with itself on every row of the statement. Reading {@code now(zone)} per call made it advance from one row to
   * the next (issue #11009).
   */
  public static ZonedDateTime getStatementTime(final CommandContext context, final ZoneId zone) {
    return ((CypherDateTime) getStatementTime(context).get("datetime")).getValue().withZoneSameInstant(zone);
  }

  /**
   * The three clocks of the temporal functions: {@code X()} and {@code X.statement()} answer the instant frozen for the statement,
   * {@code X.transaction()} the one frozen for the whole transaction, and {@code X.realtime()} the wall clock at each evaluation.
   */
  public enum Clock {
    STATEMENT, TRANSACTION, REALTIME
  }

  /**
   * Name under which the transaction clock is attached to the transaction (see {@link #getTransactionTime(CommandContext)}).
   */
  private static final String TRANSACTION_CLOCK_ATTACHMENT = "cypher.transactionClock";

  /**
   * The transaction clock, read like the statement clock ({@link #getStatementTime(CommandContext)}) but fixed for the whole
   * transaction: Neo4j answers the same {@code datetime.transaction()} in every statement of a transaction, where
   * {@code datetime()} and {@code datetime.statement()} move from one statement to the next (issue #13852).
   * <p>
   * The instant is the one the transaction began at ({@link TransactionContext#getBeginInstant()}), as in Neo4j, and the first
   * statement of the transaction answers it as its own statement clock, so that statement's {@code X()} and {@code X.transaction()}
   * agree. Being taken before anything of the transaction runs, it is never later than any wall-clock reading of the transaction,
   * whatever reads it: a statement clock, {@code X.realtime()}, {@code apoc.date.currentTimestamp()}, SQL {@code sysdate()} or the
   * application through the Java API, so the rows any of them stamped are inside a later {@code WHERE e.at >= datetime.transaction()}
   * (issues #15230, #15389). The values are built on first use and attached to the transaction until it ends, by commit or by
   * rollback ({@code TransactionContext.reset()} releases them). Without a transaction the statement is its own: the statement clock
   * answers.
   * <p>
   * The outermost active transaction holds it, the one the client sees begin and end, not a nested one a statement opened.
   */
  public static Map<String, Object> getTransactionTime(final CommandContext context) {
    final TransactionContext transaction = outermostActiveTransaction(context);
    return transaction != null ? transactionClock(context, transaction).values() : statementClock(context).values();
  }

  private static StatementClock transactionClock(final CommandContext context, final TransactionContext transaction) {
    if (transaction.getAttachment(TRANSACTION_CLOCK_ATTACHMENT) instanceof StatementClock clock)
      return clock;
    // A statement that read its clock before it began the transaction it runs in (a write opening its own) read an instant before
    // the begin: the transaction takes it, so it stays the earliest reading of the transaction and the statement's X() and
    // X.transaction() agree. A transaction with no begin instant (never begun) has nothing else to give: the statement's clock is it
    final Instant begin = transaction.getBeginInstant();
    final StatementClock statementClock = statementClock(context);
    final StatementClock clock;
    if (begin == null || (statementClock.values != null
        && ((CypherDateTime) statementClock.values.get("datetime")).getValue().toInstant().isBefore(begin)))
      clock = statementClock;
    else
      clock = new StatementClock(begin.atZone(ZoneOffset.UTC));
    // The instant is not state a statement can take back: a failed statement that read it leaves the same transaction clock behind,
    // which is what the next statement of the transaction has to see
    transaction.setAttachmentOutsideStatements(TRANSACTION_CLOCK_ATTACHMENT, clock);
    return clock;
  }

  private static TransactionContext outermostActiveTransaction(final CommandContext context) {
    final DatabaseInternal database = context.getDatabase();
    return database != null ? database.outermostActiveTransaction() : null;
  }

  /**
   * What the no-argument constructor of the temporal {@code type} answers from {@code clock}: {@code X()} and
   * {@code X.statement()}, {@code X.transaction()}, {@code X.realtime()}.
   */
  public static Object getClockValue(final CommandContext context, final String type, final Clock clock) {
    return switch (clock) {
      case REALTIME -> getRealtimeValue(type);
      case TRANSACTION -> getTransactionTime(context).get(type);
      case STATEMENT -> getStatementTime(context).get(type);
    };
  }

  /**
   * The instant a clock function given a timezone answers, seen from {@code zone}: the statement's pinned instant
   * ({@link #getStatementTime(CommandContext, ZoneId)}) for {@code X()} and {@code X.statement()}, the transaction's
   * ({@link #getTransactionTime(CommandContext)}) for {@code X.transaction()}, and the wall clock at this very evaluation for
   * {@code X.realtime()}, which exists to move inside a statement (issues #13853, #13852).
   */
  public static ZonedDateTime getClockTime(final CommandContext context, final ZoneId zone, final Clock clock) {
    // An explicit zone fixes the zone, so only the instant comes from the clock: the same instant readWallClock() reads.
    return switch (clock) {
      case REALTIME -> ZonedDateTime.now(zone);
      case TRANSACTION -> ((CypherDateTime) getTransactionTime(context).get("datetime")).getValue().withZoneSameInstant(zone);
      case STATEMENT -> getStatementTime(context, zone);
    };
  }

  /**
   * Makes a nested plan share the enclosing statement's clock instead of freezing one of its own.
   * <p>
   * A {@code CALL { }} body and every UNION branch run on a {@link CommandContext} built for them, so without
   * this the "one frozen instant per statement" contract held only inside a single context and
   * {@code CALL { RETURN timestamp() AS a } RETURN timestamp() AS b} could still report two values a tick apart -
   * the reported defect moved one level up (issue #7052). This is the same treatment the command deadline and
   * the label replacements already get in {@code CypherExecutionPlan}.
   * <p>
   * A plan with no enclosing statement is a statement starting: that is where it is decided whether it is the first statement of its
   * transaction, whose statement clock is the transaction clock (issue #15389), so the answer does not depend on when its rows are
   * read.
   *
   * @param context      the nested plan's context
   * @param outerContext the enclosing statement's context, or {@code null} when there is no enclosing statement
   */
  public static void inheritStatementTime(final CommandContext context, final CommandContext outerContext) {
    if (outerContext != null)
      context.setVariable(STATEMENT_CLOCK_VARIABLE, statementClock(outerContext));
    else if (context.getDatabase() instanceof DatabaseInternal database && database.statementsBegunInTransaction() == 1) {
      // The statement starting is the first of its transaction: decided now, so a statement begun before its rows are read does not
      // make it a later one (issue #15389). Only the first statement of a transaction pays for a holder before reading a clock
      final StatementClock clock = new StatementClock();
      clock.firstOfTransaction = true;
      context.setVariable(STATEMENT_CLOCK_VARIABLE, clock);
    }
  }

  private static StatementClock statementClock(final CommandContext context) {
    StatementClock clock = (StatementClock) context.getVariable(STATEMENT_CLOCK_VARIABLE);
    if (clock == null) {
      clock = new StatementClock();
      context.setVariable(STATEMENT_CLOCK_VARIABLE, clock);
    }
    return clock;
  }

  /**
   * Wrap a native temporal (a java.time value from ArcadeDB storage or sent as a parameter, a java.util.Date) into the
   * corresponding CypherTemporalValue. A {@code LocalTime}, {@code OffsetTime}, {@code OffsetDateTime} or {@code Instant} used to
   * be refused, so {@code duration.between($t1, $t2)} failed for a time a Bolt driver sent (issue #13569).
   */
  public static CypherTemporalValue wrapTemporal(final Object val) {
    if (TemporalUtil.fromCoreJavaType(val) instanceof CypherTemporalValue temporal)
      return temporal;
    throw new TypeMismatchException("Expected temporal value but got: " + (val == null ? "null" : val.getClass().getSimpleName()));
  }

  /**
   * Apply a map of adjustments to a truncated date: every date field, the week, quarter and ordinal ones included, applied
   * as a selection on the truncated value applies them ({@link TemporalMapFields}). Only the calendar fields and
   * {@code dayOfWeek} used to apply, the rest were dropped (issue #12297).
   */
  public static LocalDate applyDateMap(final LocalDate date, final Map<String, Object> adjustments) {
    if (adjustments == null || adjustments.isEmpty())
      return date;
    final Map<String, Object> map = TemporalMapFields.canonicalKeys(adjustments);
    TemporalMapFields.checkAdjustmentKeys(map, true, false, false);
    try {
      return TemporalMapFields.resolveDate(map, date, false);
    } catch (final DateTimeException e) {
      throw outOfRangeAdjustment(e);
    }
  }

  /**
   * Apply a map of adjustments to a truncated time.
   *
   * @param zoned whether the truncated value has a zone, which the map's {@code timezone} then replaces
   */
  public static LocalTime applyTimeMap(final LocalTime time, final Map<String, Object> adjustments, final boolean zoned) {
    if (adjustments == null || adjustments.isEmpty())
      return time;
    final Map<String, Object> map = TemporalMapFields.canonicalKeys(adjustments);
    TemporalMapFields.checkAdjustmentKeys(map, false, true, zoned);
    try {
      return TemporalMapFields.adjustTruncatedTime(time, map);
    } catch (final DateTimeException e) {
      throw outOfRangeAdjustment(e);
    }
  }

  /**
   * Apply a map of adjustments to a truncated local datetime.
   *
   * @param zoned whether the truncated value has a zone, which the map's {@code timezone} then replaces
   */
  public static LocalDateTime applyDateTimeMap(final LocalDateTime dt, final Map<String, Object> adjustments, final boolean zoned) {
    if (adjustments == null || adjustments.isEmpty())
      return dt;
    final Map<String, Object> map = TemporalMapFields.canonicalKeys(adjustments);
    TemporalMapFields.checkAdjustmentKeys(map, true, true, zoned);
    try {
      return LocalDateTime.of(TemporalMapFields.resolveDate(map, dt.toLocalDate(), false),
          TemporalMapFields.adjustTruncatedTime(dt.toLocalTime(), map));
    } catch (final DateTimeException e) {
      throw outOfRangeAdjustment(e);
    }
  }

  /**
   * A field of the adjustment map outside its range (a month of 13, a second of 61) is the caller's error, as the temporal
   * constructors answer it, not the bare {@code DateTimeException} every wire reports as an internal error (issue #14322).
   */
  private static CommandSemanticException outOfRangeAdjustment(final DateTimeException e) {
    return new CommandSemanticException("truncate() " + e.getMessage());
  }

}
