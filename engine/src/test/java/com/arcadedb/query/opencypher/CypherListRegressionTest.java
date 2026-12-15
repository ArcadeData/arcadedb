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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.LongRangeList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * Regression tests for Cypher lists: list functions refusing a non-list and answering for arrays as for lists, list literals
 * (trailing comma, used as a predicate), list predicates followed by an operator, list indexes beyond the int range and
 * split() over a list of delimiters, the coll.* functions answering as their list builtin counterparts, and size() and reverse()
 * refusing an argument outside their domain.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherListRegressionTest {
  /**
   * Regression test for issue #5476: the list functions head(), last() and tail() accepted a non-list
   * argument (INTEGER, FLOAT, BOOLEAN, STRING, MAP, NODE, ...) and silently answered null, so a wrong
   * query looked like a successful query returning no value.
   * <p>
   * Reference semantics (Neo4j / Memgraph, the OpenCypher reference implementations): the signature is
   * {@code head(list :: LIST<ANY>) :: ANY}, so a non-list argument is a client-facing type error. Only
   * {@code null} propagates to {@code null} (Cypher null semantics), and an empty list answers
   * {@code null} for head()/last() and an empty list for tail().
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ListFunctionArgument {
    private Database database;

    @BeforeEach
    void setup() {
      database = new DatabaseFactory("./target/databases/cypherlistarg5476").create();
      database.transaction(() -> database.command("opencypher", "CREATE (:Sample {num: 42, txt: 'abc', tags: ['x', 'y']})"));
    }

    @AfterEach
    void teardown() {
      if (database != null)
        database.drop();
    }

    // Regression: #5476
    @Test
    void headRejectsScalarLiterals() {
      assertTypeError("RETURN head(42) AS r", "head");
      assertTypeError("RETURN head(3.14) AS r", "head");
      assertTypeError("RETURN head(true) AS r", "head");
      assertTypeError("RETURN head('abc') AS r", "head");
      assertTypeError("RETURN head({a: 1}) AS r", "head");
    }

    // Regression: #5476
    @Test
    void lastRejectsScalarLiterals() {
      assertTypeError("RETURN last(42) AS r", "last");
      assertTypeError("RETURN last(3.14) AS r", "last");
      assertTypeError("RETURN last(true) AS r", "last");
      assertTypeError("RETURN last('abc') AS r", "last");
    }

    // Regression: #5476
    @Test
    void tailRejectsScalarLiterals() {
      assertTypeError("RETURN tail(42) AS r", "tail");
      assertTypeError("RETURN tail(3.14) AS r", "tail");
      assertTypeError("RETURN tail(true) AS r", "tail");
      assertTypeError("RETURN tail('abc') AS r", "tail");
    }

    // Regression: #5476
    @Test
    void reportedTypeNameIsTheCypherOne() {
      final Throwable thrown = catchThrowable(() -> consume("RETURN head(42) AS r"));
      assertThat(thrown).isNotNull();
      assertThat(rootMessage(thrown)).contains("INTEGER").contains("LIST");
    }

    // Regression: #5476
    @Test
    void typeErrorIsClassifiedAsAClientError() {
      // CommandParsingException (CommandSemanticException extends it) is what the HTTP layer maps to 400
      // instead of a misleading 500: see AbstractServerHttpHandler and issues #5191 / #5203.
      final Throwable thrown = catchThrowable(() -> consume("RETURN head(42) AS r"));
      assertThat(thrown).isNotNull();
      assertThat(hasInChain(thrown, CommandParsingException.class)).isTrue();
    }

    // Regression: #5476
    @Test
    void nonListPropertyValueIsRejectedAtRuntime() {
      assertTypeError("MATCH (n:Sample) RETURN head(n.num) AS r", "head");
      assertTypeError("MATCH (n:Sample) RETURN head(n.txt) AS r", "head");
      assertTypeError("MATCH (n:Sample) RETURN last(n.num) AS r", "last");
      assertTypeError("MATCH (n:Sample) RETURN tail(n.num) AS r", "tail");
    }

    // Regression: #5476
    @Test
    void nodeArgumentIsRejected() {
      assertTypeError("MATCH (n:Sample) RETURN head(n) AS r", "head");
    }

    // Regression: #5476
    @Test
    void nullPropagatesToNull() {
      assertThat(single("RETURN head(null) AS r")).isNull();
      assertThat(single("RETURN last(null) AS r")).isNull();
      assertThat(single("RETURN tail(null) AS r")).isNull();
      assertThat(single("MATCH (n:Sample) RETURN head(n.missing) AS r")).isNull();
    }

    // Regression: #5476
    @Test
    void validListArgumentsKeepWorking() {
      assertThat(single("RETURN head([42]) AS r")).isEqualTo(42L);
      assertThat(single("RETURN head([1, 2, 3]) AS r")).isEqualTo(1L);
      assertThat(single("RETURN last([1, 2, 3]) AS r")).isEqualTo(3L);
      assertThat(single("RETURN tail([1, 2, 3]) AS r")).isEqualTo(List.of(2L, 3L));
      assertThat(single("RETURN head([]) AS r")).isNull();
      assertThat(single("RETURN last([]) AS r")).isNull();
      assertThat(single("RETURN tail([]) AS r")).isEqualTo(List.of());
      assertThat(single("MATCH (n:Sample) RETURN head(n.tags) AS r")).isEqualTo("x");
      assertThat(single("MATCH (n:Sample) RETURN last(n.tags) AS r")).isEqualTo("y");
      assertThat(single("MATCH (n:Sample) RETURN tail(n.tags) AS r")).isEqualTo(List.of("y"));
      assertThat(single("MATCH (n:Sample) RETURN head(collect(n.num)) AS r")).isEqualTo(42);
    }

    // Regression: #5476
    @Test
    void arrayParameterIsStillAccepted() {
      final Map<String, Object> params = Map.of("list", new int[] { 7, 8, 9 });
      try (final ResultSet rs = database.query("opencypher", "RETURN head($list) AS h, last($list) AS l, tail($list) AS t", params)) {
        final var row = rs.next();
        assertThat((Object) row.getProperty("h")).isEqualTo(7);
        assertThat((Object) row.getProperty("l")).isEqualTo(9);
        assertThat((Object) row.getProperty("t")).isEqualTo(List.of(8, 9));
      }
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private void assertTypeError(final String query, final String functionName) {
      final Throwable thrown = catchThrowable(() -> consume(query));
      assertThat(thrown).as("query '%s' must be rejected", query).isNotNull();
      assertThat(rootMessage(thrown)).as("query '%s'", query).contains(functionName + "()");
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }

    private static String rootMessage(final Throwable thrown) {
      final StringBuilder buffer = new StringBuilder();
      for (Throwable current = thrown; current != null; current = current.getCause())
        buffer.append(current.getMessage()).append(" | ");
      return buffer.toString();
    }

    private static boolean hasInChain(final Throwable thrown, final Class<? extends Throwable> type) {
      for (Throwable current = thrown; current != null; current = current.getCause())
        if (type.isInstance(current))
          return true;
      return false;
    }
  }

  /**
   * Issue #11582: a numeric list nested in an HTTP parameter arrives as a {@code long[]} / {@code double[]}, and
   * {@code UNWIND $rows AS row CREATE (:T {l: row.l})} stores it as ARRAY_OF_LONGS / ARRAY_OF_DOUBLES. The list functions
   * that tested their argument with {@code instanceof List} / {@code instanceof Collection} refused such a value
   * ({@code isEmpty}, {@code toIntegerList}, {@code convert.toSet}, {@code map.fromLists}, ...) or read it as a scalar
   * ({@code convert.toJson} answered the Java identity string, {@code convert.toList} and {@code coll.flatten} wrapped it as
   * one element). Each function must answer for the array exactly what it answers for the equivalent list.
   */
  @Nested
  class ListFunctionsOverArrays extends TestHelper {
    private static final String[] EXPRESSIONS = { //
        "isEmpty($l)", //
        "toIntegerList($l)", //
        "toFloatList($l)", //
        "toStringList($l)", //
        "toBooleanList($l)", //
        "toString($l)", //
        "coll.flatten([$l, [7]])", //
        "apoc.coll.flatten([$l])", //
        "apoc.convert.toJson($l)", //
        "apoc.convert.toJson([$l])", //
        "apoc.convert.toList($l)", //
        "apoc.convert.toSet($l)", //
        "apoc.map.fromLists(['a', 'b', 'c'], $l)", //
        "apoc.map.fromLists($l, ['a', 'b', 'c'])", //
        "apoc.map.fromPairs([$l])", //
        "apoc.map.clean({a: 1, b: 5}, ['x'], $l)", //
        "apoc.map.removeKeys({a: 1, `3`: 5}, $l)", //
        "apoc.map.submap({a: 1, `3`: 5}, $l, [], false)", //
        "apoc.map.values({a: 1, `3`: 5}, $l)", //
        // a list of numbers is no list of strings to join (issue #13812): the strings of it are
        "apoc.text.join(toStringList($l), '-')", //
        "apoc.util.validate(true, 'values %s %s %s', $l)" };

    static Stream<Arguments> cases() {
      final List<Arguments> cases = new ArrayList<>();
      for (final String expression : EXPRESSIONS) {
        cases.add(Arguments.of(expression, new long[] { 3L, 1L, 2L }, List.of(3L, 1L, 2L)));
        cases.add(Arguments.of(expression, new double[] { 3.0, 1.0, 2.0 }, List.of(3.0, 1.0, 2.0)));
        cases.add(Arguments.of(expression, new int[] { 3, 1, 2 }, List.of(3, 1, 2)));
      }
      return cases.stream();
    }

    // Regression: #11582
    @ParameterizedTest(name = "{0} over {1}")
    @MethodSource("cases")
    void listFunctionAnswersTheSameForAnArrayAsForTheEquivalentList(final String expression, final Object array, final List<?> list) {
      assertThat(evaluate(expression, array)).as("%s with $l = %s", expression, array.getClass().getSimpleName())
          .isEqualTo(evaluate(expression, list));
    }

    @org.junit.jupiter.api.Test
    void concreteAnswersForALongArray() {
      final long[] array = { 3L, 1L, 2L };
      assertThat(evaluate("isEmpty($l)", array)).isEqualTo(false);
      assertThat(elements(evaluate("toIntegerList($l)", array))).containsExactly("3", "1", "2");
      assertThat(elements(evaluate("coll.flatten([$l, [7]])", array))).containsExactly("3", "1", "2", "7");
      assertThat(String.valueOf(evaluate("apoc.convert.toJson($l)", array)).replace(" ", "")).isEqualTo("[3,1,2]");
    }

    private static List<String> elements(final Object value) {
      assertThat(value).as("a list result, got %s", value).isInstanceOf(List.class);
      final List<String> out = new ArrayList<>();
      for (final Object o : (List<?>) value)
        out.add(String.valueOf(o));
      return out;
    }

    /** The value of the expression, or the class and message of the innermost exception when it fails. */
    private Object evaluate(final String expression, final Object value) {
      try (final ResultSet result = database.query("opencypher", "RETURN " + expression + " AS v", Map.of("l", value))) {
        return result.next().getProperty("v");
      } catch (final RuntimeException e) {
        Throwable cause = e;
        while (cause.getCause() != null && cause.getCause() != cause)
          cause = cause.getCause();
        // toString() names the Java class of what it refuses, which is not what this test is about
        final String message = expression.startsWith("toString(") ? "" : cause.getMessage();
        return "threw " + cause.getClass().getSimpleName() + ": " + message;
      }
    }
  }

  /**
   * Regression test for issue #5495: a trailing comma in a Cypher list literal ({@code [1, 2,]}) was
   * silently accepted and parsed as {@code [1, 2]}, so a malformed query produced by a generator, an
   * editing slip or a bad copy/paste looked like a valid one.
   * <p>
   * Reference semantics: the openCypher {@code ListLiteral} production requires every comma to be
   * followed by an expression, and both reference implementations agree. Verified against Neo4j
   * 2026.06.0 ({@code Invalid input ']', expected: an expression}) and Memgraph 3.x
   * ({@code no viable alternative at input '[1,2,]'}); the same holds for map literals
   * ({@code {a:1,}}) and for function arguments ({@code coalesce(1,2,)}), which ArcadeDB already
   * rejected.
   * <p>
   * This reverses the earlier issue #5180, which asked for the trailing comma to be accepted on the
   * premise that Neo4j and Memgraph allowed it. Re-tested against both engines: neither does, and
   * Neo4j's own {@code Cypher25Parser.g4} spells the rule
   * {@code LBRACKET (expression (COMMA expression)*)? RBRACKET}, with no optional trailing comma.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class TrailingCommaListLiteral {
    private Database database;

    @BeforeEach
    void setup() {
      database = new DatabaseFactory("./target/databases/cyphertrailingcomma5495").create();
    }

    @AfterEach
    void teardown() {
      if (database != null)
        database.drop();
    }

    // Regression: #5495
    @Test
    void trailingCommaInListLiteralIsRejected() {
      assertSyntaxError("RETURN [1, 2,] AS v");
    }

    // Regression: #5495
    @Test
    void trailingCommaAfterSingleElementIsRejected() {
      assertSyntaxError("RETURN [42,] AS v");
    }

    // Regression: #5495
    @Test
    void trailingCommaWithMixedElementsIsRejected() {
      assertSyntaxError("RETURN [1, 'a', true,] AS v");
    }

    // Regression: #5495
    @Test
    void trailingCommaInNestedListIsRejected() {
      assertSyntaxError("RETURN [[1, 2,], 3] AS v");
    }

    // Regression: #5495
    @Test
    void trailingCommaInListPassedToFunctionIsRejected() {
      assertSyntaxError("RETURN size([1, 2,]) AS v");
    }

    // Regression: #5495
    @Test
    void trailingCommaInListBoundByWithIsRejected() {
      assertSyntaxError("WITH [1, 2,] AS v RETURN v");
    }

    // Regression: #5495
    @Test
    void trailingCommaInListUsedAsPropertyValueIsRejected() {
      final Throwable thrown = catchThrowable(
          () -> database.transaction(() -> database.command("opencypher", "CREATE (n:Sample {tags: ['x', 'y',]}) RETURN n")));

      assertThat(thrown).isInstanceOf(CommandParsingException.class);
    }

    // Regression: #5495
    @Test
    void loneCommaInListIsRejected() {
      assertSyntaxError("RETURN [,] AS v");
    }

    // Regression: #5495
    @Test
    void doubleCommaInListIsRejected() {
      assertSyntaxError("RETURN [1,, 2] AS v");
    }

    // Regression: #5495
    /**
     * Map literals and function arguments never accepted a trailing comma; guard that they keep
     * rejecting it, so the list-literal alignment is not undone somewhere else.
     */
    @Test
    void trailingCommaInMapLiteralAndFunctionArgumentsIsRejected() {
      assertSyntaxError("RETURN {a: 1, b: 2,} AS v");
      assertSyntaxError("RETURN coalesce(1, 2,) AS v");
    }

    // Regression: #5495
    @Test
    void wellFormedListLiteralsStillWork() {
      assertThat(this.<List<Object>>queryValue("RETURN [1, 2] AS v")).containsExactly(1L, 2L);
      assertThat(this.<List<Object>>queryValue("RETURN [42] AS v")).containsExactly(42L);
      assertThat(this.<List<Object>>queryValue("RETURN [] AS v")).isEmpty();
      assertThat(this.<List<Object>>queryValue("RETURN [1, 'a', true] AS v")).containsExactly(1L, "a", true);
      assertThat(this.<List<Object>>queryValue("RETURN [[1, 2], [3]] AS v")).containsExactly(List.of(1L, 2L), List.of(3L));
      assertThat(this.<List<Object>>queryValue("WITH [1, 2] AS v RETURN v")).containsExactly(1L, 2L);
      assertThat(this.<Map<String, Object>>queryValue("RETURN {a: 1, b: 2} AS v")).containsEntry("a", 1L).containsEntry("b", 2L);
    }

    private void assertSyntaxError(final String query) {
      final Throwable thrown = catchThrowable(() -> {
        try (final ResultSet rs = database.query("opencypher", query)) {
          while (rs.hasNext())
            rs.next();
        }
      });

      assertThat(thrown).as("query <%s> must be rejected", query).isInstanceOf(CommandParsingException.class);
    }

    @SuppressWarnings("unchecked")
    private <T> T queryValue(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).as("query <%s> must return a row", query).isTrue();
        final Result r = rs.next();
        return (T) r.getProperty("v");
      }
    }
  }

  /**
   * Issue #12975: a list literal used as a predicate was true in a bare WHERE and refused under AND/OR/NOT, so the same value
   * gave two answers. A list literal is refused in every predicate position, as Neo4j refuses the coercion of a list to a
   * boolean ({@code Coercion of list to boolean is not allowed}), while a list read from a property keeps the coercion by
   * emptiness, which Neo4j accepts too.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ListLiteralPredicate extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:Node {id: 1, l: [1, 2]}), (:Node {id: 2, l: []}), (:Node {id: 3, l: [3]})"));
    }

    // Regression: #12975
    /** The condition of a WHERE, of a WITH and of a FILTER is a predicate position. */
    @Test
    void aListLiteralIsRefusedInAWhere() {
      assertRefused("MATCH (n:Node) WHERE [1, 2] RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE [] RETURN n.id");
      assertRefused("MATCH (n:Node) WITH n WHERE [1, 2] RETURN n.id");
      assertRefused("MATCH (n:Node) FILTER WHERE [1, 2] RETURN n.id");
      // the same literal under a logical operator was already refused
      assertRefused("MATCH (n:Node) WHERE [1, 2] AND true RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE NOT [1, 2] RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE true OR [1, 2] RETURN n.id");
    }

    // Regression: #14913
    /**
     * A {@code NOT} of a list literal nested in a value (a function argument, a list or map element, a CASE result, the operand
     * of IS NULL) is refused in every clause, as Neo4j refuses it. The WHERE walk used to look into AND/OR/XOR/NOT, comparisons
     * and IN only, so {@code WHERE coalesce(null, NOT [10])} ran as list truthiness.
     */
    @Test
    void aNotOfAListLiteralNestedInAWhereValueIsRefused() {
      assertRefused("MATCH (n:Node) RETURN coalesce(null, NOT [10]) AS r");
      assertRefused("MATCH (n:Node) WHERE coalesce(null, NOT [10]) RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE coalesce(null, NOT []) RETURN n.id");
      assertRefused("MATCH (n:Node) WITH n WHERE coalesce(null, NOT [10]) RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE head([NOT [10]]) RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE toBoolean(NOT []) RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE {a: NOT [10]}.a RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE CASE WHEN true THEN NOT [10] END RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE (NOT [10]) IS NULL RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE coalesce(null, NOT [10]) = false RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE coalesce(null, [10] AND true) RETURN n.id");
      assertRefused("MATCH (n:Node) RETURN {a: NOT [10]} AS r");
      // nor in the other clauses: an ORDER BY, an UNWIND, a subquery body
      assertRefused("MATCH (n:Node) RETURN n.id ORDER BY coalesce(null, NOT [10])");
      assertRefused("MATCH (n:Node) UNWIND [NOT [10]] AS x RETURN x");
      assertRefused("MATCH (n:Node) WHERE EXISTS { MATCH (m:Node) WHERE coalesce(null, NOT [10]) } RETURN n.id");
      // a list read from a property keeps its coercion by emptiness there too
      assertThat(ids("MATCH (n:Node) WHERE coalesce(null, NOT n.l) RETURN n.id AS id ORDER BY id")).containsExactly(2L);
    }

    // Regression: #14913
    /** A SET, and the ON CREATE / ON MATCH SET of a MERGE, are refused before they write anything. */
    @Test
    void aNotOfAListLiteralInASetIsRefused() {
      assertCommandRefused("MATCH (n:Node) SET n.f = coalesce(null, NOT [10])");
      assertCommandRefused("MERGE (n:Node {id: 1}) ON MATCH SET n.f = NOT [10]");
      assertCommandRefused("MERGE (n:Node {id: 99}) ON CREATE SET n.f = coalesce(null, NOT [10])");
      assertThat(ids("MATCH (n:Node) WHERE n.f IS NOT NULL OR n.id = 99 RETURN n.id AS id")).isEmpty();
    }

    // Regression: #14913
    /**
     * The WHERE of a WITH is checked as written, before the boolean simplifier folds {@code true OR x} into {@code true}: it was
     * checked only after it, so the operand it had to refuse was gone, while the same condition after a MATCH was refused.
     */
    @Test
    void aWithWhereIsCheckedBeforeItIsSimplified() {
      assertRefused("WITH 1 AS x WHERE true OR coalesce(null, NOT [10]) RETURN x");
      assertRefused("MATCH (n:Node) WITH n WHERE true OR (1 AND false) RETURN n.id");
      assertRefused("MATCH (n:Node) WITH n WHERE false AND NOT [10] RETURN n.id");
      // the same conditions after a MATCH were already refused
      assertRefused("MATCH (n:Node) WHERE true OR coalesce(null, NOT [10]) RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE true OR (1 AND false) RETURN n.id");
      // a WITH WHERE over a projected column still runs
      assertThat(ids("MATCH (n:Node) WITH n.id AS id WHERE true OR id = 1 RETURN id ORDER BY id")).containsExactly(1L, 2L, 3L);
    }

    // Regression: #12975
    /** The inline WHERE of a node or of a relationship pattern is a predicate position too. */
    @Test
    void aListLiteralIsRefusedInAnInlinePatternWhere() {
      assertRefused("MATCH (n:Node WHERE [1, 2]) RETURN n.id");
      assertRefused("MATCH (n:Node)-[r:REL WHERE [1, 2]]->(m:Node) RETURN n.id");
    }

    // Regression: #12975
    /** The WHEN of a CASE is a predicate position. */
    @Test
    void aListLiteralIsRefusedInACaseWhen() {
      assertRefused("MATCH (n:Node) RETURN CASE WHEN [1, 2] THEN 1 ELSE 0 END AS r");
      // the extended CASE compares a value with the WHEN, it does not coerce it
      final List<Result> extended = rows(
          "MATCH (n:Node) RETURN n.id AS id, CASE n.l WHEN [1, 2] THEN 1 ELSE 0 END AS r ORDER BY id");
      assertThat(extended).hasSize(3);
      assertThat(extended.getFirst().<Number>getProperty("r").longValue()).isEqualTo(1L);
      assertThat(extended.get(1).<Number>getProperty("r").longValue()).isEqualTo(0L);
      assertThat(extended.get(2).<Number>getProperty("r").longValue()).isEqualTo(0L);
    }

    // Regression: #12975
    /** The WHERE of a list predicate and the filter of a comprehension are predicate positions. */
    @Test
    void aListLiteralIsRefusedInAComprehension() {
      assertRefused("MATCH (n:Node) WHERE none(x IN [1] WHERE [1, 2]) RETURN n.id");
      assertRefused("MATCH (n:Node) RETURN [x IN [1] WHERE [1, 2] | x] AS r");
      assertRefused("MATCH (n:Node) RETURN [(n)-->(m) WHERE [1, 2] | m] AS r");
      assertRefused("RETURN allReduce(acc = 0, x IN [1, 2] | acc + x, [1, 2]) AS r");
    }

    // Regression: #12975
    /** Parentheses around the literal change nothing: the predicate is still a list literal. */
    @Test
    void aParenthesisedListLiteralIsRefused() {
      assertRefused("MATCH (n:Node) WHERE ([1, 2]) RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE (([1, 2])) RETURN n.id");
      assertRefused("MATCH (n:Node WHERE ([1, 2])) RETURN n.id");
      assertRefused("MATCH (n:Node) RETURN CASE WHEN ([1, 2]) THEN 1 ELSE 0 END AS r");
      assertRefused("MATCH (n:Node) RETURN [x IN [1] WHERE ([1, 2]) | x] AS r");
      assertRefused("MATCH (n:Node) WHERE none(x IN [1] WHERE ([1, 2])) RETURN n.id");
    }

    // Regression: #12975
    /**
     * A {@code +} with a list literal on either side is a list whatever the other side is, so its type is known when the
     * statement is parsed, and the operand check of #11760 already refuses it under a logical operator. It had the two answers
     * of the bare literal: true in a WHERE (the concatenation is never empty) and refused under AND.
     */
    @Test
    void aConcatenationWithAListLiteralIsRefused() {
      // already refused under a logical operator
      assertRefused("MATCH (n:Node) WHERE ([1] + n.l) AND true RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE [1] + n.l RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE n.l + [1] RETURN n.id");
      assertRefused("MATCH (n:Node) WHERE ([1] + n.l) RETURN n.id");
      assertRefused("MATCH (n:Node) WITH n WHERE [1] + n.l RETURN n.id");
      assertRefused("MATCH (n:Node WHERE [1] + n.l) RETURN n.id");
      assertRefused("MATCH (n:Node) RETURN CASE WHEN [1] + n.l THEN 1 ELSE 0 END AS r");
      assertRefused("MATCH (n:Node) RETURN [x IN [1] WHERE [1] + n.l | x] AS r");
      assertRefused("MATCH (n:Node) WHERE none(x IN [1] WHERE n.l + [x]) RETURN n.id");
    }

    // Regression: #12975
    /**
     * A {@code +} of two values read from properties may be a list concatenation or a sum: its type is known only when the
     * statement runs, so it is taken by whether it is empty, in a WHERE as under a logical operator.
     */
    @Test
    void aConcatenationOfPropertiesIsTrueWhenNotEmpty() {
      assertThat(ids("MATCH (n:Node) WHERE n.l + n.l RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
      assertThat(ids("MATCH (n:Node) WHERE (n.l + n.l) AND true RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
      assertThat(ids("MATCH (n:Node) RETURN CASE WHEN n.l + n.l THEN n.id ELSE 0 END AS id ORDER BY id")).containsExactly(0L, 1L, 3L);
    }

    // Regression: #12975
    /**
     * A list read from a property is a different case: its type is not known when the statement is parsed, so the value is
     * taken by whether it is empty - the coercion Neo4j applies too.
     */
    @Test
    void aListReadFromAPropertyIsTrueWhenNotEmpty() {
      assertThat(ids("MATCH (n:Node) WHERE n.l RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
      assertThat(ids("MATCH (n:Node) WHERE NOT n.l RETURN n.id AS id ORDER BY id")).containsExactly(2L);
      assertThat(ids("MATCH (n:Node) WHERE n.l OR false RETURN n.id AS id ORDER BY id")).containsExactly(1L, 3L);
    }

    // Regression: #12975
    /** A list in a value position is a value, not a predicate. */
    @Test
    void aListInAValuePositionIsNotRefused() {
      assertThat(single("RETURN [1, 2] AS r").<Object>getProperty("r")).isEqualTo(List.of(1L, 2L));
      assertThat(ids("MATCH (n:Node) WHERE [1, 2] = [1, 2] RETURN n.id AS id ORDER BY id")).containsExactly(1L, 2L, 3L);
      assertThat(ids("MATCH (n:Node) WHERE size([1, 2]) = 2 RETURN n.id AS id ORDER BY id")).containsExactly(1L, 2L, 3L);
    }

    private void assertRefused(final String query) {
      assertThatThrownBy(() -> rows(query)).as(query)
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Expected Boolean");
    }

    private void assertCommandRefused(final String command) {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", command).close())).as(command)
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Expected Boolean");
    }

    private List<Long> ids(final String query) {
      final List<Long> out = new ArrayList<>();
      for (final Result row : rows(query))
        out.add(row.<Number>getProperty("id").longValue());
      return out;
    }

    private Result single(final String query) {
      final List<Result> rows = rows(query);
      assertThat(rows).hasSize(1);
      return rows.getFirst();
    }

    private List<Result> rows(final String query) {
      final List<Result> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          out.add(rs.next());
      }
      return out;
    }
  }

  /**
   * Issue #12327: a list predicate ({@code all}, {@code any}, {@code none}, {@code single}) followed by a short operator
   * ({@code none(...)=a}, {@code any(...)<>b}) was taken for the whole expression by a text-length tolerance, and the
   * trailing comparison was silently dropped. The same tolerance decided whether a list literal was the whole expression.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ListPredicateTrailingOperator extends TestHelper {

    // Regression: #12327
    @Test
    void theReportedQueriesKeepTheComparison() {
      assertThat(single("RETURN none(x IN [1] WHERE x = 2) AS r")).isEqualTo(true);
      assertThat(single("WITH false AS a RETURN none(x IN [1] WHERE x = 2)=a AS r")).isEqualTo(false);
      assertThat(single("WITH false AS a RETURN (none(x IN [1] WHERE x = 2))=a AS r")).isEqualTo(false);
    }

    // Regression: #12327
    @Test
    void everyListPredicateKeepsATwoCharacterTrailingComparison() {
      // none(...) is true, any(...) is true, all(...) is false, single(...) is true
      assertThat(single("WITH false AS a RETURN none(x IN [1] WHERE x = 2)=a AS r")).isEqualTo(false);
      assertThat(single("WITH true AS b RETURN any(x IN [1, 2] WHERE x = 2)<>b AS r")).isEqualTo(false);
      assertThat(single("WITH false AS c RETURN all(x IN [1, 2] WHERE x = 2)<>c AS r")).isEqualTo(false);
      assertThat(single("WITH true AS d RETURN single(x IN [1, 2] WHERE x = 2)=d AS r")).isEqualTo(true);
      assertThat(single("WITH false AS e RETURN single(x IN [1, 2] WHERE x = 2)=e AS r")).isEqualTo(false);
      // <= and >= on booleans: false < true
      assertThat(single("WITH false AS f RETURN none(x IN [1] WHERE x = 2)<=f AS r")).isEqualTo(false);
      assertThat(single("WITH true AS g RETURN all(x IN [1, 2] WHERE x = 2)>=g AS r")).isEqualTo(false);
      // With whitespace, which never counted in the text compared
      assertThat(single("WITH false AS a RETURN none(x IN [1] WHERE x = 2) = a AS r")).isEqualTo(false);
    }

    // Regression: #12327
    @Test
    void longerTrailingOperatorsAndOperandsKeepWorking() {
      assertThat(single("RETURN none(x IN [1] WHERE x = 2) = false AS r")).isEqualTo(false);
      assertThat(single("RETURN any(x IN [1, 2] WHERE x = 2) AND false AS r")).isEqualTo(false);
      assertThat(single("RETURN none(x IN [1] WHERE x = 2) IS NULL AS r")).isEqualTo(false);
      assertThat(single("RETURN NOT none(x IN [1] WHERE x = 2) AS r")).isEqualTo(false);
      // A predicate as an operand on the right
      assertThat(single("WITH false AS a RETURN a=none(x IN [1] WHERE x = 2) AS r")).isEqualTo(false);
    }

    // Regression: #12327
    @Test
    void aListLiteralFollowedByAShortOperatorIsNotTheWholeExpression() {
      assertThat(single("WITH [2] AS a RETURN [1]+a AS r")).isEqualTo(List.of(1L, 2L));
      assertThat(single("WITH [1] AS a RETURN [1]=a AS r")).isEqualTo(true);
      assertThat(single("WITH [2] AS a RETURN [1]<>a AS r")).isEqualTo(true);
      assertThat(single("RETURN [1, 2, 3][1] AS r")).isEqualTo(2L);
      assertThat(single("RETURN [x IN [1, 2] | x * 2] AS r")).isEqualTo(List.of(2L, 4L));
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        final Object value = rs.next().getProperty("r");
        assertThat(rs.hasNext()).as(query).isFalse();
        return value;
      }
    }
  }

  /**
   * Regression test for #11626: a list index or slice bound beyond the int range was narrowed with intValue(), which kept
   * its low 32 bits, so [1,2,3][4294967296] wrapped round to the first element instead of answering null. The extreme longs
   * are the ones Neo4j's ExtremeValuesLibrary tests.
   */
  @Nested
  class ListIndexBeyondIntRange extends TestHelper {

    // Regression: #11626
    @Test
    void anIndexBeyondTheIntRangeIsOutOfRange() {
      for (final String index : new String[] { "4294967296", "4294967297", "-4294967296", "9223372036854775807",
          "-9223372036854775808", "2147483648", "-2147483649" })
        assertThat(cypher("RETURN [1, 2, 3][" + index + "] AS r", Map.of())).as(index).isNull();
      assertThat(cypher("RETURN [1, 2, 3][$i] AS r", Map.of("i", 4294967296L))).isNull();
      assertThat(cypher("RETURN $l[$i] AS r", Map.of("l", List.of(1, 2, 3), "i", -4294967296L))).isNull();
      // an arbitrary-precision index beyond the long range too: its longValue() keeps only the low 64 bits
      assertThat(cypher("RETURN [1, 2, 3][$i] AS r", Map.of("i", new BigInteger("18446744073709551616")))).isNull();
      assertThat(cypher("RETURN [1, 2, 3][$i] AS r", Map.of("i", new BigDecimal("9223372036854775808")))).isNull();
      // in range, and from the end, unchanged
      assertThat(cypher("RETURN [1, 2, 3][2] AS r", Map.of())).isEqualTo(3L);
      assertThat(cypher("RETURN [1, 2, 3][-3] AS r", Map.of())).isEqualTo(1L);
    }

    // Regression: #11626
    @Test
    void aSliceBoundBeyondTheIntRangeIsCutAtTheEndOfTheList() {
      assertThat(cypher("RETURN [1, 2, 3][1..9223372036854775807] AS r", Map.of())).isEqualTo(List.of(2L, 3L));
      assertThat(cypher("RETURN [1, 2, 3][0..4294967298] AS r", Map.of())).isEqualTo(List.of(1L, 2L, 3L));
      assertThat(cypher("RETURN [1, 2, 3][..4294967297] AS r", Map.of())).isEqualTo(List.of(1L, 2L, 3L));
      assertThat(cypher("RETURN [1, 2, 3][-4294967295..] AS r", Map.of())).isEqualTo(List.of(1L, 2L, 3L));
      assertThat(cypher("RETURN [1, 2, 3][4294967296..] AS r", Map.of())).isEqualTo(List.of());
      assertThat(cypher("RETURN 'abc'[1..9223372036854775807] AS r", Map.of())).isEqualTo("bc");
      assertThat(cypher("RETURN [1, 2, 3][..$to] AS r", Map.of("to", new BigDecimal("9223372036854775808")))).isEqualTo(
          List.of(1L, 2L, 3L));
    }

    // Regression: #11626
    @Test
    void anSqlIndexBeyondTheIntRangeIsOutOfRange() {
      for (final String list : new String[] { "[1, 2, 3]", "list(1, 2, 3)" })
        for (final String index : new String[] { "4294967296", "4294967297", "9223372036854775807" })
          try (final ResultSet rs = database.query("sql", "SELECT " + list + "[" + index + "] AS r")) {
            assertThat(rs.next().<Object>getProperty("r")).as(list + "[" + index + "]").isNull();
          }
    }

    private Object cypher(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        return rs.next().getProperty("r");
      }
    }
  }

  /**
   * Regression test for issue #12396: {@code split()} only accepted a single STRING delimiter, while Neo4j 5 also
   * accepts {@code split(original :: STRING, splitDelimiters :: LIST<STRING>)}, which splits the text on any of the
   * delimiters of the list.
   * <p>
   * The expected values are the ones Neo4j 5.26.33 answers (measured for this issue):
   * <ul>
   *   <li>{@code split('a1b2c', ['1','2'])} is {@code ['a','b','c']}</li>
   *   <li>{@code split('abc', ['b','a'])} is {@code ['','','c']}</li>
   *   <li>{@code split(null, ['1'])} is {@code null}</li>
   *   <li>{@code split('abc', [])} is {@code ['abc']}</li>
   *   <li>{@code split('abc', [''])} is {@code ['a','b','c']}</li>
   *   <li>{@code split('abc', ['b',null])} is {@code null}</li>
   * </ul>
   * A delimiter of the list is a literal, never a pattern: {@code split('aXb', ['.'])} is {@code ['aXb']}.
   */
  @Nested
  class SplitListDelimiter extends TestHelper {

    // Regression: #12396
    @Test
    void splitsOnAnyOfTheDelimitersOfTheList() {
      assertThat(split("split('a1b2c', ['1','2']) AS r")).containsExactly("a", "b", "c");
      assertThat(split("split('abc', ['b','a']) AS r")).containsExactly("", "", "c");
      assertThat(split("split('a1b', ['1']) AS r")).containsExactly("a", "b");
      assertThat(split("split('a,b,c', [',',';']) AS r")).containsExactly("a", "b", "c");
      assertThat(split("split('a-b_c', ['-','_']) AS r")).containsExactly("a", "b", "c");
    }

    // Regression: #12396
    @Test
    void theDelimitersAreLiteralsAndNotPatterns() {
      assertThat(split("split('aXb', ['.']) AS r")).containsExactly("aXb");
      assertThat(split("split('axb', ['a|b']) AS r")).containsExactly("axb");
      assertThat(split("split('a*b', ['*']) AS r")).containsExactly("a", "b");
      assertThat(split("split('a.b', ['.']) AS r")).containsExactly("a", "b");
    }

    // Regression: #12396
    @Test
    void theLeftmostDelimiterWinsAndTheFirstOfTheListBreaksATie() {
      // 'a' is found before 'aa', and the list order decides between two delimiters found at the same place
      assertThat(split("split('aaa', ['a','aa']) AS r")).containsExactly("", "", "", "");
      assertThat(split("split('ab', ['ab','a']) AS r")).containsExactly("", "");
      assertThat(split("split('abc', ['abc']) AS r")).containsExactly("", "");
      assertThat(split("split('abc', ['abcd']) AS r")).containsExactly("abc");
      assertThat(split("split('a,b,,c', [',',',']) AS r")).containsExactly("a", "b", "", "c");
    }

    // Regression: #12396
    @Test
    void anEmptyListSplitsNothing() {
      assertThat(split("split('abc', []) AS r")).containsExactly("abc");
    }

    // Regression: #12396
    @Test
    void anEmptyDelimiterSplitsTheTextIntoItsCharacters() {
      assertThat(split("split('abc', ['']) AS r")).containsExactly("a", "b", "c");
      // the other delimiters of the list are cut out of the text before it is split into characters
      assertThat(split("split('abc', ['','a']) AS r")).containsExactly("b", "c");
      assertThat(split("split('abc', ['','ab']) AS r")).containsExactly("c");
    }

    // Regression: #12396
    @Test
    void aNullTextOrDelimiterIsNull() {
      assertThat(split("split(null, ['1']) AS r")).isNull();
      assertThat(split("split('abc', null) AS r")).isNull();
      assertThat(split("split('abc', ['b',null]) AS r")).isNull();
    }

    // Regression: #12396
    /** Neo4j 5.26.33 reads the list in order: a null before a non-string element is null, a non-string before a null is a type error. */
    @Test
    void aNullElementAnswersNullAtTheFirstNullAsNeo4jDoes() {
      assertThat(split("split('a', [null, 1]) AS r")).isNull();
      assertThatThrownBy(() -> split("split('a', [1, null]) AS r")).isInstanceOf(TypeMismatchException.class);
    }

    // Regression: #12396
    /** Neo4j 5.26.33: cutting the other delimiters out leaves nothing, and the characters of nothing are no piece. */
    @Test
    void aTextThatTheOtherDelimitersCutToNothingIsAnEmptyList() {
      assertThat(split("split('aaa', ['','a']) AS r")).isEmpty();
      assertThat(split("split('aaa', ['a','']) AS r")).isEmpty();
      // the empty text itself is the one empty piece
      assertThat(split("split('', ['']) AS r")).containsExactly("");
      assertThat(split("split('', ['','a']) AS r")).containsExactly("");
    }

    // Regression: #12396
    /** A delimiter that is absent from the text was searched for again after every cut: quadratic on a long text. */
    @Test
    void aLongTextWithAnAbsentDelimiterIsSplitInLinearTime() {
      final int pieces = 600_000;
      final String text = "a,".repeat(pieces);
      assertTimeoutPreemptively(Duration.ofSeconds(20), () -> {
        final List<String> result = CypherFunctionHelper.splitLiteral(text, List.of(",", ";"));
        assertThat(result).hasSize(pieces + 1);
      });
    }

    // Regression: #12396
    @Test
    void aDelimiterThatIsNotAStringIsAClientTypeError() {
      assertThatThrownBy(() -> split("split('abc', [1]) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("split()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> split("split('abc', [1,'b']) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("split()")
          .hasMessageContaining("STRING");
      assertThatThrownBy(() -> split("split('abc', true) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("split()")
          .hasMessageContaining("STRING");
      // the primary argument keeps its own type check
      assertThatThrownBy(() -> split("split(5, ['1']) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("split()")
          .hasMessageContaining("STRING");
    }

    // Regression: #12396
    @Test
    void theSingleStringDelimiterStillWorks() {
      assertThat(split("split('a,b', ',') AS r")).containsExactly("a", "b");
      assertThat(split("split('abc', '') AS r")).containsExactly("a", "b", "c");
    }

    @SuppressWarnings("unchecked")
    private List<String> split(final String projection) {
      try (final ResultSet rs = database.query("opencypher", "RETURN " + projection)) {
        assertThat(rs.hasNext()).isTrue();
        return (List<String>) rs.next().getProperty("r");
      }
    }
  }

  /**
   * Issue #6403: the {@code coll.*} namespace and the Cypher list builtins answer the same question about their
   * argument and had drifted apart on every part of the answer.
   * <p>
   * The cause was one method - {@code AbstractCollFunction.asList} - which accepted only a {@code Collection},
   * where the builtins go through {@code CypherFunctionHelper.requireListArgument}. Three consequences, all
   * asserted here against the builtin that is the family's counterpart, so the two are held to the same answer
   * rather than each to a remembered one:
   * <ol>
   *   <li>a numeric-array parameter is a Cypher LIST (issue #4284) and reached {@code reverse()} but not
   *   {@code coll.sort()};</li>
   *   <li>a type error is the caller's mistake, so it is a {@link CommandSemanticException} and HTTP 400 - the
   *   {@code CommandExecutionException} the family raised is mapped to 500, and the same mistake by the same
   *   client read as a server fault through one name and as their own through the other (issues #5476/#5477/#5222);</li>
   *   <li>{@code coll.toSet} and {@code coll.distinct} were two copies of one behaviour, which is two places to
   *   fix - the arrangement issue #6354 exists to remove.</li>
   * </ol>
   * Also covered: {@code coll.min}/{@code max}/{@code sum}/{@code avg} answer a lazily evaluated range from its
   * shape instead of walking it, which is the same "answer exactly where the answer is exact" principle as
   * issue #6353.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CollFunctionParity {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-coll-parity-6403");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // ---------------------------------------------------------------------------------------------------------
    // 1. An array parameter is a LIST for the whole family, not only for the builtins
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #6403
    @Test
    void aPrimitiveArrayParameterIsAListForCollFunctionsToo() {
      final Map<String, Object> params = Map.of("arr", new long[] { 3L, 1L, 2L });

      // The builtins already accepted it (issue #4284) - asserted alongside so the two stay the same answer.
      assertThat(list("RETURN reverse($arr) AS r", params)).containsExactly(2L, 1L, 3L);
      assertThat(list("RETURN tail($arr) AS r", params)).containsExactly(1L, 2L);

      assertThat(list("RETURN coll.sort($arr) AS r", params)).containsExactly(1L, 2L, 3L);
      assertThat(list("RETURN coll.distinct($arr) AS r", params)).containsExactly(3L, 1L, 2L);
      assertThat(list("RETURN coll.union($arr, $arr) AS r", params)).containsExactly(3L, 1L, 2L);
      assertThat(list("RETURN coll.flatten($arr) AS r", params)).containsExactly(3L, 1L, 2L);
      assertThat(single("RETURN coll.indexOf($arr, 1) AS r", params)).isEqualTo(1L);
      assertThat(single("RETURN coll.max($arr) AS r", params)).isEqualTo(3L);
      assertThat(single("RETURN coll.sum($arr) AS r", params)).isEqualTo(6.0);
    }

    // Regression: #6403
    @Test
    void anObjectArrayParameterIsAListForCollFunctionsToo() {
      final Map<String, Object> params = Map.of("arr", new Object[] { "b", "a", "b" });

      assertThat(list("RETURN coll.distinct($arr) AS r", params)).containsExactly("b", "a");
      assertThat(list("RETURN coll.toSet($arr) AS r", params)).containsExactly("b", "a");
      assertThat(list("RETURN coll.sort($arr) AS r", params)).containsExactly("a", "b", "b");
    }

    // ---------------------------------------------------------------------------------------------------------
    // 2. A type error is the caller's mistake, and reads the same way through either family
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #6403
    @Test
    void aNonListArgumentIsAClientTypeErrorForCollFunctionsToo() {
      // The builtin, unchanged, as the reference wording.
      assertThatThrownBy(() -> drain("RETURN tail(42) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("Type mismatch: tail() expects a LIST<ANY> argument but got INTEGER");

      for (final String call : new String[] { "coll.sort(42)", "coll.distinct(42)", "coll.toSet(42)",
          "coll.flatten(42)", "coll.pairsMin(42)", "coll.min(42)", "coll.max(42)", "coll.sum(42)", "coll.avg(42)",
          "coll.indexOf(42, 1)", "coll.insert(42, 0, 1)", "coll.remove(42, 0)", "coll.union(42, [1])",
          "coll.unionAll(42, [1])" })
        assertThatThrownBy(() -> drain("RETURN " + call + " AS r"))
            .as("%s must report a client type error, not a server fault", call)
            .isInstanceOf(TypeMismatchException.class)
            .hasMessageContaining("Type mismatch")
            .hasMessageContaining("but got INTEGER");
    }

    // Regression: #6403
    @Test
    void aWrongArgumentCountIsAClientErrorForCollFunctionsToo() {
      // The hand-rolled "requires exactly N arguments" checks were CommandExecutionException, i.e. HTTP 500,
      // where checkArity - which every other function uses - raises CommandSemanticException.
      for (final String call : new String[] { "coll.sort([1], [2])", "coll.distinct([1], [2])", "coll.min([1], [2])",
          "coll.max([1], [2])", "coll.flatten()", "coll.indexOf([1])", "coll.insert([1], 0)", "coll.remove([1])" })
        assertThatThrownBy(() -> drain("RETURN " + call + " AS r"))
            .as("%s must report a client error", call)
            .isInstanceOf(CommandSemanticException.class);
    }

    // Regression: #6403
    @Test
    void aNonNumericFlattenDepthIsAClientErrorToo() {
      // Found in code review: depth silently stayed at its default of 1 instead of raising, for any argument that
      // was neither null, a Number nor a Boolean.
      assertThatThrownBy(() -> drain("RETURN coll.flatten([[1, 2], [3]], 'x') AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("Type mismatch");
    }

    // Regression: #6403
    @Test
    void anOutOfRangeIndexIsAClientErrorToo() {
      assertThatThrownBy(() -> drain("RETURN coll.insert([1, 2], -1, 0) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("negative");
      assertThatThrownBy(() -> drain("RETURN coll.remove([1, 2], 10) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("out of range");
      // A non-numeric index used to reach ((Number) args[1]) and surface as a bare ClassCastException.
      assertThatThrownBy(() -> drain("RETURN coll.remove([1, 2], 'x') AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("Type mismatch");
    }

    // Regression: #6403
    @Test
    void nullStillPropagatesRatherThanRaising() {
      // The one exception to the type rule, and the same one the builtins make: null in, null out.
      assertThat(single("RETURN coll.sort(null) AS r", Map.of())).isNull();
      assertThat(single("RETURN coll.distinct(null) AS r", Map.of())).isNull();
      assertThat(single("RETURN tail(null) AS r", Map.of())).isNull();
    }

    // ---------------------------------------------------------------------------------------------------------
    // 3. coll.toSet is coll.distinct
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #6403
    @Test
    void toSetAndDistinctAreOneImplementation() {
      assertThat(CypherFunctionRegistry.get("coll.toSet")).isInstanceOf(CypherFunctionRegistry.get("coll.distinct")
          .getClass());
      assertThat(list("RETURN coll.toSet([1, 1, 2]) AS r", Map.of()))
          .isEqualTo(list("RETURN coll.distinct([1, 1, 2]) AS r", Map.of()));
      // Both names keep answering, including through the apoc. prefix a migrating catalogue writes (issue #6157).
      assertThat(CypherFunctionRegistry.get("apoc.coll.toSet")).isSameAs(CypherFunctionRegistry.get("coll.toSet"));
    }

    // ---------------------------------------------------------------------------------------------------------
    // The range short-circuits, which must survive the routing change and gain the aggregates
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #6403
    @Test
    void aRangeIsStillAnsweredWithoutBeingCopied() {
      assertThat(single("RETURN coll.sort(range(1, 5)) AS r", Map.of())).isInstanceOf(LongRangeList.class);
      assertThat(single("RETURN coll.distinct(range(1, 5)) AS r", Map.of())).isInstanceOf(LongRangeList.class);
      assertThat(single("RETURN coll.toSet(range(1, 5)) AS r", Map.of())).isInstanceOf(LongRangeList.class);
      assertThat(single("RETURN coll.flatten(range(1, 5)) AS r", Map.of())).isInstanceOf(LongRangeList.class);
      assertThat(single("RETURN coll.remove(range(1, 5), 0, 2) AS r", Map.of())).isInstanceOf(LongRangeList.class);
    }

    // Regression: #6403
    @Test
    void theAggregatesAnswerARangeFromItsShape() {
      // The endpoints and the closed form, not a walk: with arcadedb.queryMaxRangeSize raised these are the
      // difference between an answer and a billion iterations.
      assertThat(single("RETURN coll.min(range(1, 10)) AS r", Map.of())).isEqualTo(1L);
      assertThat(single("RETURN coll.max(range(1, 10)) AS r", Map.of())).isEqualTo(10L);
      assertThat(single("RETURN coll.min(range(10, 1, -1)) AS r", Map.of())).isEqualTo(1L);
      assertThat(single("RETURN coll.max(range(10, 1, -1)) AS r", Map.of())).isEqualTo(10L);
      assertThat(single("RETURN coll.sum(range(1, 10)) AS r", Map.of())).isEqualTo(55.0);
      assertThat(single("RETURN coll.avg(range(1, 10)) AS r", Map.of())).isEqualTo(5.5);
      assertThat(single("RETURN coll.sum(range(1, 10, 3)) AS r", Map.of())).isEqualTo(22.0);
      assertThat(single("RETURN coll.avg(range(1, 10, 3)) AS r", Map.of())).isEqualTo(5.5);

      // The counterweight: the closed form has to give the same answer the walk gave.
      assertThat(single("RETURN coll.sum([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]) AS r", Map.of())).isEqualTo(55.0);
      assertThat(single("RETURN coll.avg([1, 4, 7, 10]) AS r", Map.of())).isEqualTo(5.5);
      assertThat(single("RETURN coll.min([]) AS r", Map.of())).isNull();
      assertThat(single("RETURN coll.avg(range(1, 0)) AS r", Map.of())).isNull();
    }

    // ---------------------------------------------------------------------------------------------------------

    private Object single(final String query, final Map<String, Object> params) {
      try (final ResultSet resultSet = database.query("opencypher", query, params)) {
        return resultSet.next().getProperty("r");
      }
    }

    @SuppressWarnings("unchecked")
    private List<Object> list(final String query, final Map<String, Object> params) {
      return (List<Object>) single(query, params);
    }

    private void drain(final String query) {
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        while (resultSet.hasNext())
          resultSet.next();
      }
    }
  }

  /**
   * Regression test for issue #5477: {@code size()} answered {@code null} for an argument that has no size at all
   * ({@code size(42)}, {@code size(true)}), which a client cannot tell apart from legal Cypher null propagation, so a
   * wrong query looked like a successful one. Those arguments are now a client-facing type error, as in Neo4j and
   * Memgraph. Sibling of issue #5476, which did the same for {@code head()}, {@code last()} and {@code tail()}.
   *
   * <p>Input domain: {@code size()} counts characters of a STRING and entries of a LIST or a MAP. Maps are counted rather
   * than rejected, following Memgraph. {@code size(null)} still answers {@code null}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class SizeArgument extends TestHelper {

    // ===================== arguments that have no size =====================

    // Regression: #5477
    @Test
    void sizeOfIntegerIsATypeError() {
      // The reproducer from the issue: RETURN size(42) used to answer {"r": null}.
      assertThatThrownBy(() -> consume("RETURN size(42) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("size()")
          .hasMessageContaining("INTEGER");
    }

    // Regression: #5477
    @Test
    void sizeOfFloatIsATypeError() {
      assertThatThrownBy(() -> consume("RETURN size(3.14) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("size()")
          .hasMessageContaining("FLOAT");
    }

    // Regression: #5477
    @Test
    void sizeOfBooleanIsATypeError() {
      assertThatThrownBy(() -> consume("RETURN size(true) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("size()")
          .hasMessageContaining("BOOLEAN");
    }

    // Regression: #5477
    @Test
    void sizeOfNodeIsATypeError() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5477 {name: 'a', age: 42})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5477) RETURN size(n) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("size()");
    }

    // Regression: #5477
    @Test
    void sizeOfIntegerPropertyIsARejectedAtRuntime() {
      // The type is known only while the query runs, so this exercises SizeFunction itself rather than the
      // statically-known-argument check in the validator.
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5477 {name: 'a', age: 42})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5477) RETURN size(n.age) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("size()")
          .hasMessageContaining("INTEGER");
    }

    // Regression: #5477
    @Test
    void sizeOfIntegerLiteralFailsEvenWhenNoRowMatches() {
      // Neo4j rejects an out-of-domain literal before running the query, so it fails even where the function would
      // never be called.
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5477 {name: 'a'})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5477) WHERE n.name = 'nobody' RETURN size(42) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("size()");
    }

    // ===================== arguments that do have a size =====================

    // Regression: #5477
    @Test
    void sizeOfNullStaysNull() {
      // Null propagation is legal Cypher and must not be turned into an error.
      assertThat(single("RETURN size(null) AS r")).isNull();
    }

    // Regression: #5477
    @Test
    void sizeOfStringAndListStillWorks() {
      assertThat(single("RETURN size('abc') AS r")).isEqualTo(3L);
      assertThat(single("RETURN size('') AS r")).isEqualTo(0L);
      assertThat(single("RETURN size([1,2,3]) AS r")).isEqualTo(3L);
      assertThat(single("RETURN size([]) AS r")).isEqualTo(0L);
    }

    // Regression: #5477
    @Test
    void sizeOfMapCountsItsEntries() {
      // Neo4j has no size() for maps; Memgraph counts the entries, which is the more useful answer.
      assertThat(single("RETURN size({a: 1, b: 2}) AS r")).isEqualTo(2L);
      assertThat(single("RETURN size({}) AS r")).isEqualTo(0L);
    }

    // Regression: #5477
    @Test
    void sizeOfCollectedRowsAndPropertiesStillWorks() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Issue5477 {name: 'a', tags: ['x', 'y']})");
        database.command("opencypher", "CREATE (:Issue5477 {name: 'b', tags: ['z']})");
      });
      assertThat(single("MATCH (n:Issue5477) RETURN size(collect(n.name)) AS r")).isEqualTo(2L);
      assertThat(single("MATCH (n:Issue5477 {name: 'a'}) RETURN size(n.tags) AS r")).isEqualTo(2L);
      assertThat(single("MATCH (n:Issue5477 {name: 'a'}) RETURN size(n.name) AS r")).isEqualTo(1L);
    }

    // Regression: #5477
    @Test
    void sizeOfArrayParameterStillWorks() {
      try (final ResultSet rs = database.query("opencypher", "RETURN size($list) AS r", Map.of("list", new int[] { 7, 8, 9 }))) {
        assertThat(((Number) rs.next().getProperty("r")).longValue()).isEqualTo(3L);
      }
    }

    // ===================== sibling functions that used to answer HTTP 500 =====================

    // Regression: #5477
    @Test
    void isEmptyOfIntegerIsAClientTypeError() {
      // isEmpty() already rejected the argument, but as a CommandExecutionException, which the HTTP layer reports as a
      // 500 server failure. An argument outside the input domain is the client's mistake: 400.
      assertThatThrownBy(() -> consume("RETURN isEmpty(42) AS r"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("isEmpty()");
    }

    // Regression: #5477
    @Test
    void isEmptyStillWorksOnStringListAndMap() {
      assertThat(single("RETURN isEmpty('') AS r")).isEqualTo(true);
      assertThat(single("RETURN isEmpty([1]) AS r")).isEqualTo(false);
      assertThat(single("RETURN isEmpty({}) AS r")).isEqualTo(true);
    }

    // Regression: #5477
    @Test
    void rangeWithFloatBoundIsAClientTypeError() {
      assertThatThrownBy(() -> consume("RETURN range(1.5, 3) AS r"))
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("range()")
          .hasMessageContaining("FLOAT");
    }

    // Regression: #5477
    @Test
    void rangeStillWorksOnIntegers() {
      assertThat(single("RETURN range(1, 3) AS r")).isEqualTo(List.of(1L, 2L, 3L));
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("r");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }

  /**
   * Regression test for issue #5801: {@code reverse()} answered {@code null} for a scalar argument outside its
   * input domain ({@code reverse(5)}, {@code reverse(true)}), which a client cannot tell apart from legal Cypher
   * null propagation ({@code reverse(null)}), so a type violation looked like a successful null result. Same class
   * of defect as #5477 ({@code size()}) and #5476 ({@code head()}/{@code last()}/{@code tail()}); this fix follows
   * their sibling {@code isEmpty()}'s precedent of a runtime-only check via {@link
   * com.arcadedb.function.cypher.CypherFunctionHelper#typeMismatch}.
   *
   * <p>Input domain: {@code reverse()} accepts a {@code STRING} or a {@code LIST<ANY>}, matching Neo4j.
   * {@code reverse(null)} still answers {@code null}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ReverseArgument extends TestHelper {

    // ===================== arguments outside the input domain =====================

    // Regression: #5801
    @Test
    void reverseOfIntegerIsATypeError() {
      // The reproducer from the issue: RETURN reverse(5) used to answer {"value": null}.
      assertThatThrownBy(() -> consume("RETURN reverse(5) AS value"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("reverse()")
          .hasMessageContaining("INTEGER");
    }

    // Regression: #5801
    @Test
    void reverseOfFloatIsATypeError() {
      assertThatThrownBy(() -> consume("RETURN reverse(3.14) AS value"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("reverse()")
          .hasMessageContaining("FLOAT");
    }

    // Regression: #5801
    @Test
    void reverseOfBooleanIsATypeError() {
      assertThatThrownBy(() -> consume("RETURN reverse(true) AS value"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("reverse()")
          .hasMessageContaining("BOOLEAN");
    }

    // Regression: #5801
    @Test
    void reverseOfNodeIsATypeError() {
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5801 {name: 'a'})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5801) RETURN reverse(n) AS value"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("reverse()");
    }

    // Regression: #5801
    @Test
    void reverseOfIntegerPropertyIsRejectedAtRuntime() {
      // The type is known only while the query runs, so this exercises ReverseFunction itself rather than any
      // parse-time literal check.
      database.transaction(() -> database.command("opencypher", "CREATE (:Issue5801 {name: 'a', age: 42})"));
      assertThatThrownBy(() -> consume("MATCH (n:Issue5801) RETURN reverse(n.age) AS value"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("reverse()")
          .hasMessageContaining("INTEGER");
    }

    // ===================== arguments that remain valid =====================

    // Regression: #5801
    @Test
    void reverseOfNullStaysNull() {
      // Null propagation is legal Cypher and must not be turned into an error.
      assertThat(single("RETURN reverse(null) AS value")).isNull();
    }

    // Regression: #5801
    @Test
    void reverseOfStringStillWorks() {
      assertThat(single("RETURN reverse('palindrome') AS value")).isEqualTo("emordnilap");
      assertThat(single("RETURN reverse('') AS value")).isEqualTo("");
    }

    // Regression: #5801
    @Test
    void reverseOfListStillWorks() {
      assertThat(single("RETURN reverse([1, 2, 3]) AS value")).isEqualTo(List.of(3L, 2L, 1L));
      assertThat(single("RETURN reverse([]) AS value")).isEqualTo(List.of());
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().getProperty("value");
      }
    }

    private void consume(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
    }
  }
}
