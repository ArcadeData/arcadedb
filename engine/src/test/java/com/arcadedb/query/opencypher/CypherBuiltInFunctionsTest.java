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
import com.arcadedb.database.Document;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.Function;
import com.arcadedb.function.FunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.agg.PercentileContFunction;
import com.arcadedb.function.agg.PercentileDiscFunction;
import com.arcadedb.function.coll.ApocCollSum;
import com.arcadedb.function.coll.CollSum;
import com.arcadedb.function.procedure.Procedure;
import com.arcadedb.function.procedure.ProcedureRegistry;
import com.arcadedb.function.vector.VectorCreateFunction;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.VirtualEdge;
import com.arcadedb.graph.VirtualVertex;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.opencypher.temporal.CypherDate;
import com.arcadedb.query.opencypher.temporal.CypherDuration;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.query.opencypher.temporal.CypherLocalTime;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

/**
 * Tests for Cypher built-in functions and procedures.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
class CypherBuiltInFunctionsTest extends TestHelper {

  @BeforeAll
  static void ensureRegistriesLoaded() {
    // Force loading of CypherProcedureRegistry to ensure its static initializer
    // registers procedures in the unified ProcedureRegistry.
    // Clear and reset both registries to ensure unified FunctionRegistry/ProcedureRegistry
    // are populated with the same instances (other tests may clear the unified registries).
    // The SQL functions are registered once, by the DefaultSQLFunctionFactory singleton: load it before the snapshot and put
    // them back after the reset, or every later test in the same JVM sees a registry without them (issue #11927).
    DefaultSQLFunctionFactory.getInstance();
    final List<Function> registeredBefore = new ArrayList<>(FunctionRegistry.getAllFunctions());
    FunctionRegistry.clear();
    ProcedureRegistry.clear();
    CypherFunctionRegistry.reset();
    CypherProcedureRegistry.reset();
    for (final Function function : registeredBefore)
      if (!FunctionRegistry.hasFunction(function.getName()))
        FunctionRegistry.register(function);
  }

  /** Issue #11927: resetting the registries for this class must not leave the SQL functions out of the unified registry. */
  @Test
  void resettingTheRegistriesKeepsTheSqlFunctions() {
    assertThat(FunctionRegistry.hasFunction("cypherRID")).isTrue();
    ensureRegistriesLoaded();
    assertThat(FunctionRegistry.hasFunction("cypherRID")).as("the SQL functions survive the reset").isTrue();
    assertThat(FunctionRegistry.hasFunction("fulltext.searchFieldsMore")).isTrue();
  }

  // ===================== REGISTRY TESTS =====================

  @Test
  void apocPrefixCompatibilityForFunctions() {
    // Test that functions can be accessed with "apoc." prefix
    assertThat(CypherFunctionRegistry.hasFunction("apoc.text.indexOf")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.map.merge")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.math.sigmoid")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.convert.toJson")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.date.currentTimestamp")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.util.md5")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.agg.median")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.coll.sum")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.coll.avg")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.coll.union")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.coll.unionAll")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.math.round")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.convert.toString")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.number.format")).isTrue();

    // Verify same function is returned with or without prefix
    assertThat(CypherFunctionRegistry.get("apoc.text.indexOf")).isSameAs(CypherFunctionRegistry.get("text.indexOf"));
    assertThat(CypherFunctionRegistry.get("apoc.map.merge")).isSameAs(CypherFunctionRegistry.get("map.merge"));
    // issue #13797: apoc.coll.sum is a function of its own (the sum of an empty list is null, as APOC answers it)
    assertThat(CypherFunctionRegistry.get("apoc.coll.sum")).isExactlyInstanceOf(ApocCollSum.class);
    assertThat(CypherFunctionRegistry.get("coll.sum")).isExactlyInstanceOf(CollSum.class);
    assertThat(CypherFunctionRegistry.get("apoc.math.round")).isSameAs(CypherFunctionRegistry.get("math.round"));
    assertThat(CypherFunctionRegistry.get("apoc.convert.toString")).isSameAs(CypherFunctionRegistry.get("convert.toString"));
    assertThat(CypherFunctionRegistry.get("apoc.number.format")).isSameAs(CypherFunctionRegistry.get("number.format"));

    // Test case insensitivity
    assertThat(CypherFunctionRegistry.get("APOC.TEXT.INDEXOF")).isSameAs(CypherFunctionRegistry.get("TEXT.INDEXOF"));
  }

  @Test
  void apocPrefixCompatibilityForCollToSetAndPairsMin() {
    // Issue #6157: the last two apoc.coll.* functions a migrating customer's query catalogue still referenced.
    assertThat(CypherFunctionRegistry.hasFunction("coll.toSet")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("coll.pairsMin")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.coll.toSet")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.coll.pairsMin")).isTrue();

    assertThat(CypherFunctionRegistry.get("apoc.coll.toSet")).isSameAs(CypherFunctionRegistry.get("coll.toSet"));
    assertThat(CypherFunctionRegistry.get("apoc.coll.pairsMin")).isSameAs(CypherFunctionRegistry.get("coll.pairsMin"));
  }

  @Test
  void apocPrefixCompatibilityForProcedures() {
    // Test that procedures can be accessed with "apoc." prefix
    assertThat(CypherProcedureRegistry.hasProcedure("apoc.merge.relationship")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("apoc.merge.node")).isTrue();

    // Verify same procedure is returned with or without prefix
    assertThat(CypherProcedureRegistry.get("apoc.merge.relationship")).isSameAs(CypherProcedureRegistry.get("merge.relationship"));
    assertThat(CypherProcedureRegistry.get("apoc.merge.node")).isSameAs(CypherProcedureRegistry.get("merge.node"));

    // Test case insensitivity
    assertThat(CypherProcedureRegistry.get("APOC.MERGE.RELATIONSHIP")).isSameAs(CypherProcedureRegistry.get("MERGE.RELATIONSHIP"));
  }

  @Test
  void apocPrefixFunctionExecution() {
    // Test that functions accessed via apoc prefix work correctly
    final StatelessFunction fn = CypherFunctionRegistry.get("apoc.text.indexOf");
    assertThat(fn).isNotNull();
    assertThat(fn.execute(new Object[] { "hello", "h" }, null)).isEqualTo(0L);

    final StatelessFunction md5 = CypherFunctionRegistry.get("apoc.util.md5");
    assertThat(md5).isNotNull();
    assertThat(md5.execute(new Object[] { "hello" }, null)).isEqualTo("5d41402abc4b2a76b9719d911017c592");
  }

  @Test
  void functionRegistryHasTextFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("text.indexOf")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("text.join")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("text.split")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("text.capitalize")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("text.camelCase")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("text.levenshteinDistance")).isTrue();
  }

  // ===================== UNIFIED REGISTRY TESTS =====================

  @Test
  void unifiedFunctionRegistryHasCypherFunctions() {
    // Verify Cypher functions are registered in unified FunctionRegistry
    assertThat(FunctionRegistry.hasFunction("text.indexOf")).isTrue();
    assertThat(FunctionRegistry.hasFunction("map.merge")).isTrue();
    assertThat(FunctionRegistry.hasFunction("math.sigmoid")).isTrue();
    assertThat(FunctionRegistry.hasFunction("convert.toJson")).isTrue();
    assertThat(FunctionRegistry.hasFunction("date.currentTimestamp")).isTrue();
    assertThat(FunctionRegistry.hasFunction("util.md5")).isTrue();
    assertThat(FunctionRegistry.hasFunction("agg.median")).isTrue();

    // Verify APOC prefix works with unified registry
    assertThat(FunctionRegistry.hasFunction("apoc.text.indexOf")).isTrue();
    assertThat(FunctionRegistry.hasFunction("APOC.MAP.MERGE")).isTrue();
  }

  @Test
  void unifiedFunctionRegistryReturnsStatelessFunction() {
    // Verify functions from unified registry are StatelessFunction
    Function fn = FunctionRegistry.get("text.indexOf");
    assertThat(fn).isNotNull();
    assertThat(fn).isInstanceOf(StatelessFunction.class);

    // Verify stateless function can be executed
    StatelessFunction sf = FunctionRegistry.getStateless("text.indexOf");
    assertThat(sf).isNotNull();
    assertThat(sf.execute(new Object[] { "hello", "h" }, null)).isEqualTo(0L);
  }

  @Test
  void unifiedProcedureRegistryHasCypherProcedures() {
    // Verify Cypher procedures are registered in unified ProcedureRegistry
    assertThat(ProcedureRegistry.hasProcedure("merge.relationship")).isTrue();
    assertThat(ProcedureRegistry.hasProcedure("merge.node")).isTrue();
    assertThat(ProcedureRegistry.hasProcedure("algo.dijkstra")).isTrue();

    // Verify APOC prefix works with unified registry
    assertThat(ProcedureRegistry.hasProcedure("apoc.merge.relationship")).isTrue();
    assertThat(ProcedureRegistry.hasProcedure("APOC.MERGE.NODE")).isTrue();
  }

  @Test
  void unifiedProcedureRegistryReturnsProcedure() {
    // Verify procedures from unified registry implement Procedure interface
    Procedure proc = ProcedureRegistry.get("merge.relationship");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("merge.relationship");
    assertThat(proc.isWriteProcedure()).isTrue();
    assertThat(proc.getYieldFields()).isEqualTo(List.of("rel"));
  }

  @Test
  void cypherFunctionInstancesAreSameInBothRegistries() {
    // Verify same instance is returned from both registries
    StatelessFunction cypherFn = CypherFunctionRegistry.get("text.indexOf");
    Function unifiedFn = FunctionRegistry.get("text.indexOf");
    assertThat(unifiedFn).isSameAs(cypherFn);

    CypherProcedure cypherProc = CypherProcedureRegistry.get("merge.relationship");
    Procedure unifiedProc = ProcedureRegistry.get("merge.relationship");
    assertThat(unifiedProc).isSameAs(cypherProc);
  }

  @Test
  void functionRegistryHasMapFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("map.merge")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("map.fromLists")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("map.setKey")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("map.flatten")).isTrue();
  }

  @Test
  void functionRegistryHasMathFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("math.sigmoid")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("math.tanh")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("math.maxLong")).isTrue();
  }

  @Test
  void functionRegistryHasConvertFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("convert.toJson")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("convert.fromJsonMap")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("convert.toList")).isTrue();
  }

  @Test
  void procedureRegistryHasMergeProcedures() {
    assertThat(CypherProcedureRegistry.hasProcedure("merge.relationship")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("merge.node")).isTrue();
  }

  // ===================== TEXT FUNCTION TESTS =====================

  @Test
  void textIndexOf() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.indexOf");
    assertThat(fn.execute(new Object[] { "hello", "h" }, null)).isEqualTo(0L);
    assertThat(fn.execute(new Object[] { "hello", "l" }, null)).isEqualTo(2L);
    assertThat(fn.execute(new Object[] { "hello", "x" }, null)).isEqualTo(-1L);
    assertThat(fn.execute(new Object[] { "hello", "l", 3 }, null)).isEqualTo(3L);
  }

  @Test
  void textJoin() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.join");
    assertThat(fn.execute(new Object[] { List.of("a", "b", "c"), "," }, null)).isEqualTo("a,b,c");
    assertThat(fn.execute(new Object[] { List.of("a", "b", "c"), "" }, null)).isEqualTo("abc");
  }

  @Test
  void textSplit() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.split");
    assertThat(fn.execute(new Object[] { "a,b,c", "," }, null)).isEqualTo(List.of("a", "b", "c"));
  }

  @Test
  void textReplace() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.replace");
    assertThat(fn.execute(new Object[] { "hello", "e", "X" }, null)).isEqualTo("hXllo");
    assertThat(fn.execute(new Object[] { "hello world", " ", "" }, null)).isEqualTo("helloworld");
  }

  @Test
  void textRegexReplace() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.regexReplace");
    assertThat(fn.execute(new Object[] { "hello", "[aeiou]", "X" }, null)).isEqualTo("hXllX");
  }

  @Test
  void textCapitalize() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.capitalize");
    assertThat(fn.execute(new Object[] { "hello" }, null)).isEqualTo("Hello");
    assertThat(fn.execute(new Object[] { "hello world" }, null)).isEqualTo("Hello world");
  }

  @Test
  void textCapitalizeAll() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.capitalizeAll");
    assertThat(fn.execute(new Object[] { "hello world" }, null)).isEqualTo("Hello World");
  }

  @Test
  void textCamelCase() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.camelCase");
    assertThat(fn.execute(new Object[] { "hello world" }, null)).isEqualTo("helloWorld");
    assertThat(fn.execute(new Object[] { "hello_world" }, null)).isEqualTo("helloWorld");
  }

  @Test
  void textSnakeCase() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.snakeCase");
    assertThat(fn.execute(new Object[] { "helloWorld" }, null)).isEqualTo("hello-world");
    assertThat(fn.execute(new Object[] { "hello world" }, null)).isEqualTo("hello-world");
  }

  @Test
  void textUpperCamelCase() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.upperCamelCase");
    assertThat(fn.execute(new Object[] { "hello world" }, null)).isEqualTo("HelloWorld");
  }

  @Test
  void textLpad() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.lpad");
    assertThat(fn.execute(new Object[] { "42", 5, "0" }, null)).isEqualTo("00042");
    assertThat(fn.execute(new Object[] { "42", 2, "0" }, null)).isEqualTo("42");
  }

  @Test
  void textRpad() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.rpad");
    assertThat(fn.execute(new Object[] { "42", 5, "0" }, null)).isEqualTo("42000");
  }

  @Test
  void textSlug() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.slug");
    assertThat(fn.execute(new Object[] { "Hello World!" }, null)).isEqualTo("Hello-World-");
    assertThat(fn.execute(new Object[] { "Hello World!", "_" }, null)).isEqualTo("Hello_World_");
  }

  @Test
  void textLevenshteinDistance() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.levenshteinDistance");
    assertThat(fn.execute(new Object[] { "hello", "hello" }, null)).isEqualTo(0L);
    assertThat(fn.execute(new Object[] { "hello", "hallo" }, null)).isEqualTo(1L);
    assertThat(fn.execute(new Object[] { "kitten", "sitting" }, null)).isEqualTo(3L);
  }

  @Test
  void textLevenshteinSimilarity() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.levenshteinSimilarity");
    assertThat(fn.execute(new Object[] { "hello", "hello" }, null)).isEqualTo(1.0);
    // hello vs hallo has distance 1, max length 5, so similarity = 1 - 1/5 = 0.8
    assertThat((Double) fn.execute(new Object[] { "hello", "hallo" }, null)).isCloseTo(0.8, within(0.001));
  }

  @Test
  void textHammingDistance() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.hammingDistance");
    assertThat(fn.execute(new Object[] { "hello", "hello" }, null)).isEqualTo(0L);
    assertThat(fn.execute(new Object[] { "hello", "hallo" }, null)).isEqualTo(1L);
  }

  @Test
  void textCharAt() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.charAt");
    assertThat(fn.execute(new Object[] { "hello", 0 }, null)).isEqualTo(104L);
    assertThat(fn.execute(new Object[] { "hello", 4 }, null)).isEqualTo(111L);
    assertThat(fn.execute(new Object[] { "hello", 10 }, null)).isNull();
  }

  @Test
  void textCode() {
    final StatelessFunction fn = CypherFunctionRegistry.get("text.code");
    assertThat(fn.execute(new Object[] { 65L }, null)).isEqualTo("A");
    assertThat(fn.execute(new Object[] { 97L }, null)).isEqualTo("a");
  }

  // ===================== MAP FUNCTION TESTS =====================

  @Test
  void mapMerge() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.merge");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { Map.of("a", 1), Map.of("b", 2) }, null);
    assertThat(result.get("a")).isEqualTo(1);
    assertThat(result.get("b")).isEqualTo(2);
  }

  @Test
  void mapMergeOverride() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.merge");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { Map.of("a", 1), Map.of("a", 2) }, null);
    assertThat(result.get("a")).isEqualTo(2);
  }

  @Test
  void mapFromLists() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.fromLists");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { List.of("a", "b"), List.of(1, 2) }, null);
    assertThat(result.get("a")).isEqualTo(1);
    assertThat(result.get("b")).isEqualTo(2);
  }

  @Test
  void mapFromPairs() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.fromPairs");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { List.of(List.of("a", 1), List.of("b", 2)) }, null);
    assertThat(result.get("a")).isEqualTo(1);
    assertThat(result.get("b")).isEqualTo(2);
  }

  @Test
  void mapSetKey() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.setKey");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { Map.of("a", 1), "b", 2 }, null);
    assertThat(result.get("a")).isEqualTo(1);
    assertThat(result.get("b")).isEqualTo(2);
  }

  @Test
  void mapRemoveKey() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.removeKey");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { Map.of("a", 1, "b", 2), "a" }, null);
    assertThat(result).doesNotContainKey("a");
    assertThat(result.get("b")).isEqualTo(2);
  }

  @Test
  void mapFlatten() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.flatten");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { Map.of("a", Map.of("b", 1)), "." }, null);
    assertThat(result.get("a.b")).isEqualTo(1);
  }

  @Test
  void mapSubmap() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.submap");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { Map.of("a", 1, "b", 2, "c", 3), List.of("a", "c") }, null);
    assertThat(result).hasSize(2);
    assertThat(result.get("a")).isEqualTo(1);
    assertThat(result.get("c")).isEqualTo(3);
    assertThat(result).doesNotContainKey("b");
  }

  // ===================== MATH FUNCTION TESTS =====================

  @Test
  void mathSigmoid() {
    final StatelessFunction fn = CypherFunctionRegistry.get("math.sigmoid");
    assertThat(fn.execute(new Object[] { 0.0 }, null)).isEqualTo(0.5);
    assertThat((Double) fn.execute(new Object[] { 10.0 }, null)).isGreaterThan(0.99);
    assertThat((Double) fn.execute(new Object[] { -10.0 }, null)).isLessThan(0.01);
  }

  @Test
  void mathTanh() {
    final StatelessFunction fn = CypherFunctionRegistry.get("math.tanh");
    assertThat((Double) fn.execute(new Object[] { 0.0 }, null)).isCloseTo(0.0, within(0.001));
  }

  @Test
  void mathMaxLong() {
    final StatelessFunction fn = CypherFunctionRegistry.get("math.maxLong");
    assertThat(fn.execute(new Object[] {}, null)).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  void mathMinLong() {
    final StatelessFunction fn = CypherFunctionRegistry.get("math.minLong");
    assertThat(fn.execute(new Object[] {}, null)).isEqualTo(Long.MIN_VALUE);
  }

  @Test
  void mathMaxDouble() {
    final StatelessFunction fn = CypherFunctionRegistry.get("math.maxDouble");
    assertThat(fn.execute(new Object[] {}, null)).isEqualTo(Double.MAX_VALUE);
  }

  @Test
  void mathRound() {
    final StatelessFunction fn = CypherFunctionRegistry.get("math.round");
    assertThat(fn.execute(new Object[] { 3.7 }, null)).isEqualTo(4.0);
    assertThat(fn.execute(new Object[] { 3.14159, 2 }, null)).isEqualTo(3.14);
    assertThat(fn.execute(new Object[] { 2.5, 0, "HALF_EVEN" }, null)).isEqualTo(2.0);
  }

  @Test
  void mathRoundApocPrefix() {
    final ResultSet rs = database.query("opencypher", "RETURN apoc.math.round(3.456, 1) AS result");
    assertThat(rs.hasNext()).isTrue();
    assertThat(rs.next().<Number>getProperty("result").doubleValue()).isEqualTo(3.5);
  }

  @Test
  void mathRoundWrongArityErrorNamesMathRound() {
    // MathRound delegates to RoundFunction; the arity error must name "math.round", not the delegate's own "round".
    assertThatThrownBy(() -> database.query("opencypher", "RETURN math.round(1, 2, 3, 4) AS result").hasNext())
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("math.round");
  }

  // ===================== CONVERT FUNCTION TESTS =====================

  @Test
  void convertToJson() {
    final StatelessFunction fn = CypherFunctionRegistry.get("convert.toJson");
    assertThat(fn.execute(new Object[] { Map.of("a", 1) }, null)).isEqualTo("{\"a\":1}");
    assertThat(fn.execute(new Object[] { List.of(1, 2, 3) }, null)).isEqualTo("[1,2,3]");
  }

  @Test
  void convertFromJsonMap() {
    final StatelessFunction fn = CypherFunctionRegistry.get("convert.fromJsonMap");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { "{\"a\":1}" }, null);
    assertThat(((Number) result.get("a")).intValue()).isEqualTo(1);
  }

  @Test
  void convertFromJsonList() {
    final StatelessFunction fn = CypherFunctionRegistry.get("convert.fromJsonList");
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) fn.execute(new Object[] { "[1,2,3]" }, null);
    assertThat(result).hasSize(3);
    assertThat(((Number) result.get(0)).intValue()).isEqualTo(1);
  }

  @Test
  void convertToList() {
    final StatelessFunction fn = CypherFunctionRegistry.get("convert.toList");
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) fn.execute(new Object[] { 42 }, null);
    assertThat(result).hasSize(1);
    assertThat(result.get(0)).isEqualTo(42);
  }

  @Test
  void convertToSet() {
    final StatelessFunction fn = CypherFunctionRegistry.get("convert.toSet");
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) fn.execute(
        new Object[] { List.of(1, 2, 2, 3, 3, 3) }, null);
    assertThat(result).hasSize(3);
  }

  @Test
  void convertToBoolean() {
    final StatelessFunction fn = CypherFunctionRegistry.get("convert.toBoolean");
    assertThat(fn.execute(new Object[] { "true" }, null)).isEqualTo(true);
    assertThat(fn.execute(new Object[] { "false" }, null)).isEqualTo(false);
    assertThat(fn.execute(new Object[] { 1 }, null)).isEqualTo(true);
    assertThat(fn.execute(new Object[] { 0 }, null)).isEqualTo(false);
  }

  @Test
  void convertToInteger() {
    final StatelessFunction fn = CypherFunctionRegistry.get("convert.toInteger");
    assertThat(fn.execute(new Object[] { "42" }, null)).isEqualTo(42L);
    assertThat(fn.execute(new Object[] { 42.9 }, null)).isEqualTo(42L);
    assertThat(fn.execute(new Object[] { true }, null)).isEqualTo(1L);
  }

  @Test
  void convertToFloat() {
    final StatelessFunction fn = CypherFunctionRegistry.get("convert.toFloat");
    assertThat(fn.execute(new Object[] { "42" }, null)).isEqualTo(42.0);
    assertThat(fn.execute(new Object[] { "42.5" }, null)).isEqualTo(42.5);
  }

  @Test
  void convertToStringFn() {
    final StatelessFunction fn = CypherFunctionRegistry.get("convert.toString");
    assertThat(fn.execute(new Object[] { 42 }, null)).isEqualTo("42");
    assertThat(fn.execute(new Object[] { true }, null)).isEqualTo("true");
    assertThat(fn.execute(new Object[] { (Object) null }, null)).isNull();
  }

  @Test
  void convertToStringApocPrefix() {
    final ResultSet rs = database.query("opencypher", "RETURN apoc.convert.toString(42) AS result");
    assertThat(rs.hasNext()).isTrue();
    assertThat(rs.next().<String>getProperty("result")).isEqualTo("42");
  }

  @Test
  void convertToStringWrongArityErrorNamesConvertToString() {
    // ConvertToString delegates to ToStringFunction; the arity error must name "convert.toString", not "toString".
    assertThatThrownBy(() -> database.query("opencypher", "RETURN convert.toString(1, 2) AS result").hasNext())
        .isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("convert.toString");
  }

  // ===================== NUMBER FUNCTION TESTS =====================

  @Test
  void numberFormatDefaultPattern() {
    final StatelessFunction fn = CypherFunctionRegistry.get("number.format");
    assertThat(fn.execute(new Object[] { 1234.5 }, null)).isEqualTo("1,234.5");
  }

  @Test
  void numberFormatCustomPattern() {
    final StatelessFunction fn = CypherFunctionRegistry.get("number.format");
    assertThat(fn.execute(new Object[] { 1234.5678, "#,##0.00" }, null)).isEqualTo("1,234.57");
  }

  @Test
  void numberFormatApocPrefix() {
    final ResultSet rs = database.query("opencypher", "RETURN apoc.number.format(1000000, '#,###') AS result");
    assertThat(rs.hasNext()).isTrue();
    assertThat(rs.next().<String>getProperty("result")).isEqualTo("1,000,000");
  }

  @Test
  void numberFormatWrongArity() {
    assertThatThrownBy(() -> database.query("opencypher", "RETURN number.format() AS result").hasNext())
        .isInstanceOf(CommandSemanticException.class);
  }

  @Test
  void numberFormatExplicitNullPatternPropagates() {
    // An explicitly-written null pattern propagates to null, same convention round()'s mode argument follows -
    // distinct from the pattern being omitted entirely, which falls back to the default pattern.
    final StatelessFunction fn = CypherFunctionRegistry.get("number.format");
    assertThat(fn.execute(new Object[] { 1234.5, null }, null)).isNull();
  }

  // ===================== DATE FUNCTION TESTS =====================

  @Test
  void functionRegistryHasDateFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("date.format")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("date.parse")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("date.add")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("date.convert")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("date.field")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("date.fields")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("date.currentTimestamp")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("date.toISO8601")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("date.fromISO8601")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("date.systemTimezone")).isTrue();
  }

  @Test
  void dateCurrentTimestamp() {
    final StatelessFunction fn = CypherFunctionRegistry.get("date.currentTimestamp");
    final long before = System.currentTimeMillis();
    final long result = (Long) fn.execute(new Object[] {}, null);
    final long after = System.currentTimeMillis();
    assertThat(result).isBetween(before, after);
  }

  @Test
  void dateSystemTimezone() {
    final StatelessFunction fn = CypherFunctionRegistry.get("date.systemTimezone");
    final String result = (String) fn.execute(new Object[] {}, null);
    assertThat(result).isNotNull().isNotEmpty();
  }

  @Test
  void dateFormat() {
    final StatelessFunction fn = CypherFunctionRegistry.get("date.format");
    // Test with a known timestamp (2024-01-15T10:30:00 UTC = 1705314600000)
    final String result = (String) fn.execute(new Object[] { 1705314600000L, "ms", "yyyy-MM-dd" }, null);
    assertThat(result).isNotNull().matches("\\d{4}-\\d{2}-\\d{2}");
  }

  @Test
  void dateFormatPointInTimeIgnoresUnit() {
    final StatelessFunction fn = CypherFunctionRegistry.get("date.format");
    final long millis = 1705314600000L;
    final Object[] points = { new Date(millis), Instant.ofEpochMilli(millis),
        ZonedDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneId.systemDefault()),
        LocalDateTime.ofInstant(Instant.ofEpochMilli(millis), ZoneId.systemDefault()) };
    final String expected = (String) fn.execute(new Object[] { millis, "ms", "yyyy-MM-dd" }, null);
    for (final Object point : points) {
      assertThat(fn.execute(new Object[] { point, "ms", "yyyy-MM-dd" }, null)).isEqualTo(expected);
      assertThat(fn.execute(new Object[] { point, "s", "yyyy-MM-dd" }, null)).isEqualTo(expected);
      assertThat(fn.execute(new Object[] { point, "d", "yyyy-MM-dd" }, null)).isEqualTo(expected);
      assertThatThrownBy(() -> fn.execute(new Object[] { point, "bogus", "yyyy-MM-dd" }, null)).isInstanceOf(RuntimeException.class);
    }
  }

  @Test
  void dateFormatNumericCountIsStillScaled() {
    final StatelessFunction fn = CypherFunctionRegistry.get("date.format");
    final String expected = (String) fn.execute(new Object[] { 1705314600000L, "ms", "yyyy-MM-dd" }, null);
    assertThat(fn.execute(new Object[] { 1705314600L, "s", "yyyy-MM-dd" }, null)).isEqualTo(expected);
  }

  @Test
  void dateFormatNumericOverflowIsAnError() {
    final StatelessFunction fn = CypherFunctionRegistry.get("date.format");
    // a count too large for its unit is the caller's mistake, not a raw ArithmeticException (a server fault, issue #14882)
    assertThatThrownBy(() -> fn.execute(new Object[] { Long.MAX_VALUE, "d", "yyyy-MM-dd" }, null)).isInstanceOf(
        IllegalArgumentException.class).hasCauseInstanceOf(ArithmeticException.class);
  }

  @Test
  void dateField() {
    final StatelessFunction fn = CypherFunctionRegistry.get("date.field");
    // Test extracting year from a timestamp
    final Long year = (Long) fn.execute(new Object[] { 1705314600000L, "year" }, null);
    assertThat(year).isEqualTo(2024L);
  }

  @Test
  void dateConvert() {
    final StatelessFunction fn = CypherFunctionRegistry.get("date.convert");
    // Convert 1000 ms to seconds
    final Long result = (Long) fn.execute(new Object[] { 1000L, "ms", "s" }, null);
    assertThat(result).isEqualTo(1L);

    // Convert 60 seconds to minutes
    final Long result2 = (Long) fn.execute(new Object[] { 60L, "s", "m" }, null);
    assertThat(result2).isEqualTo(1L);
  }

  @Test
  void dateAdd() {
    final StatelessFunction fn = CypherFunctionRegistry.get("date.add");
    // Add 1 day (86400000 ms) to a timestamp
    final long timestamp = 1705314600000L;
    final Long result = (Long) fn.execute(new Object[] { timestamp, 1L, "d" }, null);
    assertThat(result).isEqualTo(timestamp + 86400000L);
  }

  // ===================== UTIL FUNCTION TESTS =====================

  @Test
  void functionRegistryHasUtilFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("util.md5")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("util.sha1")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("util.sha256")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("util.sha512")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("util.compress")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("util.decompress")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("util.sleep")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("util.validate")).isTrue();

  }

  @Test
  void utilMd5() {
    final StatelessFunction fn = CypherFunctionRegistry.get("util.md5");
    final String result = (String) fn.execute(new Object[] { "hello" }, null);
    assertThat(result).isEqualTo("5d41402abc4b2a76b9719d911017c592");
  }

  @Test
  void utilSha1() {
    final StatelessFunction fn = CypherFunctionRegistry.get("util.sha1");
    final String result = (String) fn.execute(new Object[] { "hello" }, null);
    assertThat(result).isEqualTo("aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d");
  }

  @Test
  void utilSha256() {
    final StatelessFunction fn = CypherFunctionRegistry.get("util.sha256");
    final String result = (String) fn.execute(new Object[] { "hello" }, null);
    assertThat(result).isEqualTo("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824");
  }

  @Test
  void utilSha512() {
    final StatelessFunction fn = CypherFunctionRegistry.get("util.sha512");
    final String result = (String) fn.execute(new Object[] { "hello" }, null);
    assertThat(result).isEqualTo(
        "9b71d224bd62f3785d96d46ad3ea3d73319bfbc2890caadae2dff72519673ca72323c3d99ba5c11d7c7acc6e14b8c5da0c4663475c2e5c3adef46f73bcdec043");
  }

  @Test
  void utilCompressDecompress() {
    final StatelessFunction compress = CypherFunctionRegistry.get("util.compress");
    final StatelessFunction decompress = CypherFunctionRegistry.get("util.decompress");

    final String original = "Hello, World! This is a test string for compression.";
    final byte[] compressed = (byte[]) compress.execute(new Object[] { original, Map.of("compression", "GZIP") }, null);
    assertThat(compressed).isNotEmpty();

    final String decompressed = (String) decompress.execute(new Object[] { compressed, Map.of("compression", "GZIP") }, null);
    assertThat(decompressed).isEqualTo(original);
  }

  @Test
  void utilValidateSuccess() {
    final StatelessFunction fn = CypherFunctionRegistry.get("util.validate");
    final Boolean result = (Boolean) fn.execute(new Object[] { false, "Should not throw" }, null);
    assertThat(result).isTrue();
  }

  @Test
  void utilValidateFailure() {
    final StatelessFunction fn = CypherFunctionRegistry.get("util.validate");
    assertThatThrownBy(() -> fn.execute(new Object[] { true, "Validation failed!" }, null))
        .isInstanceOf(IllegalArgumentException.class);
  }

  // ===================== AGG FUNCTION TESTS =====================

  @Test
  void functionRegistryHasAggFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("agg.first")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("agg.last")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("agg.nth")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("agg.slice")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("agg.median")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("agg.percentiles")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("agg.statistics")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("agg.product")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("agg.minItems")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("agg.maxItems")).isTrue();
  }

  @Test
  void aggFirst() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.first");
    assertThat(fn.execute(new Object[] { List.of("a", "b", "c") }, null)).isEqualTo("a");
    assertThat(fn.execute(new Object[] { Arrays.asList(null, "b", "c") }, null)).isEqualTo("b");
  }

  @Test
  void aggLast() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.last");
    assertThat(fn.execute(new Object[] { List.of("a", "b", "c") }, null)).isEqualTo("c");
  }

  @Test
  void aggNth() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.nth");
    assertThat(fn.execute(new Object[] { List.of("a", "b", "c"), 1 }, null)).isEqualTo("b");
    assertThat(fn.execute(new Object[] { List.of("a", "b", "c"), 10 }, null)).isNull();
  }

  @Test
  void aggSlice() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.slice");
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) fn.execute(new Object[] { List.of(1, 2, 3, 4, 5), 1, 4 }, null);
    assertThat(result).isEqualTo(List.of(2, 3, 4));
  }

  @Test
  void aggSliceDefaultsFromToZeroWhenNull() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.slice");
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) fn.execute(new Object[] { List.of(1, 2, 3, 4, 5), null, 3 }, null);
    assertThat(result).isEqualTo(List.of(1, 2, 3));
  }

  @Test
  void aggSliceDefaultsToToListSizeWhenOmitted() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.slice");
    @SuppressWarnings("unchecked")
    final List<Object> result = (List<Object>) fn.execute(new Object[] { List.of(1, 2, 3, 4, 5), 2 }, null);
    assertThat(result).isEqualTo(List.of(3, 4, 5));
  }

  @Test
  void aggMedian() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.median");
    // Odd number of elements
    assertThat(fn.execute(new Object[] { List.of(1, 2, 3, 4, 5) }, null)).isEqualTo(3.0);
    // Even number of elements
    assertThat(fn.execute(new Object[] { List.of(1, 2, 3, 4) }, null)).isEqualTo(2.5);
  }

  @Test
  void aggPercentiles() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.percentiles");
    @SuppressWarnings("unchecked")
    final List<Double> result = (List<Double>) fn.execute(
        new Object[] { List.of(1.0, 2.0, 3.0, 4.0, 5.0), List.of(0.5) }, null);
    assertThat(result).hasSize(1);
    assertThat(result.getFirst()).isCloseTo(3.0, within(0.001));
  }

  @Test
  void aggStatistics() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.statistics");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { List.of(1.0, 2.0, 3.0, 4.0, 5.0) }, null);

    assertThat(result.get("count")).isEqualTo(5L);
    assertThat(result.get("min")).isEqualTo(1.0);
    assertThat(result.get("max")).isEqualTo(5.0);
    assertThat(result.get("sum")).isEqualTo(15.0);
    assertThat(result.get("mean")).isEqualTo(3.0);
  }

  @Test
  void aggProduct() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.product");
    assertThat(fn.execute(new Object[] { List.of(1.0, 2.0, 3.0, 4.0, 5.0) }, null)).isEqualTo(120.0);
  }

  @Test
  void aggMinItems() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.minItems");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { List.of(3.0, 1.0, 2.0, 1.0, 4.0), List.of("c", "a", "b", "d", "e") }, null);

    assertThat(result.get("value")).isEqualTo(1.0);
    @SuppressWarnings("unchecked")
    final List<Object> items = (List<Object>) result.get("items");
    assertThat(items).hasSize(2).contains("a", "d");
  }

  @Test
  void aggMaxItems() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.maxItems");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { List.of(3.0, 1.0, 5.0, 2.0, 5.0), List.of("a", "b", "c", "d", "e") }, null);

    assertThat(result.get("value")).isEqualTo(5.0);
    @SuppressWarnings("unchecked")
    final List<Object> items = (List<Object>) result.get("items");
    assertThat(items).hasSize(2).contains("c", "e");
  }

  // Issue #6672: agg.statistics()/agg.maxItems() seeded their running max with Double.MIN_VALUE, the smallest
  // POSITIVE double (~4.9E-324), not the most-negative double. For a dataset whose true maximum is <= 0 the seed
  // was never beaten, so agg.statistics() reported a bogus tiny-positive max and agg.maxItems() returned a bogus
  // value with an empty items list.
  @Test
  void aggStatisticsMaxOfAllNegativeValuesIsTheActualMaximum() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.statistics");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(new Object[] { List.of(-5.0, -3.0, -1.0) }, null);

    assertThat(result.get("max")).isEqualTo(-1.0);
    assertThat(result.get("min")).isEqualTo(-5.0);
  }

  @Test
  void aggStatisticsMaxOfAllZeroValuesIsZero() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.statistics");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(new Object[] { List.of(0.0, 0.0, 0.0) }, null);

    assertThat(result.get("max")).isEqualTo(0.0);
  }

  @Test
  void aggMaxItemsOfAllNegativeValuesReturnsTheActualMaximumAndItsItems() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.maxItems");
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(
        new Object[] { List.of(-5.0, -3.0, -1.0), List.of("a", "b", "c") }, null);

    assertThat(result.get("value")).isEqualTo(-1.0);
    @SuppressWarnings("unchecked")
    final List<Object> items = (List<Object>) result.get("items");
    assertThat(items).containsExactly("c");
  }

  // Issue #6677: several functions cast a positional argument to (Number) with no type check, so a non-numeric
  // argument threw a raw ClassCastException (HTTP 500) instead of a clean client type error. Fixed by routing
  // through CypherFunctionHelper.requireNumberArgument(), the same mechanism #6609 introduced for left/right/substring.
  // (RangeFunction, also named in #6677, already validated its arguments before this issue was filed - see #5909 -
  // so it is not part of this fix.)
  @Test
  void aggNthOfNonNumericIndexIsAClientTypeErrorNotAClassCastException() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.nth");
    assertThatThrownBy(() -> fn.execute(new Object[] { List.of("a", "b", "c"), List.of() }, null))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("agg.nth()")
        .hasMessageContaining("LIST");
  }

  @Test
  void aggSliceOfNonNumericBoundIsAClientTypeErrorNotAClassCastException() {
    final StatelessFunction fn = CypherFunctionRegistry.get("agg.slice");
    assertThatThrownBy(() -> fn.execute(new Object[] { List.of(1, 2, 3), "not-a-number", 2 }, null))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("agg.slice()")
        .hasMessageContaining("STRING");
    assertThatThrownBy(() -> fn.execute(new Object[] { List.of(1, 2, 3), 0, "not-a-number" }, null))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("agg.slice()")
        .hasMessageContaining("STRING");
  }

  @Test
  void percentileContOfNonNumericPercentileIsAClientTypeErrorNotAClassCastException() {
    final StatelessFunction fn = new PercentileContFunction();
    assertThatThrownBy(() -> fn.execute(new Object[] { 3.0, List.of() }, null))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("percentileCont()")
        .hasMessageContaining("LIST");
  }

  @Test
  void percentileDiscOfNonNumericPercentileIsAClientTypeErrorNotAClassCastException() {
    final StatelessFunction fn = new PercentileDiscFunction();
    assertThatThrownBy(() -> fn.execute(new Object[] { 3.0, List.of() }, null))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("percentileDisc()")
        .hasMessageContaining("LIST");
  }

  @Test
  void vectorCreateOfNonNumericDimensionIsAClientTypeErrorNotAClassCastException() {
    final StatelessFunction fn = new VectorCreateFunction();
    assertThatThrownBy(() -> fn.execute(new Object[] { List.of(1.0, 2.0), List.of() }, null))
        .isInstanceOf(TypeMismatchException.class)
        .hasMessageContaining("vector_create()")
        .hasMessageContaining("LIST");
  }

  // ===================== NODE FUNCTION TESTS =====================

  @Test
  void functionRegistryHasNodeFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("node.degree")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("node.degree.in")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("node.degree.out")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("node.labels")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("node.id")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("node.relationship.exists")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("node.relationship.types")).isTrue();

  }

  @Test
  void apocPrefixCompatibilityForNodeFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("apoc.node.degree")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("apoc.node.labels")).isTrue();
    assertThat(CypherFunctionRegistry.get("apoc.node.degree")).isSameAs(CypherFunctionRegistry.get("node.degree"));
  }

  // ===================== REL FUNCTION TESTS =====================

  @Test
  void functionRegistryHasRelFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("rel.id")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("rel.type")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("rel.startNode")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("rel.endNode")).isTrue();
  }

  @Test
  void apocPrefixCompatibilityForRelFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("apoc.rel.type")).isTrue();
    assertThat(CypherFunctionRegistry.get("apoc.rel.type")).isSameAs(CypherFunctionRegistry.get("rel.type"));
  }

  // ===================== PATH FUNCTION TESTS =====================

  @Test
  void functionRegistryHasPathFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("path.create")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("path.combine")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("path.slice")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("path.elements")).isTrue();

  }

  @Test
  void pathCreate() {
    // Issue #9913: the path walks the relationships from the start node; it used to hold the start node alone
    final TraversalPath chain = buildPath(2);
    final StatelessFunction fn = CypherFunctionRegistry.get("path.create");
    final TraversalPath result = (TraversalPath) fn.execute(new Object[] { chain.getStartVertex(), chain.getEdges() }, null);

    assertThat(result).isEqualTo(chain);
    assertThat(result.length()).isEqualTo(2);
    assertThat(names(result.getVertices())).containsExactly("n0", "n1", "n2");
  }

  @Test
  @SuppressWarnings("unchecked")
  void pathElements() {
    final StatelessFunction fn = CypherFunctionRegistry.get("path.elements");
    final List<Object> elements = (List<Object>) fn.execute(new Object[] { buildPath(1) }, null);

    assertThat(names(elements)).containsExactly("n0", "r0", "n1");
  }

  /**
   * Builds a chain of {@code relCount} relationships over {@code relCount + 1} nodes and returns it as the path a MATCH
   * pattern binds: node {@code i} is named {@code "n" + i} and relationship {@code i} {@code "r" + i}.
   */
  private TraversalPath buildPath(final int relCount) {
    database.getSchema().getOrCreateVertexType("PathNode");
    database.getSchema().getOrCreateEdgeType("PATH_REL");
    database.transaction(() -> {
      MutableVertex previous = database.newVertex("PathNode").set("name", "n0").save();
      for (int i = 1; i <= relCount; i++) {
        final MutableVertex next = database.newVertex("PathNode").set("name", "n" + i).save();
        previous.newEdge("PATH_REL", next, "name", "r" + (i - 1));
        previous = next;
      }
    });
    try (final ResultSet rs = database.query("opencypher",
        "MATCH p = (:PathNode {name: 'n0'})-[:PATH_REL*" + relCount + "]->() RETURN p")) {
      return rs.next().getProperty("p");
    }
  }

  private static List<String> names(final List<?> elements) {
    final List<String> names = new ArrayList<>(elements.size());
    for (final Object element : elements)
      names.add(((Document) element).getString("name"));
    return names;
  }

  @Test
  void pathSlice() {
    final StatelessFunction fn = CypherFunctionRegistry.get("path.slice");

    // Issue #12109: offset 1, length 1 (APOC's arguments, not an end index): one relationship, two nodes
    final TraversalPath sliced = (TraversalPath) fn.execute(new Object[] { buildPath(3), 1, 1 }, null);
    assertThat(sliced).isNotNull();
    assertThat(names(sliced.getEdges())).containsExactly("r1");
    assertThat(names(sliced.getVertices())).containsExactly("n1", "n2");
    assertThat(sliced.length()).isEqualTo(1);
  }

  @Test
  void pathSliceEmptyTailReturnsEmptyPath() {
    // Issue #4707: slicing exactly at the path end (from == relCount) must return an empty
    // (zero-relationship) path containing the boundary node, not null.
    final StatelessFunction fn = CypherFunctionRegistry.get("path.slice");

    final TraversalPath emptyTail = (TraversalPath) fn.execute(new Object[] { buildPath(3), 3 }, null);
    assertThat(emptyTail).isNotNull();
    assertThat(emptyTail.getEdges()).isEmpty();
    assertThat(names(emptyTail.getVertices())).containsExactly("n3");
    assertThat(emptyTail.length()).isEqualTo(0);
  }

  @Test
  void pathSliceEmptyRangeReturnsEmptyPath() {
    // Issue #4707: a zero-length slice must return a no-edge path, not null.
    final StatelessFunction fn = CypherFunctionRegistry.get("path.slice");

    final TraversalPath emptyRange = (TraversalPath) fn.execute(new Object[] { buildPath(3), 1, 0 }, null);
    assertThat(emptyRange).isNotNull();
    assertThat(emptyRange.getEdges()).isEmpty();
    assertThat(names(emptyRange.getVertices())).containsExactly("n1");
    assertThat(emptyRange.length()).isEqualTo(0);
  }

  // ===================== CREATE FUNCTION TESTS =====================

  @Test
  void functionRegistryHasCreateFunctions() {
    assertThat(CypherFunctionRegistry.hasFunction("create.uuid")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("create.uuidBase64")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("create.vNode")).isTrue();
    assertThat(CypherFunctionRegistry.hasFunction("create.vRelationship")).isTrue();
  }

  @Test
  void createUuid() {
    final StatelessFunction fn = CypherFunctionRegistry.get("create.uuid");
    final String uuid1 = (String) fn.execute(new Object[] {}, null);
    final String uuid2 = (String) fn.execute(new Object[] {}, null);

    assertThat(uuid1).isNotNull();
    assertThat(uuid2).isNotNull();
    assertThat(uuid1).isNotEqualTo(uuid2);
    // UUID format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
    assertThat(uuid1).matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
  }

  @Test
  void createUuidBase64() {
    final StatelessFunction fn = CypherFunctionRegistry.get("create.uuidBase64");
    final String uuid1 = (String) fn.execute(new Object[] {}, null);
    final String uuid2 = (String) fn.execute(new Object[] {}, null);

    assertThat(uuid1).isNotNull();
    assertThat(uuid2).isNotNull();
    assertThat(uuid1).isNotEqualTo(uuid2);
    // Base64 UUID should be 22 characters (128 bits / 6 bits per char = ~22)
    assertThat(uuid1).hasSize(22);
  }

  @Test
  void createVNode() {
    final StatelessFunction fn = CypherFunctionRegistry.get("create.vNode");
    // Issue #12109: a virtual node, not a map of _type/_id/_labels
    final VirtualVertex vNode = (VirtualVertex) fn.execute(
        new Object[] { List.of("Person", "Employee"), Map.of("name", "John", "age", 30) }, null);

    assertThat(vNode).isNotNull();
    assertThat(vNode.getLabels()).containsExactly("Employee", "Person");
    assertThat(vNode.get("name")).isEqualTo("John");
    assertThat(vNode.get("age")).isEqualTo(30);
    assertThat(vNode.getVirtualId()).isNegative();
  }

  @Test
  void createVRelationship() {
    final StatelessFunction fn = CypherFunctionRegistry.get("create.vRelationship");
    final VirtualVertex from = (VirtualVertex) CypherFunctionRegistry.get("create.vNode").execute(new Object[] { List.of("A") }, null);
    final VirtualVertex to = (VirtualVertex) CypherFunctionRegistry.get("create.vNode").execute(new Object[] { List.of("B") }, null);
    // Issue #12109: APOC's argument order (from, type, properties, to)
    final VirtualEdge vRel = (VirtualEdge) fn.execute(new Object[] { from, "KNOWS", Map.of("since", 2020), to }, null);

    assertThat(vRel).isNotNull();
    assertThat(vRel.getTypeName()).isEqualTo("KNOWS");
    assertThat(vRel.getOutVertex()).isSameAs(from);
    assertThat(vRel.getInVertex()).isSameAs(to);
    assertThat(vRel.get("since")).isEqualTo(2020);
  }

  // ===================== SPRINT 4: ALGORITHM PROCEDURE TESTS =====================

  @Test
  void procedureRegistryHasAlgorithmProcedures() {
    assertThat(CypherProcedureRegistry.hasProcedure("algo.dijkstra")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("algo.astar")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("algo.allsimplepaths")).isTrue();
  }

  @Test
  void apocPrefixCompatibilityForAlgorithmProcedures() {
    assertThat(CypherProcedureRegistry.hasProcedure("apoc.algo.dijkstra")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("apoc.algo.astar")).isTrue();
    assertThat(CypherProcedureRegistry.get("apoc.algo.dijkstra")).isSameAs(CypherProcedureRegistry.get("algo.dijkstra"));
  }

  @Test
  void algoDijkstraProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("algo.dijkstra");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("algo.dijkstra");
    assertThat(proc.getMinArgs()).isEqualTo(4);
    assertThat(proc.getMaxArgs()).isEqualTo(5);
    assertThat(proc.getYieldFields()).contains("path", "weight");
  }

  @Test
  void algoAStarProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("algo.astar");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("algo.astar");
    assertThat(proc.getMinArgs()).isEqualTo(4);
    assertThat(proc.getMaxArgs()).isEqualTo(6);
    assertThat(proc.getYieldFields()).contains("path", "weight");
  }

  @Test
  void algoAllSimplePathsProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("algo.allsimplepaths");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("algo.allsimplepaths");
    assertThat(proc.getMinArgs()).isEqualTo(4);
    assertThat(proc.getMaxArgs()).isEqualTo(5);
    assertThat(proc.getYieldFields()).contains("path");
  }

  // ===================== SPRINT 4: PATH EXPANSION PROCEDURE TESTS =====================

  @Test
  void procedureRegistryHasPathProcedures() {
    assertThat(CypherProcedureRegistry.hasProcedure("path.expand")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("path.expandconfig")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("path.subgraphnodes")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("path.subgraphall")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("path.spanningtree")).isTrue();
  }

  @Test
  void apocPrefixCompatibilityForPathProcedures() {
    assertThat(CypherProcedureRegistry.hasProcedure("apoc.path.expand")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("apoc.path.expandconfig")).isTrue();
    assertThat(CypherProcedureRegistry.get("apoc.path.expand")).isSameAs(CypherProcedureRegistry.get("path.expand"));
  }

  @Test
  void pathExpandProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("path.expand");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("path.expand");
    assertThat(proc.getMinArgs()).isEqualTo(5);
    assertThat(proc.getMaxArgs()).isEqualTo(5);
    assertThat(proc.getYieldFields()).contains("path");
  }

  @Test
  void pathExpandConfigProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("path.expandconfig");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("path.expandconfig");
    assertThat(proc.getMinArgs()).isEqualTo(2);
    assertThat(proc.getMaxArgs()).isEqualTo(2);
    assertThat(proc.getYieldFields()).contains("path");
  }

  @Test
  void pathSubgraphNodesProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("path.subgraphnodes");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("path.subgraphnodes");
    assertThat(proc.getMinArgs()).isEqualTo(1);
    assertThat(proc.getMaxArgs()).isEqualTo(2);
    assertThat(proc.getYieldFields()).contains("node");
  }

  @Test
  void pathSubgraphAllProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("path.subgraphall");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("path.subgraphall");
    assertThat(proc.getMinArgs()).isEqualTo(1);
    assertThat(proc.getMaxArgs()).isEqualTo(2);
    assertThat(proc.getYieldFields()).contains("nodes", "relationships");
  }

  @Test
  void pathSpanningTreeProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("path.spanningtree");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("path.spanningtree");
    assertThat(proc.getMinArgs()).isEqualTo(1);
    assertThat(proc.getMaxArgs()).isEqualTo(2);
    assertThat(proc.getYieldFields()).contains("path");
  }

  // ===================== SPRINT 4: META PROCEDURE TESTS =====================

  @Test
  void procedureRegistryHasMetaProcedures() {
    assertThat(CypherProcedureRegistry.hasProcedure("meta.graph")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("meta.schema")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("meta.stats")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("meta.nodetypeproperties")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("meta.reltypeproperties")).isTrue();
  }

  @Test
  void apocPrefixCompatibilityForMetaProcedures() {
    assertThat(CypherProcedureRegistry.hasProcedure("apoc.meta.graph")).isTrue();
    assertThat(CypherProcedureRegistry.hasProcedure("apoc.meta.schema")).isTrue();
    assertThat(CypherProcedureRegistry.get("apoc.meta.graph")).isSameAs(CypherProcedureRegistry.get("meta.graph"));
  }

  @Test
  void metaGraphProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("meta.graph");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("meta.graph");
    assertThat(proc.getMinArgs()).isEqualTo(0);
    // the optional APOC config map (issue #12109)
    assertThat(proc.getMaxArgs()).isEqualTo(1);
    assertThat(proc.getYieldFields()).contains("nodes", "relationships");
  }

  @Test
  void metaSchemaProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("meta.schema");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("meta.schema");
    assertThat(proc.getMinArgs()).isEqualTo(0);
    assertThat(proc.getMaxArgs()).isEqualTo(1);
    assertThat(proc.getYieldFields()).contains("value");
  }

  @Test
  void metaStatsProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("meta.stats");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("meta.stats");
    assertThat(proc.getMinArgs()).isEqualTo(0);
    assertThat(proc.getMaxArgs()).isEqualTo(0);
    assertThat(proc.getYieldFields()).contains("value", "nodeCount", "relCount", "labels", "relTypes", "stats");
  }

  @Test
  void metaNodeTypePropertiesProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("meta.nodetypeproperties");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("meta.nodetypeproperties");
    assertThat(proc.getMinArgs()).isEqualTo(0);
    assertThat(proc.getMaxArgs()).isEqualTo(1);
    assertThat(proc.getYieldFields()).contains("nodeType", "nodeLabels", "propertyName", "propertyTypes", "mandatory",
        "propertyObservations", "totalObservations");
  }

  @Test
  void metaRelTypePropertiesProcedureMetadata() {
    final CypherProcedure proc = CypherProcedureRegistry.get("meta.reltypeproperties");
    assertThat(proc).isNotNull();
    assertThat(proc.getName()).isEqualTo("meta.reltypeproperties");
    assertThat(proc.getMinArgs()).isEqualTo(0);
    assertThat(proc.getMaxArgs()).isEqualTo(1);
    assertThat(proc.getYieldFields()).contains("relType", "sourceNodeLabels", "targetNodeLabels", "propertyName",
        "propertyTypes", "mandatory", "propertyObservations", "totalObservations");
  }

  // ===================== FORMAT FUNCTION TESTS =====================

  @Test
  void formatTemporalWithoutPattern() {
    // format(temporal) without pattern should return ISO string (same as toString())
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("format");
    final var date = CypherDate.parse("2024-01-15");
    assertThat(fn.execute(new Object[] { date }, null)).isEqualTo("2024-01-15");
  }

  @Test
  void formatTemporalWithPattern() {
    // format(temporal, pattern) should format using the pattern
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("format");
    final var date = CypherDate.parse("2024-01-15");
    assertThat(fn.execute(new Object[] { date, "dd/MM/yyyy" }, null)).isEqualTo("15/01/2024");
  }

  @Test
  void formatLocalDateTimeWithPattern() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("format");
    final var ldt = CypherLocalDateTime.parse("2024-01-15T10:30:00");
    assertThat(fn.execute(new Object[] { ldt, "yyyy-MM-dd HH:mm" }, null)).isEqualTo("2024-01-15 10:30");
  }

  @Test
  void formatLocalTimeWithPattern() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("format");
    final var lt = CypherLocalTime.parse("10:30:45");
    assertThat(fn.execute(new Object[] { lt, "HH:mm" }, null)).isEqualTo("10:30");
  }

  @Test
  void formatDurationWithoutPattern() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("format");
    final var dur = CypherDuration.parse("P1Y2M3DT4H5M6S");
    assertThat(fn.execute(new Object[] { dur }, null)).isEqualTo("P1Y2M3DT4H5M6S");
  }

  @Test
  void formatNullReturnsNull() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("format");
    assertThat(fn.execute(new Object[] { null }, null)).isNull();
  }

  // ===================== VECTOR SIMILARITY FUNCTION TESTS =====================

  @Test
  void vectorSimilarityCosineIdenticalVectors() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("vector.similarity.cosine");
    final double sim = (Double) fn.execute(new Object[] { List.of(1.0, 2.0, 3.0), List.of(1.0, 2.0, 3.0) }, null);
    assertThat(sim).isCloseTo(1.0, within(0.001));
  }

  @Test
  void vectorSimilarityCosineOrthogonalVectors() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("vector.similarity.cosine");
    final double sim = (Double) fn.execute(new Object[] { List.of(1.0, 0.0), List.of(0.0, 1.0) }, null);
    // (1 + cos) / 2, as Neo4j answers (issue #14116)
    assertThat(sim).isCloseTo(0.5, within(0.001));
  }

  @Test
  void vectorSimilarityEuclideanIdenticalVectors() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("vector.similarity.euclidean");
    final double sim = (Double) fn.execute(new Object[] { List.of(1.0, 2.0, 3.0), List.of(1.0, 2.0, 3.0) }, null);
    // Identical vectors → distance=0, similarity = 1/(1+0) = 1.0
    assertThat(sim).isCloseTo(1.0, within(0.001));
  }

  @Test
  void vectorSimilarityEuclideanDifferentVectors() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("vector.similarity.euclidean");
    final double sim = (Double) fn.execute(new Object[] { List.of(0.0, 0.0), List.of(3.0, 4.0) }, null);
    // Distance = 5.0, Neo4j similarity = 1/(1+d^2) = 1/26 (#13450)
    assertThat(sim).isCloseTo(1.0 / 26.0, within(1e-9));
  }

  // ===================== POINT.WITHINBBOX FUNCTION TESTS =====================

  @Test
  void pointWithinBBoxInside() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("point.withinBBox");
    final var point = Map.of("x", 5.0, "y", 5.0);
    final var lowerLeft = Map.of("x", 0.0, "y", 0.0);
    final var upperRight = Map.of("x", 10.0, "y", 10.0);
    assertThat((Boolean) fn.execute(new Object[] { point, lowerLeft, upperRight }, null)).isTrue();
  }

  @Test
  void pointWithinBBoxOutside() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("point.withinBBox");
    final var point = Map.of("x", 15.0, "y", 5.0);
    final var lowerLeft = Map.of("x", 0.0, "y", 0.0);
    final var upperRight = Map.of("x", 10.0, "y", 10.0);
    assertThat((Boolean) fn.execute(new Object[] { point, lowerLeft, upperRight }, null)).isFalse();
  }

  @Test
  void pointWithinBBoxOnEdge() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("point.withinBBox");
    final var point = Map.of("x", 10.0, "y", 10.0);
    final var lowerLeft = Map.of("x", 0.0, "y", 0.0);
    final var upperRight = Map.of("x", 10.0, "y", 10.0);
    assertThat((Boolean) fn.execute(new Object[] { point, lowerLeft, upperRight }, null)).isTrue();
  }

  @Test
  void pointWithinBBoxWithLonLat() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("point.withinBBox");
    final var point = Map.of("longitude", 5.0, "latitude", 5.0);
    final var lowerLeft = Map.of("longitude", 0.0, "latitude", 0.0);
    final var upperRight = Map.of("longitude", 10.0, "latitude", 10.0);
    assertThat((Boolean) fn.execute(new Object[] { point, lowerLeft, upperRight }, null)).isTrue();
  }

  @Test
  void pointWithinBBoxCrossmeridianInside() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("point.withinBBox");
    final var point = Map.of("longitude", 180.0, "latitude", 55.66);
    final var lowerLeft = Map.of("longitude", 179.0, "latitude", 55.66);
    final var upperRight = Map.of("longitude", -179.0, "latitude", 55.70);
    assertThat((Boolean) fn.execute(new Object[] { point, lowerLeft, upperRight }, null)).isTrue();
  }

  @Test
  void pointWithinBBoxCrossmeridianOutside() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("point.withinBBox");
    final var point = Map.of("longitude", 0.0, "latitude", 55.67);
    final var lowerLeft = Map.of("longitude", 179.0, "latitude", 55.66);
    final var upperRight = Map.of("longitude", -179.0, "latitude", 55.70);
    assertThat((Boolean) fn.execute(new Object[] { point, lowerLeft, upperRight }, null)).isFalse();
  }

  @Test
  void pointWithinBBoxCrossmeridianLongitudeInsideLatitudeOutside() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("point.withinBBox");
    final var point = Map.of("longitude", 180.0, "latitude", 60.0);
    final var lowerLeft = Map.of("longitude", 179.0, "latitude", 55.66);
    final var upperRight = Map.of("longitude", -179.0, "latitude", 55.70);
    assertThat((Boolean) fn.execute(new Object[] { point, lowerLeft, upperRight }, null)).isFalse();
  }

  @Test
  void pointWithinBBoxCrossmeridianAtAntimeridian() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("point.withinBBox");
    final var lowerLeft = Map.of("longitude", 179.0, "latitude", 55.66);
    final var upperRight = Map.of("longitude", -179.0, "latitude", 55.70);
    assertThat((Boolean) fn.execute(new Object[] { Map.of("longitude", -180.0, "latitude", 55.68), lowerLeft, upperRight }, null)).isTrue();
    assertThat((Boolean) fn.execute(new Object[] { Map.of("longitude", 180.0, "latitude", 55.68), lowerLeft, upperRight }, null)).isTrue();
  }

  @Test
  void pointWithinBBoxMixedCoordinateSystemsReturnsNull() {
    final var factory = new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance());
    final var fn = factory.getFunctionExecutor("point.withinBBox");
    final var cartesian = Map.of("x", 5.0, "y", 5.0);
    final var geographic = Map.of("longitude", 5.0, "latitude", 5.0);
    final var cartesianBox = Map.of("x", 0.0, "y", 0.0);
    final var cartesianBoxUR = Map.of("x", 10.0, "y", 10.0);
    final var geographicBox = Map.of("longitude", 0.0, "latitude", 0.0);
    final var geographicBoxUR = Map.of("longitude", 10.0, "latitude", 10.0);
    assertThat(fn.execute(new Object[] { cartesian, geographicBox, geographicBoxUR }, null)).isNull();
    assertThat(fn.execute(new Object[] { geographic, cartesianBox, cartesianBoxUR }, null)).isNull();
    assertThat(fn.execute(new Object[] { cartesian, cartesianBox, geographicBoxUR }, null)).isNull();
  }

  // ===================== VECTOR / VECTOR_NORM / VECTOR_DISTANCE FUNCTION TESTS (Issue #3427) =====================

  @Test
  void vectorNormEuclidean() {
    // RETURN vector_norm(vector([1.0, 5.0, 3.0, 6.7], 4, FLOAT32), EUCLIDEAN) AS norm
    // Expected: sqrt(1^2 + 5^2 + 3^2 + 6.7^2) = sqrt(1 + 25 + 9 + 44.89) = sqrt(79.89) ≈ 8.938
    final Database database = new DatabaseFactory("./target/databases/testopencypher-vector-norm").create();
    try {
      database.transaction(() -> {
        final ResultSet result = database.query("opencypher",
            "RETURN vector_norm(vector([1.0, 5.0, 3.0, 6.7], 4, FLOAT32), EUCLIDEAN) AS norm");

        assertThat(result.hasNext()).isTrue();
        final Result r = result.next();
        final Number norm = r.getProperty("norm");
        assertThat(norm).isNotNull();
        assertThat(norm.doubleValue()).isCloseTo(8.938, within(0.01));
      });
    } finally {
      database.drop();
    }
  }

  @Test
  void vectorNormManhattan() {
    // RETURN vector_norm(vector([1.0, 5.0, 3.0, 6.7], 4, FLOAT32), MANHATTAN) AS norm
    // Expected: |1| + |5| + |3| + |6.7| = 15.7
    final Database database = new DatabaseFactory("./target/databases/testopencypher-vector-norm-manhattan").create();
    try {
      database.transaction(() -> {
        final ResultSet result = database.query("opencypher",
            "RETURN vector_norm(vector([1.0, 5.0, 3.0, 6.7], 4, FLOAT32), MANHATTAN) AS norm");

        assertThat(result.hasNext()).isTrue();
        final Result r = result.next();
        final Number norm = r.getProperty("norm");
        assertThat(norm).isNotNull();
        assertThat(norm.doubleValue()).isCloseTo(15.7, within(0.01));
      });
    } finally {
      database.drop();
    }
  }

  @Test
  void vectorDistanceEuclidean() {
    // RETURN vector_distance(vector([1.0, 5.0, 3.0, 6.7], 4, FLOAT32), vector([5.0, 2.5, 3.1, 9.0], 4, FLOAT32), EUCLIDEAN) AS distance
    // Expected: sqrt((5-1)^2 + (2.5-5)^2 + (3.1-3)^2 + (9-6.7)^2) = sqrt(16 + 6.25 + 0.01 + 5.29) = sqrt(27.55) ≈ 5.249
    final Database database = new DatabaseFactory("./target/databases/testopencypher-vector-distance").create();
    try {
      database.transaction(() -> {
        final ResultSet result = database.query("opencypher",
            "RETURN vector_distance(vector([1.0, 5.0, 3.0, 6.7], 4, FLOAT32), vector([5.0, 2.5, 3.1, 9.0], 4, FLOAT32), EUCLIDEAN) AS distance");

        assertThat(result.hasNext()).isTrue();
        final Result r = result.next();
        final Number distance = r.getProperty("distance");
        assertThat(distance).isNotNull();
        assertThat(distance.doubleValue()).isCloseTo(5.249, within(0.01));
      });
    } finally {
      database.drop();
    }
  }

  @Test
  void vectorFunctionReturnsFloatArray() {
    // RETURN vector([1.0, 2.0, 3.0], 3, FLOAT32) AS v
    final Database database = new DatabaseFactory("./target/databases/testopencypher-vector-create").create();
    try {
      database.transaction(() -> {
        final ResultSet result = database.query("opencypher",
            "RETURN vector([1.0, 2.0, 3.0], 3, FLOAT32) AS v");

        assertThat(result.hasNext()).isTrue();
        final Result r = result.next();
        final Object v = r.getProperty("v");
        assertThat(v).isNotNull();
        assertThat(v).isInstanceOf(float[].class);
        final float[] vec = (float[]) v;
        assertThat(vec).hasSize(3);
        assertThat(vec[0]).isCloseTo(1.0f, within(0.001f));
        assertThat(vec[1]).isCloseTo(2.0f, within(0.001f));
        assertThat(vec[2]).isCloseTo(3.0f, within(0.001f));
      });
    } finally {
      database.drop();
    }
  }

  @Test
  void vectorFunctionDimensionMismatchShouldThrow() {
    // Issue #3426: RETURN vector([1.0, 2.0], 5, FLOAT) should raise an error
    // because the array has 2 elements but the declared dimension is 5
    final Database database = new DatabaseFactory("./target/databases/testopencypher-vector-dim-mismatch").create();
    try {
      database.transaction(() -> {
        // Test with FLOAT
        assertThatThrownBy(() -> {
          final ResultSet rs = database.query("opencypher",
              "RETURN vector([1.0, 2.0], 5, FLOAT) AS v");
          while (rs.hasNext())
            rs.next();
        }).hasMessageContaining("dimension mismatch");

        // Test with FLOAT32
        assertThatThrownBy(() -> {
          final ResultSet rs = database.query("opencypher",
              "RETURN vector([1.0, 2.0], 5, FLOAT32) AS v");
          while (rs.hasNext())
            rs.next();
        }).hasMessageContaining("dimension mismatch");
      });
    } finally {
      database.drop();
    }
  }

  // ===== allReduce() tests =====

  @Test
  void allReduceEmptyList() {
    // allReduce on empty list should return true (vacuous truth)
    database.transaction(() -> {
      final ResultSet rs = database.query("opencypher",
          "RETURN allReduce(acc = 0, x IN [] | acc + x, acc < 10) as result");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat((boolean) row.getProperty("result")).isTrue();
      assertThat(rs.hasNext()).isFalse();
    });
  }

  @Test
  void allReducePredicateAlwaysTrue() {
    // All intermediate accumulated values satisfy the predicate
    database.transaction(() -> {
      final ResultSet rs = database.query("opencypher",
          "RETURN allReduce(acc = 0, x IN [1, 2, 3] | acc + x, acc < 100) as result");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat((boolean) row.getProperty("result")).isTrue();
      assertThat(rs.hasNext()).isFalse();
    });
  }

  @Test
  void allReducePredicateFails() {
    // Predicate fails at some step: 0+1=1<3, 1+2=3 NOT < 3 -> false
    database.transaction(() -> {
      final ResultSet rs = database.query("opencypher",
          "RETURN allReduce(acc = 0, x IN [1, 2, 3] | acc + x, acc < 3) as result");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat((boolean) row.getProperty("result")).isFalse();
      assertThat(rs.hasNext()).isFalse();
    });
  }

  @Test
  void issue4043_allReducePredicateOnIteratorVariable() {
    // Issue #4043: predicate referencing the iterator variable returned false even
    // when every element satisfied it. Neo4j returns true for all three queries below.
    database.transaction(() -> {
      ResultSet rs = database.query("opencypher",
          "RETURN allReduce(acc = 0, x IN [1, 2, 3] | acc + x, x > 0) AS result");
      assertThat(rs.hasNext()).isTrue();
      assertThat((boolean) rs.next().getProperty("result")).isTrue();

      rs = database.query("opencypher",
          "RETURN allReduce(acc = 0, x IN [1, 2, 3] | acc + x, x > 10) AS result");
      assertThat(rs.hasNext()).isTrue();
      assertThat((boolean) rs.next().getProperty("result")).isFalse();

      rs = database.query("opencypher",
          "RETURN allReduce(acc = 0, x IN [] | acc + x, x > 0) AS result");
      assertThat(rs.hasNext()).isTrue();
      assertThat((boolean) rs.next().getProperty("result")).isTrue();

      rs = database.query("opencypher",
          "RETURN allReduce(acc = 0, x IN [1, 2, 3] | acc + x, acc >= 0) AS result");
      assertThat(rs.hasNext()).isTrue();
      assertThat((boolean) rs.next().getProperty("result")).isTrue();
    });
  }

  @Test
  void mapFromListsPreservesKeyOrder() {
    // APOC-style map functions must return insertion-ordered maps so keys(),
    // values() and JSON serialization are deterministic (issue #4557)
    final StatelessFunction fn = CypherFunctionRegistry.get("map.fromLists");
    final List<Object> keys = List.of("zeta", "year", "x1", "world", "v0", "uber", "tango", "sierra", "romeo", "quebec");
    final List<Object> values = List.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(new Object[] { keys, values }, null);
    assertThat(result.keySet()).containsExactly("zeta", "year", "x1", "world", "v0", "uber", "tango", "sierra", "romeo", "quebec");
  }

  @Test
  void mapFromPairsPreservesKeyOrder() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.fromPairs");
    final List<Object> pairs = List.of(List.of("zeta", 0), List.of("year", 1), List.of("x1", 2), List.of("world", 3),
        List.of("v0", 4), List.of("uber", 5), List.of("tango", 6), List.of("sierra", 7), List.of("romeo", 8),
        List.of("quebec", 9));
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(new Object[] { pairs }, null);
    assertThat(result.keySet()).containsExactly("zeta", "year", "x1", "world", "v0", "uber", "tango", "sierra", "romeo", "quebec");
  }

  @Test
  void mapMergePreservesKeyOrder() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.merge");
    final Map<String, Object> first = new LinkedHashMap<>();
    first.put("zeta", 0);
    first.put("year", 1);
    first.put("x1", 2);
    first.put("world", 3);
    first.put("v0", 4);
    final Map<String, Object> second = new LinkedHashMap<>();
    second.put("uber", 5);
    second.put("tango", 6);
    second.put("sierra", 7);
    second.put("romeo", 8);
    second.put("quebec", 9);
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(new Object[] { first, second }, null);
    assertThat(result.keySet()).containsExactly("zeta", "year", "x1", "world", "v0", "uber", "tango", "sierra", "romeo", "quebec");
  }

  @Test
  void mapSetKeyPreservesKeyOrder() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.setKey");
    final Map<String, Object> map = new LinkedHashMap<>();
    map.put("zeta", 0);
    map.put("year", 1);
    map.put("x1", 2);
    map.put("world", 3);
    map.put("v0", 4);
    map.put("uber", 5);
    map.put("tango", 6);
    map.put("sierra", 7);
    map.put("romeo", 8);
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(new Object[] { map, "quebec", 9 }, null);
    assertThat(result.keySet()).containsExactly("zeta", "year", "x1", "world", "v0", "uber", "tango", "sierra", "romeo", "quebec");
  }

  @Test
  void mapRemoveKeyPreservesKeyOrder() {
    final StatelessFunction fn = CypherFunctionRegistry.get("map.removeKey");
    final Map<String, Object> map = new LinkedHashMap<>();
    map.put("zeta", 0);
    map.put("year", 1);
    map.put("x1", 2);
    map.put("world", 3);
    map.put("v0", 4);
    map.put("uber", 5);
    map.put("tango", 6);
    map.put("sierra", 7);
    map.put("romeo", 8);
    map.put("quebec", 9);
    @SuppressWarnings("unchecked")
    final Map<String, Object> result = (Map<String, Object>) fn.execute(new Object[] { map, "world" }, null);
    assertThat(result.keySet()).containsExactly("zeta", "year", "x1", "v0", "uber", "tango", "sierra", "romeo", "quebec");
  }

  // Note: Integration tests for Cypher queries with built-in functions
  // should be placed in a test class that has access to the Cypher query engine.
  // The tests above verify the function implementations directly.
}
