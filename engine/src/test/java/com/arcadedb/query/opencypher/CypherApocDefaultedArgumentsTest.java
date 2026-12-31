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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code apoc.*} functions and procedures accept every argument count APOC 5.26 accepts, with APOC's defaults for the omitted ones.
 */
class CypherApocDefaultedArgumentsTest {

  /**
   * Issue #12105: text.lpad/rpad without the pad, text.indexOf with {@code to}, map.removeKey/removeKeys with a config,
   * map.submap with default values and {@code fail}, number.format with a language and path.create without relationships
   * were refused with "expects N arguments". Every expected value is the answer of Neo4j 5.26 with APOC 5.26.33.
   */
  @Nested
  class Issue12105ApocDefaultedArguments extends TestHelper {

    @Test
    void lpadAndRpadPadWithASpaceByDefault() {
      assertThat(value("RETURN apoc.text.lpad('123', 5) AS r")).isEqualTo("  123");
      assertThat(value("RETURN apoc.text.rpad('123', 5) AS r")).isEqualTo("123  ");
    }

    @Test
    void lpadAndRpadAnswerTheTextUnchangedForANegativeLength() {
      assertThat(value("RETURN apoc.text.lpad('123', -1) AS r")).isEqualTo("123");
      assertThat(value("RETURN apoc.text.rpad('123', -3, 'x') AS r")).isEqualTo("123");
    }

    @Test
    void indexOfToBoundsTheSearch() {
      assertThat(value("RETURN apoc.text.indexOf('hello', 'l', 0, 2) AS r")).isEqualTo(-1L);
      assertThat(value("RETURN apoc.text.indexOf('hello', 'l', 0, 3) AS r")).isEqualTo(2L);
      assertThat(value("RETURN apoc.text.indexOf('hello', 'lo', 0, 4) AS r")).isEqualTo(-1L);
      assertThat(value("RETURN apoc.text.indexOf('hello', 'lo', 0, 5) AS r")).isEqualTo(3L);
      assertThat(value("RETURN apoc.text.indexOf('hello', '', 2, 3) AS r")).isEqualTo(2L);
    }

    @Test
    void indexOfToOfMinusOneOrPastTheEndSearchesTheWholeText() {
      assertThat(value("RETURN apoc.text.indexOf('hello', 'l', 3, -1) AS r")).isEqualTo(3L);
      assertThat(value("RETURN apoc.text.indexOf('hello', 'l', 0, 99) AS r")).isEqualTo(2L);
      assertThat(value("RETURN apoc.text.indexOf('hello', '', 5) AS r")).isEqualTo(5L);
    }

    @Test
    void indexOfToAtOrBeforeFromFindsNothing() {
      assertThat(value("RETURN apoc.text.indexOf('hello', 'l', 3, 2) AS r")).isEqualTo(-1L);
      assertThat(value("RETURN apoc.text.indexOf('hello', '', 2, 2) AS r")).isEqualTo(-1L);
      assertThat(value("RETURN apoc.text.indexOf('hello', '', 0, 0) AS r")).isEqualTo(-1L);
      assertThat(value("RETURN apoc.text.indexOf('hello', '', 5, 5) AS r")).isEqualTo(-1L);
      assertThat(value("RETURN apoc.text.indexOf('hello', 'l', 0, -5) AS r")).isEqualTo(-1L);
    }

    @Test
    void removeKeyAndRemoveKeysTakeAConfig() {
      assertThat(value("RETURN apoc.map.removeKey({a:1, b:2}, 'a', {}) AS r")).isEqualTo(map("b", 2L));
      assertThat(value("RETURN apoc.map.removeKeys({a:1, b:2}, ['a'], {recursive:true}) AS r")).isEqualTo(map("b", 2L));
      assertThat(value("RETURN apoc.map.removeKeys({a:{}}, ['x'], {recursive:false}) AS r")).isEqualTo(map("a", map()));
      assertThat(value("RETURN apoc.map.removeKeys({a:{x:1, y:2}}, ['x'], null) AS r")).isEqualTo(
          map("a", map("x", 1L, "y", 2L)));
    }

    @Test
    void removeKeysRecursiveCleansNestedMapsAndTheMapsOfAList() {
      assertThat(value("RETURN apoc.map.removeKeys({a:{x:1, y:2, z:{x:2}}, x:3, c:[[{x:1}]]}, ['x'], {recursive:true}) AS r"))
          .isEqualTo(map("a", map("y", 2L), "c", List.of(List.of(map("x", 1L)))));
      assertThat(value("RETURN apoc.map.removeKeys({a:[{x:1, y:2}, {x:1}, 5], b:1}, ['x'], {recursive:true}) AS r")).isEqualTo(
          map("a", List.of(map("y", 2L), 5L), "b", 1L));
      assertThat(value("RETURN apoc.map.removeKeys({a:[], b:{}, c:[1, 2]}, ['x'], {recursive:true}) AS r")).isEqualTo(
          map("c", List.of(1L, 2L)));
      assertThat(value("RETURN apoc.map.removeKeys({a:{b:{x:1}}, x:1}, ['x'], {recursive:true}) AS r")).isEqualTo(map());
    }

    /**
     * A list that reaches the engine as an array (a parameter, or an ARRAY_OF_* property) is the same LIST to the
     * recursive removal as to every other list function (issue #11582): its maps are cleaned and it is dropped once empty.
     */
    @Test
    void removeKeysRecursiveReadsAnArrayAsAList() {
      final String query = "RETURN apoc.map.removeKeys({a: $l, b: 1}, ['x'], {recursive:true}) AS r";
      assertThat(value(query, Map.of("l", new Object[] { map("x", 1L, "y", 2L), map("x", 1L), 5L }))).isEqualTo(
          map("a", List.of(map("y", 2L), 5L), "b", 1L));
      assertThat(value(query, Map.of("l", new Object[] { map("x", 1L) }))).isEqualTo(map("b", 1L));
      assertThat(value(query, Map.of("l", new Object[0]))).isEqualTo(map("b", 1L));
      assertThat(value(query, Map.of("l", new long[0]))).isEqualTo(map("b", 1L));
      // An array holding no map is left as it is
      final Object kept = ((Map<?, ?>) value(query, Map.of("l", new long[] { 1L, 2L }))).get("a");
      assertThat(CypherFunctionHelper.asListOrNull(kept)).containsExactly(1L, 2L);
      // Without recursive nothing below the top level is touched
      assertThat(value("RETURN apoc.map.removeKeys({a: $l, b: 1}, ['x']) AS r", Map.of("l", new Object[0]))).asInstanceOf(
          InstanceOfAssertFactories.MAP).containsOnlyKeys("a", "b");
    }

    @Test
    void removeKeysReadsRecursiveAsAPOCReadsAFlag() {
      final Map<String, Object> removed = map("a", map("y", 2L));
      final Map<String, Object> kept = map("a", map("x", 1L, "y", 2L));
      assertThat(value("RETURN apoc.map.removeKeys({a:{x:1, y:2}}, ['x'], {recursive:'true'}) AS r")).isEqualTo(removed);
      assertThat(value("RETURN apoc.map.removeKeys({a:{x:1, y:2}}, ['x'], {recursive:1}) AS r")).isEqualTo(removed);
      assertThat(value("RETURN apoc.map.removeKeys({a:{x:1, y:2}}, ['x'], {recursive:[]}) AS r")).isEqualTo(removed);
      assertThat(value("RETURN apoc.map.removeKeys({a:{x:1, y:2}}, ['x'], {recursive:'NO'}) AS r")).isEqualTo(kept);
      assertThat(value("RETURN apoc.map.removeKeys({a:{x:1, y:2}}, ['x'], {recursive:'0'}) AS r")).isEqualTo(kept);
      assertThat(value("RETURN apoc.map.removeKeys({a:{x:1, y:2}}, ['x'], {recursive:0.5}) AS r")).isEqualTo(kept);
      assertThat(value("RETURN apoc.map.removeKeys({a:{x:1, y:2}}, ['x'], {recursive:null}) AS r")).isEqualTo(kept);
    }

    @Test
    void removeKeyRecursesOnlyWhenTheTopLevelHoldsTheKey() {
      assertThat(value("RETURN apoc.map.removeKey({a:{x:1, y:2}, x:3}, 'x', {recursive:true}) AS r")).isEqualTo(
          map("a", map("y", 2L)));
      assertThat(value("RETURN apoc.map.removeKey({a:{x:1, y:2}}, 'x', {recursive:true}) AS r")).isEqualTo(
          map("a", map("x", 1L, "y", 2L)));
    }

    @Test
    void submapTakesDefaultValuesByPosition() {
      assertThat(value("RETURN apoc.map.submap({a:1}, ['a','z'], [0], false) AS r")).isEqualTo(map("a", 1L, "z", null));
      assertThat(value("RETURN apoc.map.submap({a:1}, ['z','a'], [7, 8]) AS r")).isEqualTo(map("z", 7L, "a", 1L));
      assertThat(value("RETURN apoc.map.submap({a:1}, ['z','a','q'], [7], false) AS r")).isEqualTo(
          map("z", 7L, "a", 1L, "q", null));
      assertThat(value("RETURN apoc.map.submap({a:1}, ['a','z'], null, false) AS r")).isEqualTo(map("a", 1L, "z", null));
      assertThat(value("RETURN apoc.map.submap({a:null}, ['a'], [5], false) AS r")).isEqualTo(map("a", null));
      assertThat(value("RETURN apoc.map.submap({a:1, b:2}, ['b','a']) AS r")).isEqualTo(map("b", 2L, "a", 1L));
    }

    @Test
    void submapFailsByDefaultOnAKeyWithoutValue() {
      assertThatThrownBy(() -> value("RETURN apoc.map.submap({a:1}, ['a','z']) AS r")).hasStackTraceContaining(
          "key 'z' is not one of the map's keys");
      assertThatThrownBy(() -> value("RETURN apoc.map.submap({a:1}, ['a','z'], [0]) AS r")).hasStackTraceContaining(
          "key 'z' is not one of the map's keys");
      // A null default is no default, as in APOC: the missing key still fails, and with fail = false maps to null
      assertThatThrownBy(() -> value("RETURN apoc.map.submap({}, ['x'], [null]) AS r")).hasStackTraceContaining(
          "key 'x' is not one of the map's keys");
      assertThatThrownBy(() -> value("RETURN apoc.map.submap({a:1}, ['a','x'], [5, null], true) AS r")).hasStackTraceContaining(
          "key 'x' is not one of the map's keys");
      assertThat(value("RETURN apoc.map.submap({}, ['x'], [null], false) AS r")).isEqualTo(map("x", null));
    }

    @Test
    void submapOfANullMapOrNullKeysIsNull() {
      assertThat(value("RETURN apoc.map.submap(null, ['a']) AS r")).isNull();
      assertThat(value("RETURN apoc.map.submap(null, ['a'], [1, 2, 3], true) AS r")).isNull();
      assertThat(value("RETURN apoc.map.submap({a:1}, null) AS r")).isNull();
      assertThat(value("RETURN apoc.map.submap({}, null) AS r")).isNull();
    }

    @Test
    void numberFormatTakesABareLanguageCode() {
      assertThat(value("RETURN apoc.number.format(1234.5, '#,##0.00', 'de') AS r")).isEqualTo("1.234,50");
      assertThat(value("RETURN apoc.number.format(1234.5, '', 'de') AS r")).isEqualTo("1.234,5");
      assertThat(value("RETURN apoc.number.format(1234, '', 'de') AS r")).isEqualTo("1.234");
      assertThat(value("RETURN apoc.number.format(1234.5, '#,##0.00', 'it') AS r")).isEqualTo("1.234,50");
      assertThat(value("RETURN apoc.number.format(1234.5, '#,##0.00', 'en') AS r")).isEqualTo("1,234.50");
      assertThat(value("RETURN apoc.number.format(1234.5, '#,##0.00', '') AS r")).isEqualTo("1,234.50");
      assertThat(value("RETURN apoc.number.format(1234.5, '#,##0.00', null) AS r")).isEqualTo("1,234.50");
    }

    @Test
    void numberFormatAnswersNullForAnythingButABareLanguageCode() {
      assertThat(value("RETURN apoc.number.format(1234.5, '#,##0.00', 'de-DE') AS r")).isNull();
      assertThat(value("RETURN apoc.number.format(1234.5, '#,##0.00', 'de_DE') AS r")).isNull();
      assertThat(value("RETURN apoc.number.format(1234.5, '#,##0.00', 'DE') AS r")).isNull();
      assertThat(value("RETURN apoc.number.format(1234.5, '#,##0.00', 'xx') AS r")).isNull();
    }

    @Test
    void pathCreateWithoutRelationshipsIsTheStartNode() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P12105 {uid: 1})-[:R]->(:P12105 {uid: 2})"));
      final Result row = row("MATCH (a:P12105 {uid: 1}) WITH apoc.path.create(a) AS p "
          + "RETURN length(p) AS len, [n IN nodes(p) | n.uid] AS uids");
      assertThat(row.<Number>getProperty("len").longValue()).isEqualTo(0L);
      assertThat(row.<List<Number>>getProperty("uids")).extracting(Number::longValue).containsExactly(1L);
      assertThat(value("RETURN apoc.path.create(null) AS r")).isNull();
    }

    private Object value(final String query) {
      return row(query).getProperty("r");
    }

    private Result row(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next();
      }
    }

    private Object value(final String query, final Map<String, Object> parameters) {
      try (final ResultSet rs = database.query("opencypher", query, parameters)) {
        return rs.next().getProperty("r");
      }
    }

    private static Map<String, Object> map(final Object... keysAndValues) {
      final Map<String, Object> map = new LinkedHashMap<>();
      for (int i = 0; i < keysAndValues.length; i += 2)
        map.put((String) keysAndValues[i], keysAndValues[i + 1]);
      return map;
    }
  }

  /**
   * Regression test for GitHub issue #8102, the same defect #7427 fixed on the {@code refactor.*} pair: ArcadeDB
   * declared a trailing argument mandatory that APOC declares with a default, so a call APOC accepts was rejected
   * with {@code CommandSemanticException}.
   * <p>
   * Two procedures were affected, and the argument that is actually optional differs between them - each is the
   * one APOC's own declaration gives a {@code defaultValue}:
   * <ul>
   *   <li>{@code apoc.merge.node(labels :: LIST<STRING>, identProps :: MAP, onCreateProps = {} :: MAP,
   *       onMatchProps = {} :: MAP)} - so {@code merge.node} has to accept two arguments. (ArcadeDB implements the
   *       first three; {@code onMatchProps} is issue #8117 and is out of scope here.)</li>
   *   <li>{@code apoc.do.when(condition :: BOOLEAN, ifQuery :: STRING, elseQuery :: STRING, params = {} :: MAP)} -
   *       so {@code do.when} has to accept three. {@code elseQuery} carries no default in APOC, which is why the
   *       two-argument call stays an error here, as {@code DoWhenTest.wrongArgumentCountThrows} already asserts.</li>
   * </ul>
   * The 3-argument {@code do.when} call also drives {@code DoWhen.isWriteProcedure(Object[])}, the parse-time
   * write-classification path of issue #6094, with a literal-argument array shorter than {@code getMaxArgs()}.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ApocOptionalTrailingArguments {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/cypher-apoc-optional-trailing-args-8102").create();
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // ---------------------------------------------------------------------------------------------------------
    // merge.node - onCreateProps omitted
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #8102
    /** The call from the issue: APOC's own documentation example is this shape, {@code apoc.merge.node($labels, $identityProperties)}. */
    @Test
    void mergeNodeAcceptsTheCallWithoutOnCreateProps() {
      try (final ResultSet rs = database.command("opencypher",
          "CALL apoc.merge.node(['Person'], {name:'John'}) YIELD node RETURN node.name AS name")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<String>getProperty("name")).isEqualTo("John");
      }

      assertThat(countOfPersons()).isEqualTo(1);
    }

    // Regression: #8102
    /** Omitting the argument must mean the empty map, not "skip the match": a second call merges onto the first node. */
    @Test
    void mergeNodeWithoutOnCreatePropsStillMergesOntoTheExistingNode() {
      mergeJohnWithoutCreateProps();
      mergeJohnWithoutCreateProps();

      assertThat(countOfPersons()).isEqualTo(1);
    }

    // Regression: #8102
    /** The three-argument form is unchanged - the defaulted slot is additive. */
    @Test
    void mergeNodeStillAcceptsOnCreateProps() {
      try (final ResultSet rs = database.command("opencypher",
          "CALL apoc.merge.node(['Person'], {name:'John'}, {age:30}) YIELD node RETURN node.age AS age")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("age").intValue()).isEqualTo(30);
      }
    }

    // Regression: #8102
    /**
     * The arity gate moved, it did not disappear: one argument is still too few and five still too many. The upper
     * bound is four because {@code onMatchProps} landed on main with issue #8117 while this branch was open - both
     * trailing maps are now optional, so every count from two to four is legal and nothing outside that is.
     */
    @Test
    void mergeNodeStillRejectsAnArgumentCountOutsideItsNewBounds() {
      assertThatThrownBy(() -> database.command("opencypher",
          "CALL apoc.merge.node(['Person']) YIELD node RETURN node").hasNext())
          .isInstanceOf(CommandSemanticException.class);

      assertThatThrownBy(() -> database.command("opencypher",
          "CALL apoc.merge.node(['Person'], {name:'John'}, {age:30}, {seen:1}, {extra:2}) YIELD node RETURN node").hasNext())
          .isInstanceOf(CommandSemanticException.class);
    }

    // Regression: #8102
    /**
     * The absent-argument helper now supplies BOTH trailing maps, so a three-argument call must still leave an
     * existing node untouched: {@code onMatchProps} defaulting to the empty map is a no-op, not a null dereference.
     */
    @Test
    void mergeNodeWithoutOnMatchPropsLeavesTheExistingNodeUntouched() {
      mergeJohnWithoutCreateProps();

      try (final ResultSet rs = database.command("opencypher",
          "CALL apoc.merge.node(['Person'], {name:'John'}, {age:30}) YIELD node RETURN node.name AS name, node.age AS age")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(row.<String>getProperty("name")).isEqualTo("John");
        assertThat(row.<Object>getProperty("age")).isNull();
      }

      assertThat(countOfPersons()).isEqualTo(1L);
    }

    // Regression: #8102
    /**
     * The shortened call is still classified as a write. {@code Database.query()}'s idempotency gate and the HA
     * forward-to-leader decision both read this (issue #6094), so a call shape that became legal must not have
     * become invisible to them.
     */
    @Test
    void theShortenedMergeNodeCallIsStillClassifiedAsAWrite() {
      assertThat(isIdempotent("CALL apoc.merge.node(['Person'], {name:'John'}) YIELD node RETURN node")).isFalse();
    }

    // ---------------------------------------------------------------------------------------------------------
    // do.when - params omitted
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #8102
    /** APOC defaults {@code params} to the empty map, so a sub-query that binds nothing needs no fourth argument. */
    @Test
    void doWhenAcceptsTheCallWithoutParams() {
      try (final ResultSet rs = database.command("opencypher",
          "CALL apoc.do.when(true, 'RETURN 1 AS x', '') YIELD value RETURN value.x AS x")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("x").intValue()).isEqualTo(1);
      }
    }

    // Regression: #8102
    /** The else branch of a three-argument call behaves exactly as it does with an explicit empty params map. */
    @Test
    void doWhenWithoutParamsRunsTheElseBranch() {
      try (final ResultSet rs = database.command("opencypher",
          "CALL apoc.do.when(false, 'RETURN 1 AS x', 'RETURN 2 AS x') YIELD value RETURN value.x AS x")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("x").intValue()).isEqualTo(2);
      }
    }

    // Regression: #8102
    /** A blank else branch on a false condition yields zero rows, with or without the params argument. */
    @Test
    void doWhenWithoutParamsAndABlankElseBranchYieldsNoRows() {
      try (final ResultSet rs = database.command("opencypher",
          "CALL apoc.do.when(false, 'RETURN 1 AS x', '') YIELD value RETURN value.x AS x")) {
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #8102
    /** The four-argument form is unchanged. */
    @Test
    void doWhenStillAcceptsParams() {
      try (final ResultSet rs = database.command("opencypher",
          "CALL apoc.do.when(true, 'RETURN $n AS x', '', {n: 7}) YIELD value RETURN value.x AS x")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("x").intValue()).isEqualTo(7);
      }
    }

    // Regression: #8102
    /**
     * Two arguments stay an error. APOC declares {@code elseQuery :: STRING} with no default - only {@code params}
     * carries one - so the two-argument call is rejected by APOC too, and lowering the bound further would make
     * ArcadeDB accept a query Neo4j does not.
     */
    @Test
    void doWhenStillRejectsAnArgumentCountOutsideItsNewBounds() {
      assertThatThrownBy(() -> database.command("opencypher",
          "CALL apoc.do.when(true, 'RETURN 1 AS x') YIELD value RETURN value").hasNext())
          .isInstanceOf(CommandSemanticException.class);

      assertThatThrownBy(() -> database.command("opencypher",
          "CALL apoc.do.when(true, 'RETURN 1 AS x', '', {}, {}) YIELD value RETURN value").hasNext())
          .isInstanceOf(CommandSemanticException.class);
    }

    // ---------------------------------------------------------------------------------------------------------
    // do.when write classification on a call shorter than getMaxArgs()
    // ---------------------------------------------------------------------------------------------------------

    // Regression: #8102
    /**
     * {@code SimpleCypherStatement} hands {@code DoWhen.isWriteProcedure(Object[])} one entry per argument
     * <em>written at the call site</em>, so a three-argument call produces a length-3 array where the method used
     * to be able to assume four. The classification still has to weigh both branches - and reach them without
     * running off the end of the array.
     */
    @Test
    void aThreeArgumentDoWhenWithAWritingBranchIsClassifiedAsAWrite() {
      assertThat(isIdempotent("CALL apoc.do.when(true, 'CREATE (n:Person) RETURN n', '') YIELD value RETURN value"))
          .isFalse();
      assertThat(isIdempotent("CALL apoc.do.when(true, 'RETURN 1 AS x', 'CREATE (n:Person) RETURN n') YIELD value RETURN value"))
          .isFalse();
    }

    // Regression: #8102
    /** ...and a three-argument call whose two branches both only read is narrowed to read-only, as the four-argument one is. */
    @Test
    void aThreeArgumentDoWhenWithTwoReadingBranchesIsClassifiedAsReadOnly() {
      assertThat(isIdempotent("CALL apoc.do.when(true, 'RETURN 1 AS x', 'RETURN 2 AS x') YIELD value RETURN value"))
          .isTrue();
    }

    // Regression: #8102
    /** A write in a three-argument call really does persist, so the classification above is not academic. */
    @Test
    void aThreeArgumentDoWhenRunsItsWritingBranch() {
      try (final ResultSet rs = database.command("opencypher",
          "CALL apoc.do.when(true, \"CREATE (n:Person {name: 'Bob'}) RETURN n\", '') YIELD value RETURN value")) {
        assertThat(rs.hasNext()).isTrue();
        rs.next();
      }

      try (final ResultSet rs = database.query("opencypher", "MATCH (p:Person {name: 'Bob'}) RETURN p")) {
        assertThat(rs.hasNext()).isTrue();
      }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------------------

    private void mergeJohnWithoutCreateProps() {
      try (final ResultSet rs = database.command("opencypher",
          "CALL apoc.merge.node(['Person'], {name:'John'}) YIELD node RETURN node")) {
        assertThat(rs.hasNext()).isTrue();
        rs.next();
      }
    }

    private long countOfPersons() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (p:Person) RETURN count(p) AS total")) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        return ((Number) row.getProperty("total")).longValue();
      }
    }

    private boolean isIdempotent(final String query) {
      return database.getQueryEngine("opencypher").analyze(query).isIdempotent();
    }
  }
}
