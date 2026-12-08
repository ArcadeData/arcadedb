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
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the CALL clause: {@code YIELD *} over a function-backed call, the importing WITH of a {@code CALL { }}
 * subquery, names a subquery RETURN may not export, an identity subquery that must not change the rows, and the rows a void
 * CALL leaves alone.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherCallClauseRegressionTest {
  /**
   * Issue #12124: {@code CALL <SQL function used as a procedure>(...) YIELD * RETURN *} was refused at parse time with
   * {@code NoVariablesInScope}, because a function-backed call declares no output columns before it runs. Its columns are
   * known only from the rows it answers, so {@code YIELD *} must bind them at run time, as the same call without a YIELD does.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CallFunctionYieldAll extends TestHelper {

    @Override
    public void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE VERTEX TYPE D");
        database.command("sql", "CREATE PROPERTY D.e ARRAY_OF_FLOATS");
        database.command("sql", "CREATE INDEX ON D (e) LSM_VECTOR METADATA {dimensions: 3, similarity: 'COSINE'}");
        database.command("sql", "INSERT INTO D SET name = 'a', e = [1.0, 0.0, 0.0]");
        database.command("sql", "INSERT INTO D SET name = 'b', e = [0.0, 1.0, 0.0]");
      });
    }

    // Regression: #12124
    @Test
    void yieldAllReturnAllOfAFunctionBackedCallReturnsItsColumns() {
      final List<Result> rows = rows("CALL vector.neighbors('D[e]', [1.0, 0.1, 0.0], 2) YIELD * RETURN *");
      assertThat(rows).hasSize(2);
      assertThat((String) rows.getFirst().getProperty("name")).isEqualTo("a");
      assertThat(rows.getFirst().getPropertyNames()).contains("name", "distance");
      assertThat((Object) rows.getFirst().getProperty("distance")).isNotNull();
    }

    // Regression: #12124
    @Test
    void yieldAllAnswersTheSameColumnsAsNoYield() {
      final List<Result> withoutYield = rows("CALL vector.neighbors('D[e]', [1.0, 0.1, 0.0], 2)");
      final List<Result> yieldAll = rows("CALL vector.neighbors('D[e]', [1.0, 0.1, 0.0], 2) YIELD * RETURN *");
      assertThat(yieldAll).hasSize(withoutYield.size());
      for (int i = 0; i < yieldAll.size(); i++) {
        assertThat(yieldAll.get(i).getPropertyNames()).containsExactlyInAnyOrderElementsOf(withoutYield.get(i).getPropertyNames());
        assertThat((Object) yieldAll.get(i).getProperty("name")).isEqualTo(withoutYield.get(i).getProperty("name"));
      }
    }

    // Regression: #12124
    @Test
    void yieldAllThenANamedColumn() {
      final List<Result> rows = rows("CALL vector.neighbors('D[e]', [1.0, 0.1, 0.0], 2) YIELD * RETURN name, distance ORDER BY distance");
      assertThat(rows).hasSize(2);
      assertThat((String) rows.getFirst().getProperty("name")).isEqualTo("a");
      assertThat((String) rows.get(1).getProperty("name")).isEqualTo("b");
    }

    // Regression: #12124
    @Test
    void yieldAllThroughWithStar() {
      final List<Result> rows = rows("CALL vector.neighbors('D[e]', [1.0, 0.1, 0.0], 2) YIELD * WITH * WHERE name = 'b' RETURN *");
      assertThat(rows).hasSize(1);
      assertThat((String) rows.getFirst().getProperty("name")).isEqualTo("b");
    }

    // Regression: #12124
    @Test
    void procedureYieldAllStillWorks() {
      final List<Result> rows = rows("CALL db.index.vector.queryNodes('D[e]', 2, [1.0, 0.1, 0.0]) YIELD * RETURN *");
      assertThat(rows).hasSize(2);
      assertThat(rows.getFirst().getPropertyNames()).containsExactlyInAnyOrder("node", "score");
    }

    // Regression: #12124
    @Test
    void aDefinedFunctionYieldsItsColumnsToo() {
      database.command("sql", "DEFINE FUNCTION math.double \"SELECT :x * 2\" PARAMETERS [x] LANGUAGE sql");
      try (final ResultSet rs = database.command("opencypher", "CALL math.double(4) YIELD * RETURN *")) {
        assertThat(rs.next().<Number>getProperty("value").intValue()).isEqualTo(8);
        assertThat(rs.hasNext()).isFalse();
      }
      try (final ResultSet rs = database.command("opencypher", "CALL math.double(4) YIELD * RETURN value * 10 AS v")) {
        assertThat(rs.next().<Number>getProperty("v").intValue()).isEqualTo(80);
      }
    }

    // Regression: #12124
    @Test
    void aColumnNoRowCarriesReadsAsNull() {
      final List<Result> rows = rows("CALL vector.neighbors('D[e]', [1.0, 0.1, 0.0], 2) YIELD * RETURN name, missing");
      assertThat(rows).hasSize(2);
      assertThat((Object) rows.getFirst().getProperty("missing")).isNull();
    }

    // Regression: #12124
    @Test
    void aProjectionAfterYieldAllClosesTheScopeAgain() {
      assertThatThrownBy(() -> rows("CALL vector.neighbors('D[e]', [1.0, 0.1, 0.0], 2) YIELD * WITH name RETURN distance"))
          .hasMessageContaining("UndefinedVariable");
    }

    // Regression: #12124
    @Test
    void returnStarWithNothingInScopeIsStillRefused() {
      assertThatThrownBy(() -> rows("RETURN *")).isInstanceOf(CommandParsingException.class).hasMessageContaining("NoVariablesInScope");
    }

    private List<Result> rows(final String cypher) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet resultSet = database.query("opencypher", cypher)) {
        while (resultSet.hasNext())
          rows.add(resultSet.next());
      }
      return rows;
    }
  }

  /**
   * Issue #13282: the importing {@code WITH} of an implicit-scope {@code CALL { ... }} imports an outer variable only as a plain
   * reference. {@code WITH i AS q} and {@code WITH i + 1 AS q} imported nothing and the body read {@code q} as NULL, which a
   * writing body then wrote. Neo4j 5.26 refuses every refused statement below ("Importing WITH should consist only of simple
   * references to outer variables") and returns the rows listed for every control.
   */
  @Nested
  class CallImportingWithAlias extends TestHelper {
    // Regression: #13282
    @Test
    void anAliasedOrComputedImportIsRefused() {
      for (final String query : List.of(
          "UNWIND [1, 2] AS i CALL { WITH i AS q RETURN q AS j } RETURN i, j ORDER BY i",
          "UNWIND [1, 2] AS i CALL { WITH i + 1 AS q RETURN q AS j } RETURN i, j ORDER BY i",
          "UNWIND [1, 2] AS i CALL { WITH i AS q WITH q RETURN q AS j } RETURN i, j ORDER BY i",
          "UNWIND [1, 2] AS i CALL { WITH i AS q RETURN q AS j UNION WITH i RETURN i AS j } RETURN i, j ORDER BY i, j",
          // an outer name read inside a nested body is refused by the scope walk of that body
          "UNWIND [1, 2] AS i CALL { WITH COLLECT { WITH * RETURN i } AS xs RETURN xs } RETURN i, xs ORDER BY i"))
        assertThatThrownBy(() -> drain(query), query).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("imports an outer variable only as a plain reference");
    }

    // Regression: #13282
    @Test
    void aWritingBodyWithAnAliasedImportIsRefusedAndWritesNothing() {
      database.getSchema().createVertexType("C");
      assertThatThrownBy(() -> drain("UNWIND [1, 2] AS i CALL { WITH i AS q CREATE (:C {q: q}) } IN TRANSACTIONS OF 1 ROW"))
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("plain reference");
      assertThat(drain("MATCH (c:C) RETURN c.q AS q")).isEmpty();
    }

    // Regression: #13282
    @Test
    void aPlainReferenceAStarAndAScopeListStillImport() {
      for (final String query : List.of(
          "UNWIND [1, 2] AS i CALL { WITH i RETURN i AS j } RETURN i, j ORDER BY i",
          "UNWIND [1, 2] AS i CALL { WITH i AS i RETURN i AS j } RETURN i, j ORDER BY i",
          "UNWIND [1, 2] AS i CALL { WITH * RETURN i AS j } RETURN i, j ORDER BY i",
          "UNWIND [1, 2] AS i CALL (i) { WITH i AS q RETURN q AS j } RETURN i, j ORDER BY i",
          "UNWIND [1, 2] AS i CALL { WITH i WITH i AS q RETURN q AS j } RETURN i, j ORDER BY i"))
        assertThat(drain(query)).as(query).containsExactly("1,1", "2,2");
    }

    // Regression: #13282
    @Test
    void aLeadingWithThatReadsNoOuterVariableIsAnOrdinaryProjection() {
      assertThat(drain("UNWIND [1, 2] AS i CALL { WITH 1 AS x RETURN x } RETURN i, x ORDER BY i")).containsExactly("1,1", "2,1");
    }

    // Regression: #13282
    /** The WHERE and the ORDER BY of the importing WITH see only what it imports: an outer j read there is NULL at run time. */
    @Test
    void anOuterVariableReadInTheWhereOrOrderByOfTheImportingWithIsRefused() {
      for (final String query : List.of(
          "UNWIND [1, 2] AS i WITH i, 5 AS j CALL { WITH i WHERE j > 0 RETURN i AS k } RETURN i, k ORDER BY i",
          "UNWIND [1, 2] AS i WITH i, 5 AS j CALL { WITH i ORDER BY j RETURN i AS k } RETURN i, k ORDER BY i",
          "UNWIND [1, 2] AS i WITH i, 5 AS j CALL { WITH i, j + 1 AS q RETURN q } RETURN i, q ORDER BY i"))
        assertThatThrownBy(() -> drain(query), query).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("imports an outer variable only as a plain reference");
    }

    // Regression: #13282
    @Test
    void aWhereOnAPlainlyImportedVariableStillFilters() {
      assertThat(drain("UNWIND [1, 2] AS i CALL { WITH i WHERE i > 1 RETURN i AS k } RETURN i, k ORDER BY i")).containsExactly("2,2");
      assertThat(drain("UNWIND [1, 2] AS i CALL { WITH i, i * 10 AS d RETURN d } RETURN i, d ORDER BY i"))
          .containsExactly("1,10", "2,20");
    }

    // Regression: #13282
    /**
     * A name a nested body of the importing WITH binds itself, and a name that only appears inside a string literal, are no read
     * of the outer variable of that name.
     */
    @Test
    void aNameBoundInsideANestedBodyOrQuotedInAStringIsNotAnOuterRead() {
      assertThat(drain("WITH 99 AS i CALL { WITH COLLECT { WITH 1 AS i RETURN i } AS xs RETURN xs } RETURN i, xs"))
          .containsExactly("99,[1]");
      assertThat(drain("UNWIND [1, 2] AS i CALL { WITH 'i' AS s RETURN s } RETURN i, s ORDER BY i")).containsExactly("1,i", "2,i");
    }

    // Regression: #13282
    /** An undefined name in a later clause keeps its plain refusal: it is not the importing WITH rule. */
    @Test
    void aNameNoClauseBindsKeepsThePlainRefusal() {
      assertThatThrownBy(() -> drain("UNWIND [1, 2] AS i CALL { WITH i RETURN zz AS k } RETURN k"))
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("zz").hasMessageNotContaining("plain reference");
    }

    // Regression: #13282
    /** A name the leading WITH binds locally (comprehension, quantifier, reduce) is not a reference to the outer variable of that name. */
    @Test
    void aNameBoundLocallyInTheLeadingWithIsNotAReferenceToTheOuterOne() {
      assertThat(drain("UNWIND [1, 2] AS x CALL { WITH [x IN [10, 20] | x + 1] AS l RETURN l } RETURN x, l ORDER BY x"))
          .containsExactly("1,[11, 21]", "2,[11, 21]");
      assertThat(drain("UNWIND [1, 2] AS x CALL { WITH any(x IN [10, 20] WHERE x > 15) AS b RETURN b } RETURN x, b ORDER BY x"))
          .containsExactly("1,true", "2,true");
      assertThat(drain("UNWIND [1, 2] AS x CALL { WITH reduce(x = 0, y IN [1, 2, 3] | x + y) AS s RETURN s } RETURN x, s ORDER BY x"))
          .containsExactly("1,6", "2,6");
    }

    // Regression: #13282
    /**
     * An undefined name deep inside nested implicit-scope bodies is refused after one walk: the refusal is never re-validated at
     * every enclosing level, which took time exponential in the nesting depth.
     */
    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // a hang detector, not a latency bound
    void anUndefinedNameUnderDeeplyNestedBodiesIsRefusedOnce() {
      final int depth = 40;
      final StringBuilder query = new StringBuilder("WITH 1 AS o ");
      for (int level = 0; level < depth; level++)
        query.append("CALL { WITH 1 AS k").append(level).append(' ');
      query.append("RETURN missing AS r");
      for (int level = depth - 1; level >= 0; level--)
        query.append(" } RETURN 1 AS r").append(level);
      assertThatThrownBy(() -> drain(query.toString())).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Variable 'missing' not defined").hasMessageNotContaining("plain reference");
    }

    // Regression: #13282
    /** A refusal of another rule that names a variable keeps its own message. */
    @Test
    void anAlreadyDeclaredRefusalKeepsItsOwnMessage() {
      database.getSchema().createVertexType("A13282");
      database.getSchema().createVertexType("B13282");
      assertThatThrownBy(() -> drain("MATCH (z:A13282), (b:B13282) CALL { WITH b WITH b AS z RETURN * } RETURN z"))
          .isInstanceOf(CommandParsingException.class).hasMessageNotContaining("plain reference");
    }

    private List<String> drain(final String query) {
      final List<String> rows = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final List<String> cells = new ArrayList<>();
          for (final String name : row.getPropertyNames())
            cells.add(String.valueOf(row.<Object>getProperty(name)));
          rows.add(String.join(",", cells));
        }
      }
      return rows;
    }
  }

  /**
   * Regression tests for issue #11689: a CALL subquery RETURN must not export a name already bound in the outer scope.
   */
  @Nested
  class CallSubqueryExportShadow extends TestHelper {

    // Regression: #11689
    @Test
    void returningImportedVariableUnderSameNameIsRejected() {
      assertThatThrownBy(() -> database.query("opencypher", "UNWIND [1, 2] AS i CALL { WITH i RETURN i } RETURN i").close())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("already declared in outer scope");
    }

    // Regression: #11689
    @Test
    void aliasingExpressionToImportedNameIsRejected() {
      assertThatThrownBy(() -> database.query("opencypher", "UNWIND [1, 2] AS i CALL { WITH i RETURN i + 1 AS i } RETURN i").close())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("already declared in outer scope");
    }

    // Regression: #11689
    @Test
    void exportingNonImportedOuterNameIsRejected() {
      assertThatThrownBy(() -> database.query("opencypher", "UNWIND [1, 2] AS i CALL { RETURN 5 AS i } RETURN i").close())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("already declared in outer scope");
    }

    // Regression: #11689
    @Test
    void nestedSubqueryClashIsRejected() {
      assertThatThrownBy(() -> database.query("opencypher",
          "UNWIND [1] AS i CALL { WITH i UNWIND [2] AS k CALL { WITH k RETURN k } RETURN i AS j } RETURN j").close())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("'k' already declared in outer scope");
    }

    // Regression: #11689
    /** The WHERE of a WITH was never scope-walked, so a CALL subquery inside an EXISTS there escaped the export check. */
    @Test
    void clashInsideAWithWhereSubqueryIsRejected() {
      for (final String query : List.of(//
          "UNWIND [1, 2] AS i WITH i WHERE EXISTS { CALL { RETURN 5 AS i } RETURN 1 } RETURN i",//
          "UNWIND [1, 2] AS i WITH * WHERE EXISTS { CALL { RETURN 5 AS i } RETURN 1 } RETURN i",//
          "UNWIND [1, 2] AS i WITH i AS j WHERE COUNT { CALL { RETURN 5 AS j } RETURN 1 } > 0 RETURN j"))
        assertThatThrownBy(() -> database.query("opencypher", query).close()).as(query)
            .isInstanceOf(CommandParsingException.class).hasMessageContaining("already declared in outer scope");
    }

    // Regression: #11689
    /**
     * A WITH WHERE sees the projected names, and the incoming ones unless the WITH aggregates or is DISTINCT, where only what
     * repeats a grouping key is read, from its column (issue #12245): a name outside that scope filtered every row out instead
     * of being refused.
     */
    @Test
    void withWhereReadsTheProjectedAndIncomingNames() {
      for (final String query : List.of(//
          "UNWIND [1, 2] AS i WITH i WHERE zz > 1 RETURN i",//
          // A collapsing WITH hides an incoming variable no grouping key projects as itself, as in Neo4j
          "UNWIND [1, 2] AS i WITH i + 0 AS j, count(*) AS c WHERE i > 1 RETURN j"))
        assertThatThrownBy(() -> database.query("opencypher", query).close()).as(query)
            .isInstanceOf(CommandParsingException.class).hasMessageContaining("not defined");
      for (final String query : List.of(//
          // A grouping key repeated in the WHERE reads its column, as in Neo4j 5.26 (issue #12245)
          "UNWIND [1, 2] AS i WITH i AS j, count(*) AS c WHERE i > 1 RETURN j",//
          "UNWIND [1, 2] AS i WITH DISTINCT i AS j WHERE i > 1 RETURN j",//
          "UNWIND [1, 2] AS i WITH i AS j, count(*) AS c WHERE i + 0 > 1 RETURN j",//
          "UNWIND [1, 2] AS i WITH i AS j WHERE i > 1 RETURN j",//
          "UNWIND [1, 2] AS i WITH i AS j WHERE j > 1 RETURN j",//
          "UNWIND [1, 2] AS i WITH DISTINCT i AS j WHERE j > 1 RETURN j",//
          "UNWIND [1, 2] AS i WITH *, i * 10 AS t WHERE i > 1 AND t > 10 RETURN i AS j"))
        try (final ResultSet rs = database.query("opencypher", query)) {
          assertThat(rs.stream().map(r -> ((Number) r.getProperty("j")).longValue()).toList()).as(query).containsExactly(2L);
        }
    }

    // Regression: #11689
    /** A COLLECT body in a WITH WHERE is walked like EXISTS and COUNT, so its CALL export clash is refused too. */
    @Test
    void clashInsideAWithWhereCollectSubqueryIsRejected() {
      assertThatThrownBy(() -> database.query("opencypher",
          "UNWIND [1, 2] AS i WITH i WHERE size(COLLECT { CALL { RETURN 5 AS i } RETURN i }) > 0 RETURN i").close())
          .isInstanceOf(CommandParsingException.class).hasMessageContaining("already declared in outer scope");
    }

    // Regression: #11689
    /**
     * The WITH WHERE scope check must not refuse the names a pattern predicate, a subquery body or a list predicate binds
     * locally, nor a property projected under an alias.
     */
    @Test
    void withWhereAcceptsLocallyBoundAndAliasedNames() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:P11930 {name: 'a'})-[:R11930]->(:P11930 {name: 'b'}), (:P11930 {name: 'c'})"));
      for (final String query : List.of(//
          "MATCH (n:P11930) WITH n.name AS x WHERE x = 'a' RETURN x AS name",//
          "MATCH (n:P11930) WITH n WHERE (n)-[:R11930]->() RETURN n.name AS name",//
          "MATCH (n:P11930) WITH n WHERE (n)-[:R11930]->(:P11930 {name: 'b'}) RETURN n.name AS name",//
          "MATCH (n:P11930) WITH n WHERE EXISTS { MATCH (n)-[:R11930]->(m) WHERE m.name = 'b' } RETURN n.name AS name",//
          "MATCH (n:P11930) WITH n WHERE COUNT { (n)-[:R11930]->(m) WHERE m.name = 'b' } > 0 RETURN n.name AS name",//
          "MATCH (n:P11930) WITH n WHERE 'b' IN COLLECT { MATCH (n)-[:R11930]->(m) RETURN m.name } RETURN n.name AS name",//
          "MATCH (n:P11930) WITH n WHERE EXISTS { CALL { RETURN 5 AS k } WITH n, k MATCH (n)-[:R11930]->() RETURN k } RETURN n.name AS name",//
          "MATCH (n:P11930) WITH n WHERE any(x IN [n.name] WHERE x = 'a') RETURN n.name AS name"))
        try (final ResultSet rs = database.query("opencypher", query)) {
          assertThat(rs.stream().map(r -> (String) r.getProperty("name")).toList()).as(query).containsExactly("a");
        }
    }

    // Regression: #11689
    /**
     * Issue #12387: a {@code RETURN *} of the body exports every variable in scope at it, and one the body declared afresh under
     * the name of an outer variable it did not import is the same clash as an explicit item. It used to pass, and the outer
     * variable was then overwritten on the rows the body answered and kept on the rows it did not.
     */
    @Test
    void returnStarOfANonImportedOuterNameIsRejected() {
      database.transaction(() -> {
        database.getSchema().createVertexType("A12387");
        database.getSchema().createVertexType("B12387");
        database.getSchema().createEdgeType("X12387");
      });
      for (final String query : List.of(//
          "MATCH (z:A12387), (b:B12387) OPTIONAL CALL (z) { MATCH (z)-[r:X12387]->(b) RETURN * } RETURN *",//
          "MATCH (z:A12387), (b:B12387) CALL (z) { MATCH (z)-[r:X12387]->(b) RETURN * } RETURN *",//
          "MATCH (z:A12387) CALL { MATCH (z:A12387) RETURN * } RETURN *",//
          "MATCH (z:A12387), (b:B12387) CALL { WITH z MATCH (z)-[r:X12387]->(b) RETURN * } RETURN *",//
          "UNWIND [1, 2] AS i CALL { UNWIND [5] AS i RETURN * } RETURN i",//
          // every branch of a UNION body must have imported the name: the second one declares its own i
          "UNWIND [1, 2] AS i CALL { WITH i RETURN * UNION UNWIND [5] AS i RETURN * } RETURN i",//
          // nested: the inner subquery clashes with the variable the outer body bound
          "UNWIND [1] AS k CALL { UNWIND [2] AS j CALL { UNWIND [3] AS j RETURN * } RETURN j AS m } RETURN m",//
          // a leading WITH that aliases a value to the outer name is no import: the body's z is a value of its own
          "MATCH (z:A12387) CALL { WITH 1 AS z RETURN * } RETURN z",//
          "MATCH (z:A12387), (b:B12387) CALL { WITH b WITH b AS z RETURN * } RETURN z",//
          // imported, then re-bound by the body before the RETURN *
          "MATCH (z:A12387) CALL (z) { WITH 1 AS z RETURN * } RETURN z",//
          "MATCH (z:A12387) CALL { WITH z WITH 1 AS z RETURN * } RETURN z",//
          "MATCH (z:A12387) OPTIONAL CALL (*) { WITH 1 AS z RETURN * } RETURN z",//
          "MATCH (z:A12387) CALL (z) { WITH 1 AS x MATCH (z:A12387) RETURN * } RETURN z"))
        assertThatThrownBy(() -> database.query("opencypher", query).close(), query)
            .isInstanceOf(CommandParsingException.class).hasMessageContaining("already declared in outer scope");
    }

    // Regression: #11689
    /** The control of #12387: an imported variable handed back by {@code RETURN *} is still accepted, whatever imported it. */
    @Test
    void returnStarOfAnImportedOuterNameIsAccepted() {
      database.transaction(() -> {
        database.getSchema().createVertexType("A12387");
        database.getSchema().createVertexType("B12387");
        database.getSchema().createEdgeType("X12387");
        database.command("opencypher", "CREATE (:A12387 {i: 1})-[:X12387]->(:B12387 {j: 2})");
      });
      for (final String query : List.of(//
          "MATCH (z:A12387) CALL (z) { MATCH (z)-[r:X12387]->(b) RETURN * } RETURN z.i AS i, b.j AS j",//
          "MATCH (z:A12387) CALL (*) { MATCH (z)-[r:X12387]->(b) RETURN * } RETURN z.i AS i, b.j AS j",//
          "MATCH (z:A12387) CALL { WITH z MATCH (z)-[r:X12387]->(b) RETURN * } RETURN z.i AS i, b.j AS j",//
          "MATCH (z:A12387) CALL { WITH * MATCH (z)-[r:X12387]->(b) RETURN * } RETURN z.i AS i, b.j AS j",//
          "MATCH (z:A12387) OPTIONAL CALL (z) { MATCH (z)-[r:X12387]->(b) RETURN * } RETURN z.i AS i, b.j AS j",//
          // forwarded as itself through later projections, it is still the outer variable
          "MATCH (z:A12387) CALL { WITH z AS z WITH z, 1 AS x MATCH (z)-[r:X12387]->(b) RETURN * } RETURN z.i AS i, b.j AS j"))
        try (final ResultSet rs = database.query("opencypher", query)) {
          final Result row = rs.next();
          assertThat(((Number) row.getProperty("i")).longValue()).as(query).isEqualTo(1L);
          assertThat(((Number) row.getProperty("j")).longValue()).as(query).isEqualTo(2L);
          assertThat(rs.hasNext()).as(query).isFalse();
        }
    }

    // Regression: #11689
    @Test
    void distinctExportNameWorks() {
      final List<Long> js = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", "UNWIND [1, 2] AS i CALL { WITH i RETURN i AS j } RETURN i, j ORDER BY i")) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          assertThat(((Number) r.getProperty("i")).longValue()).isEqualTo(((Number) r.getProperty("j")).longValue());
          js.add(((Number) r.getProperty("j")).longValue());
        }
      }
      assertThat(js).containsExactly(1L, 2L);
    }

    // Regression: #11689
    @Test
    void duplicateColumnInsideReturnKeepsColumnNameConflict() {
      assertThatThrownBy(() -> database.query("opencypher", "CALL { RETURN 1 AS a, 2 AS a } RETURN a").close())
          .isInstanceOf(CommandParsingException.class).hasMessageNotContaining("already declared in outer scope");
    }

    // Regression: #11689
    @Test
    void unitSubqueryIsUnaffected() {
      database.transaction(() -> database.command("opencypher", "UNWIND [1, 2] AS i CALL { WITH i CREATE (:N {v: i}) } RETURN i").close());
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:N) RETURN count(n) AS c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(2L);
      }
    }
  }

  /**
   * Issue #6362: inserting an identity {@code CALL (*) { RETURN 0 AS barrier }} after a
   * {@code MERGE ... ON MATCH SET} changed the rows the query returned. Whatever the answer, an identity subquery
   * must not change it.
   * <p>
   * The answer itself is Neo4j's, {@code [{i:1, k4:99}, {i:2, k4:99}]} (issue #12656, following #12627): when several
   * rows bind the same node, the clauses after the MERGE read the ON MATCH SET the second row made, on the first row
   * too. The #6362 report took the streaming answer {@code [{i:1, k4:10}, {i:2, k4:99}]} as the expected one.
   * <p>
   * The subquery changed it through {@code SubqueryStep.refreshDocumentBindings}, added for issue #4182 so that a {@code SET} inside
   * the subquery is visible to the clauses after it. It re-reads every {@code Document} binding on the outer row
   * through {@code lookupByRID}, which answers from the transaction cache - so the snapshot the row was carrying
   * is replaced by the live, shared record instance, and every later mutation of that record is then visible
   * through a row that had already passed the subquery.
   * <p>
   * A read-only subquery cannot have invalidated any binding, so for it the refresh is pure damage and is now
   * skipped. The writing case it was added for keeps it, which is what
   * {@link #aWritingSubqueryStillRefreshesTheOuterBinding()} holds it to.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class SubqueryRowBinding {
    private Database database;

    /**
     * The reporter's query up to the {@code MERGE}: two input rows over one {@code n0}, whose {@code k4} the
     * {@code MERGE} sets on the second row only - the first row creates the pattern, so {@code ON MATCH} does not
     * fire for it.
     */
    private static final String HEAD = """
        UNWIND [1, 2] AS i \
        MATCH (n0 {id: 1})<-[:rt4]-(m {id: 114}), (n1 {id: 126})-[:rt2]->(x)-[:rt5]->(n0) \
        MERGE (n0)-[:rt1 {id: 42}]->(n2 {id: 2})<-[:rt11 {id: 43}]-(n0) \
        ON MATCH SET n0.k4 = 99\s""";

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-subquery-row-binding-6362");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      buildFixture();
    }

    /**
     * Rebuilds the reported four-node, three-relationship graph from nothing.
     * <p>
     * Called before every query rather than once per test: the {@code MERGE} under test is what creates the
     * pattern {@code ON MATCH} then fires on, so a second run over the same database would find it already there
     * and set {@code k4} on the very first input row - which is the answer this test exists to distinguish from.
     */
    private void buildFixture() {
      database.transaction(() -> {
        database.command("opencypher", "MATCH (n) DETACH DELETE n");
        database.command("opencypher", "CREATE (n0 {id: 1, k4: 10}), (m {id: 114}), (n1 {id: 126}), (x {id: 115})");
        database.command("opencypher", """
            MATCH (m {id: 114}), (n0 {id: 1}), (n1 {id: 126}), (x {id: 115}) \
            CREATE (m)-[:rt4]->(n0), (n1)-[:rt2]->(x)-[:rt5]->(n0)""");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6362
    @Test
    void anIdentitySubqueryDoesNotChangeTheRows() {
      final List<String> withoutSubquery = onFreshFixture(HEAD + "RETURN i, n0.k4 AS k4");
      final List<String> withSubquery = onFreshFixture(HEAD + """
          WITH i, n0, n2 \
          CALL (*) { RETURN 0 AS barrier } \
          WITH i, n0, n2 \
          RETURN i, n0.k4 AS k4""");

      assertThat(withoutSubquery).containsExactly("1|99", "2|99");
      assertThat(withSubquery)
          .as("an identity CALL (*) subquery must not change what the query returns")
          .isEqualTo(withoutSubquery);
    }

    // Regression: #6362
    @Test
    void theImplicitScopeSpellingBehavesTheSameWay() {
      assertThat(onFreshFixture(HEAD + """
          WITH i, n0, n2 \
          CALL { RETURN 0 AS barrier } \
          WITH i, n0, n2 \
          RETURN i, n0.k4 AS k4""")).containsExactly("1|99", "2|99");
    }

    // Regression: #6362
    @Test
    void thePlainControlsAreUnchanged() {
      // A plain WITH, and an UNWIND barrier: the reference the subquery spelling has to match.
      assertThat(onFreshFixture(HEAD + "WITH i, n0, n2 RETURN i, n0.k4 AS k4")).containsExactly("1|99", "2|99");
      assertThat(onFreshFixture(HEAD + "WITH i, n0, n2 UNWIND [0] AS b WITH i, n0, n2 RETURN i, n0.k4 AS k4"))
          .containsExactly("1|99", "2|99");
    }

    // Regression: #6362
    @Test
    void theWriteItselfStillLands() {
      // The difference under test is a row-binding one, not a persistence one: after the query the record holds 99
      // either way.
      onFreshFixture(HEAD + "WITH i, n0, n2 CALL (*) { RETURN 0 AS barrier } WITH i, n0, n2 RETURN i, n0.k4 AS k4");
      assertThat(command("MATCH (n {id: 1}) RETURN n.id AS i, n.k4 AS k4")).containsExactly("1|99");
    }

    // Regression: #6362
    @Test
    void aWritingSubqueryStillRefreshesTheOuterBinding() {
      // Issue #4182, which is why the refresh exists: a SET performed inside the subquery must be visible to the
      // clauses after it through the imported variable.
      assertThat(command("""
          MATCH (n {id: 1}) \
          CALL (*) { WITH n SET n.k4 = 777 RETURN 0 AS ignored } \
          RETURN n.id AS i, n.k4 AS k4""")).containsExactly("1|777");
    }

    // ---------------------------------------------------------------------------------------------------------

    /** Rebuilds the fixture, then runs the query and flattens its rows. */
    private List<String> onFreshFixture(final String query) {
      buildFixture();
      return command(query);
    }

    private List<String> command(final String query) {
      final List<String> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet resultSet = database.command("opencypher", query)) {
          while (resultSet.hasNext()) {
            final Result row = resultSet.next();
            final StringBuilder flattened = new StringBuilder();
            for (final String property : row.getPropertyNames()) {
              if (!flattened.isEmpty())
                flattened.append('|');
              flattened.append(String.valueOf((Object) row.getProperty(property)));
            }
            rows.add(flattened.toString());
          }
        }
      });
      return rows;
    }
  }

  /**
   * Issue #13537: a CALL that declares no output column (a void procedure, or a function that answered nothing) leaves its input
   * rows alone when another clause follows it, as in Neo4j, where {@code CALL apoc.util.sleep(10) RETURN 1 AS x} answers one row.
   * It used to remove every row. A void CALL that ends the query keeps answering no row, and a procedure that declares output
   * columns and answers no row keeps removing the row.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class VoidCallKeepsRows extends TestHelper {
    private VoidProcedure voidProcedure;
    private EmptyProcedure emptyProcedure;

    @BeforeEach
    void registerProcedures() {
      voidProcedure = new VoidProcedure();
      emptyProcedure = new EmptyProcedure();
      CypherProcedureRegistry.registerOrReplace(voidProcedure);
      CypherProcedureRegistry.registerOrReplace(emptyProcedure);
    }

    @AfterEach
    void unregisterProcedures() {
      CypherProcedureRegistry.unregister(VoidProcedure.NAME);
      CypherProcedureRegistry.unregister(EmptyProcedure.NAME);
    }

    // ---- the statements of the issue -------------------------------------------------------------------------------------------

    // Regression: #13537
    @Test
    void aVoidCallAsFirstClauseAnswersTheRowOfTheReturn() {
      final List<Result> rows = query("CALL apoc.util.sleep(10) RETURN 1 AS x");
      assertThat(rows).hasSize(1);
      assertThat(((Number) rows.getFirst().getProperty("x")).intValue()).isEqualTo(1);
    }

    // Regression: #13537
    @Test
    void aVoidCallKeepsEveryInputRow() {
      assertThat(column(query("UNWIND [1, 2, 3] AS i CALL apoc.util.sleep(1) RETURN i"), "i")).containsExactly(1, 2, 3);
    }

    // Regression: #13537
    @Test
    void aVoidCallAfterAFilteringWithKeepsTheRowsThatPassed() {
      assertThat(column(query("UNWIND [1, 2, 3] AS i WITH i WHERE i > 1 CALL apoc.util.sleep(1) RETURN i ORDER BY i"), "i"))
          .containsExactly(2, 3);
    }

    // Regression: #13537
    @Test
    void aVoidCallWithParametersAnswersTheReturnedParameters() {
      // the neomodel statement that read result[0] and failed with IndexError
      try (final ResultSet rs = database.query("opencypher", "CALL apoc.util.sleep($delay_ms) RETURN $task_id AS task_id, $delay_ms AS slept",
          Map.of("delay_ms", 1, "task_id", 7))) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(((Number) row.getProperty("task_id")).intValue()).isEqualTo(7);
        assertThat(((Number) row.getProperty("slept")).intValue()).isEqualTo(1);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // ---- a void procedure ------------------------------------------------------------------------------------------------------

    // Regression: #13537
    @Test
    void aVoidProcedureRunsOncePerInputRowAndKeepsIt() {
      assertThat(column(query("UNWIND [1, 2, 3] AS i CALL test.voidProc(i) RETURN i"), "i")).containsExactly(1, 2, 3);
      assertThat(voidProcedure.executed.get()).isEqualTo(3);
      assertThat(voidProcedure.closed.get()).as("every stream is closed").isEqualTo(3);
    }

    // Regression: #13537
    @Test
    void aVoidProcedureAsFirstClauseAnswersOneRow() {
      assertThat(query("CALL test.voidProc() RETURN 1 AS x")).hasSize(1);
      assertThat(voidProcedure.executed.get()).isEqualTo(1);
      assertThat(voidProcedure.closed.get()).isEqualTo(1);
    }

    // Regression: #13537
    @Test
    void aVoidCallBetweenMatchAndWithKeepsTheRowsAndTheirVariables() {
      database.transaction(() -> {
        database.getSchema().createVertexType("V13537");
        for (int i = 0; i < 3; i++)
          database.newVertex("V13537").set("n", i).save();
      });
      final List<Result> rows = query(
          "MATCH (v:V13537) CALL test.voidProc(v.n) WITH v, v.n * 10 AS t CALL apoc.util.sleep(0) RETURN v.n AS n, t ORDER BY n");
      assertThat(column(rows, "n")).containsExactly(0, 1, 2);
      assertThat(column(rows, "t")).containsExactly(0, 10, 20);
      assertThat(voidProcedure.executed.get()).isEqualTo(3);
    }

    // Regression: #13537
    @Test
    void aVoidCallInAWriteStatementKeepsTheRows() {
      try (final ResultSet rs = database.command("opencypher", "UNWIND [1, 2] AS i CREATE (n:W13537 {i: i}) WITH n CALL test.voidProc() RETURN n.i AS i")) {
        final List<Integer> values = new ArrayList<>();
        while (rs.hasNext())
          values.add(((Number) rs.next().getProperty("i")).intValue());
        assertThat(values).containsExactlyInAnyOrder(1, 2);
      }
      assertThat(voidProcedure.executed.get()).isEqualTo(2);
    }

    // Regression: #13537
    @Test
    void aVoidCallInsideASubqueryKeepsTheOuterRows() {
      assertThat(column(query("UNWIND [1, 2] AS i CALL { WITH i CALL apoc.util.sleep(0) RETURN i * 2 AS j } RETURN j ORDER BY j"), "j"))
          .containsExactly(2, 4);
    }

    // ---- count(*) --------------------------------------------------------------------------------------------------------------

    // Regression: #13537
    @Test
    void aCountAfterAVoidCallCountsTheInputRows() {
      assertThat(count("CALL apoc.util.sleep(0) RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("UNWIND [1, 2, 3] AS i CALL apoc.util.sleep(0) RETURN count(*) AS c")).isEqualTo(3);
      assertThat(count("CALL test.voidProc() RETURN count(*) AS c")).isEqualTo(1);
      assertThat(count("UNWIND [1, 2, 3] AS i CALL test.voidProc() RETURN count(*) AS c")).isEqualTo(3);
      assertThat(voidProcedure.executed.get()).isEqualTo(4);
      assertThat(voidProcedure.closed.get()).isEqualTo(4);
    }

    // ---- what does not change --------------------------------------------------------------------------------------------------

    // Regression: #13537
    @Test
    void aVoidCallThatEndsTheQueryAnswersNoRowButStillRuns() {
      assertThat(query("CALL test.voidProc()")).isEmpty();
      assertThat(query("UNWIND [1, 2, 3] AS i CALL test.voidProc(i)")).isEmpty();
      assertThat(query("CALL apoc.util.sleep(0)")).isEmpty();
      assertThat(voidProcedure.executed.get()).isEqualTo(4);
      assertThat(voidProcedure.closed.get()).isEqualTo(4);
    }

    // Regression: #13537
    @Test
    void anOptionalVoidCallKeepsEveryInputRow() {
      assertThat(column(query("UNWIND [1, 2] AS i OPTIONAL CALL apoc.util.sleep(0) RETURN i"), "i")).containsExactly(1, 2);
      assertThat(column(query("UNWIND [1, 2] AS i OPTIONAL CALL test.voidProc() RETURN i"), "i")).containsExactly(1, 2);
    }

    // Regression: #13537
    @Test
    void aProcedureWithOutputColumnsAndNoRowStillRemovesTheRow() {
      assertThat(query("UNWIND [1, 2, 3] AS i CALL test.emptyProc() YIELD out RETURN i")).isEmpty();
      assertThat(query("CALL test.emptyProc() YIELD out RETURN 1 AS x")).isEmpty();
      assertThat(count("UNWIND [1, 2, 3] AS i CALL test.emptyProc() YIELD out RETURN count(*) AS c")).isEqualTo(0);
      assertThat(emptyProcedure.executed.get()).isEqualTo(7);
    }

    // Regression: #13537
    @Test
    void aFunctionThatAnswersAValueStillAnswersItsRow() {
      final List<Result> rows = query("UNWIND [1, 2] AS i CALL abs(-3) YIELD value RETURN i, value");
      assertThat(column(rows, "i")).containsExactly(1, 2);
      assertThat(column(rows, "value")).containsExactly(3, 3);
    }

    // Regression: #13537
    @Test
    void aFunctionThatAnswersNullUnderYieldStillRemovesTheRow() {
      // YIELD asks for a column, which a null answer does not hold: that is not a void call
      assertThat(query("UNWIND [1, 2] AS i CALL sql.coalesce(null) YIELD value RETURN i")).isEmpty();
    }

    // ---- helpers ---------------------------------------------------------------------------------------------------------------

    private List<Result> query(final String cypher) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }

    private long count(final String cypher) {
      final List<Result> rows = query(cypher);
      assertThat(rows).hasSize(1);
      return ((Number) rows.getFirst().getProperty("c")).longValue();
    }

    private static List<Integer> column(final List<Result> rows, final String name) {
      final List<Integer> values = new ArrayList<>(rows.size());
      for (final Result row : rows)
        values.add(((Number) row.getProperty(name)).intValue());
      return values;
    }

    /** Declares no output column, as Neo4j's void procedures do. */
    private static final class VoidProcedure implements CypherProcedure {
      private static final String        NAME     = "test.voidProc";
      private final        AtomicInteger executed = new AtomicInteger();
      private final        AtomicInteger closed   = new AtomicInteger();

      @Override
      public String getName() {
        return NAME;
      }

      @Override
      public int getMinArgs() {
        return 0;
      }

      @Override
      public int getMaxArgs() {
        return 1;
      }

      @Override
      public String getDescription() {
        return "Void test procedure";
      }

      @Override
      public List<String> getYieldFields() {
        return List.of();
      }

      @Override
      public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
        executed.incrementAndGet();
        return Stream.<Result>empty().onClose(closed::incrementAndGet);
      }
    }

    /** Declares an output column and answers no row. */
    private static final class EmptyProcedure implements CypherProcedure {
      private static final String        NAME     = "test.emptyProc";
      private final        AtomicInteger executed = new AtomicInteger();

      @Override
      public String getName() {
        return NAME;
      }

      @Override
      public int getMinArgs() {
        return 0;
      }

      @Override
      public int getMaxArgs() {
        return 0;
      }

      @Override
      public String getDescription() {
        return "Empty test procedure";
      }

      @Override
      public List<String> getYieldFields() {
        return List.of("out");
      }

      @Override
      public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
        executed.incrementAndGet();
        return Stream.empty();
      }
    }
  }

  /**
   * Issue #13798: {@code apoc.util.validate} is a void procedure in APOC (it raises, or answers nothing), but ArcadeDB runs it as
   * a function that answers {@code true}, so a standalone {@code CALL apoc.util.validate(false, ...)} answered a row where APOC's
   * answers none. Called as a procedure it answers nothing, as {@code apoc.util.sleep} does (issue #13537); its function form,
   * {@code apoc.util.validatePredicate}, keeps answering {@code true}.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class ValidateIsAVoidProcedure extends TestHelper {

    // Regression: #13798
    @Test
    void aPassingGuardThatEndsTheQueryAnswersNoRow() {
      assertThat(query("CALL apoc.util.validate(false, 'boom', [])")).isEmpty();
      assertThat(query("CALL apoc.util.validate(false, 'boom')")).isEmpty();
      assertThat(query("CALL util.validate(false, 'boom', [])")).isEmpty();
      assertThat(query("UNWIND [1, 2, 3] AS i CALL apoc.util.validate(i > 5, 'too big: %s', [i])")).isEmpty();
    }

    // Regression: #13798
    @Test
    void aPassingGuardKeepsTheRowsOfTheClausesAroundIt() {
      // a void call leaves its input rows alone when another clause follows (issue #13537), the guard in front of a write included
      assertThat(query("CALL apoc.util.validate(false, 'boom', []) RETURN 1 AS x")).hasSize(1);
      assertThat(query("UNWIND [1, 2, 3] AS i CALL apoc.util.validate(i > 5, 'too big: %s', [i]) RETURN i")).hasSize(3);
    }

    // Regression: #13798
    @Test
    void aFailingGuardStillRaisesItsMessage() {
      assertThatThrownBy(() -> query("CALL apoc.util.validate(true, 'boom %s', ['x'])")).hasMessageContaining("boom x");
      assertThatThrownBy(() -> query("UNWIND [1, 9] AS i CALL apoc.util.validate(i > 5, 'too big: %s', [i]) RETURN i"))
          .hasMessageContaining("too big: 9");
    }

    // Regression: #13798
    @Test
    void aPassingGuardUnderYieldKeepsItsRows() {
      // a call that names YIELD asks for the value: answering nothing there dropped every input row, and the clauses behind them
      final List<Result> all = query("UNWIND [1, 2] AS i CALL apoc.util.validate(false, 'boom', []) YIELD * RETURN i");
      assertThat(all).extracting(r -> ((Number) r.getProperty("i")).intValue()).containsExactly(1, 2);
      final List<Result> named = query("UNWIND [1, 2] AS i CALL apoc.util.validate(false, 'boom', []) YIELD value RETURN i, value");
      assertThat(named).extracting(r -> r.<Boolean>getProperty("value")).containsExactly(true, true);
    }

    // Regression: #13798
    @Test
    void aPassingGuardUnderYieldDoesNotSkipTheWriteBehindIt() {
      database.getSchema().createVertexType("Guarded13798");
      database.transaction(() -> database.command("opencypher",
          "UNWIND [1, 2] AS i CALL apoc.util.validate(false, 'boom', []) YIELD * CREATE (:Guarded13798 {i: i})").close());
      assertThat(database.countType("Guarded13798", false)).isEqualTo(2);
    }

    // Regression: #13798
    @Test
    void theFunctionFormStillAnswersTrue() {
      final List<Result> rows = query("RETURN apoc.util.validatePredicate(false, 'boom', []) AS ok");
      assertThat(rows).hasSize(1);
      assertThat((Boolean) rows.getFirst().getProperty("ok")).isTrue();
    }

    private List<Result> query(final String cypher) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }
  }

  /**
   * Issue #13929: a backtick-quoted name is the escaped spelling of the same identifier, and {@code CALL ... YIELD} kept the
   * backticks of both the output name and the alias, so {@code YIELD `label`} was refused or left the variable unbound, and
   * {@code YIELD label AS `x y`} bound a name nothing could read (the column of a terminal call carried the backticks).
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class CallYieldQuotedNames extends TestHelper {

    @Override
    public void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("P13929");
        database.getSchema().createEdgeType("K13929");
      });
    }

    // Regression: #13929
    @Test
    void aQuotedOutputNameIsTheSameNameAsTheBareOne() {
      assertThat(strings("CALL db.labels() YIELD label RETURN label", "label")).containsExactly("P13929");
      assertThat(strings("CALL db.labels() YIELD `label` RETURN label", "label")).containsExactly("P13929");
      assertThat(strings("CALL db.labels() YIELD `label` RETURN `label`", "label")).containsExactly("P13929");
      assertThat(strings("CALL db.relationshipTypes() YIELD `relationshipType` RETURN relationshipType", "relationshipType"))
          .containsExactly("K13929");
    }

    // Regression: #13929
    @Test
    void aQuotedOutputNameOfATerminalCallIsAColumnOfTheCall() {
      final List<Result> rows = rows("CALL db.labels() YIELD `label`");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().getPropertyNames()).containsExactly("label");
      assertThat((String) rows.getFirst().getProperty("label")).isEqualTo("P13929");
    }

    // Regression: #13929
    @Test
    void aQuotedOutputNameWithAnAliasBindsTheAlias() {
      assertThat(strings("CALL db.labels() YIELD `label` AS x RETURN x", "x")).containsExactly("P13929");
      assertThat(strings("CALL db.labels() YIELD `label` AS `x` RETURN `x`", "x")).containsExactly("P13929");
    }

    // Regression: #13929
    @Test
    void aQuotedAliasThatNeedsNoQuotingIsTheBareName() {
      assertThat(strings("CALL db.labels() YIELD label AS `x` RETURN x", "x")).containsExactly("P13929");
      assertThat(strings("CALL db.labels() YIELD label AS `x` RETURN `x`", "x")).containsExactly("P13929");
      assertThat(strings("CALL db.labels() YIELD label AS `x` WHERE x = 'P13929' RETURN x", "x")).containsExactly("P13929");
      assertThat(strings("CALL db.labels() YIELD label AS `x` WHERE x = 'nothing' RETURN x", "x")).isEmpty();
    }

    // Regression: #13929
    @Test
    void aQuotedAliasThatNeedsQuotingBindsItsUnquotedName() {
      assertThat(strings("CALL db.labels() YIELD label AS `my lab` RETURN `my lab`", "my lab")).containsExactly("P13929");
      assertThat(strings("CALL { CALL db.labels() YIELD label AS `x y` RETURN `x y` } RETURN `x y`", "x y")).containsExactly("P13929");
    }

    // Regression: #13929
    @Test
    void theColumnOfATerminalCallCarriesNoBackticks() {
      final List<Result> rows = rows("CALL db.labels() YIELD label AS `x y`");
      assertThat(rows).hasSize(1);
      assertThat(rows.getFirst().getPropertyNames()).containsExactly("x y");
      assertThat((String) rows.getFirst().getProperty("x y")).isEqualTo("P13929");
    }

    // Regression: #13929
    @Test
    void aQuotedNameThatIsNotAnOutputIsStillRefusedByItsUnquotedName() {
      // the message quotes the name once: it used to quote the backticks of the name as well (``nothing``)
      assertThatThrownBy(() -> rows("CALL db.labels() YIELD `nothing`")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("Unknown procedure output: `nothing`.").hasMessageNotContaining("``");
    }

    private List<String> strings(final String cypher, final String column) {
      final List<String> values = new ArrayList<>();
      for (final Result row : rows(cypher))
        values.add(row.getProperty(column));
      return values;
    }

    private List<Result> rows(final String cypher) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", cypher)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }
  }
}
