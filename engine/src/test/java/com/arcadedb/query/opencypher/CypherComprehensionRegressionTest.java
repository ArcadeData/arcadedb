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
import com.arcadedb.query.opencypher.ast.AllReduceExpression;
import com.arcadedb.query.opencypher.ast.ArithmeticExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpressionWrapper;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.ListComprehensionExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.ListPredicateExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.ReduceExpression;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for list and pattern comprehensions: the bare {@code [*]} of a pattern comprehension is variable-length,
 * the expressions of a comprehension, reduce() and the list predicates are evaluated over the outer row with their own
 * variables bound, and an unbound variable in a comprehension or a list slice is refused rather than read as null.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherComprehensionRegressionTest {
  /**
   * Issue #6370: {@code [*]} means {@code [*1..]} everywhere in Cypher, and a pattern comprehension read it as one
   * fixed hop.
   * <p>
   * The MATCH-side builder normalized the bare star; {@code CypherExpressionBuilder}, which carries its own copy of
   * the same block for expression-position patterns, did not, leaving both bounds {@code null} - and
   * {@code RelationshipPattern.isVariableLength()} is {@code minHops != null || maxHops != null}, so the hop was
   * not variable-length at all. The query did not fail; it answered as though the user had written a one-hop
   * pattern. Neo4j answers {@code ['a1']} for both spellings.
   * <p>
   * The fix is not a second copy of the normalization - the two blocks are already copies of each other, which is
   * how they drifted - so the two other ways they had drifted are pinned here as well: the expression-side block
   * split its label expression out of the raw text, which chops a backtick-quoted label containing a separator and
   * keeps the backticks on every name, and it left backticks on the pattern variables.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class BareStarComprehension {
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-bare-star-6370");
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:C {n:'c1'})-[:R]->(:E {n:'e1'})-[:R]->(:A {n:'a1'})");
        database.command("opencypher", "CREATE (:C {n:'c2'})-[:R]->(:A {n:'a2'})");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #6370
    @Test
    void aBareStarInAComprehensionIsAVariableLengthHop() {
      // Two hops away, so a fixed single hop reaches nothing and answered [] without any error.
      assertThat(listOf("MATCH (a:C {n:'c1'}) RETURN [(a)-[*]->(b:A) | b.n] AS l")).containsExactly("a1");
      // The explicit spelling of the same thing, which already worked - the two must agree.
      assertThat(listOf("MATCH (a:C {n:'c1'}) RETURN [(a)-[*1..]->(b:A) | b.n] AS l")).containsExactly("a1");
      // And the MATCH clause, which normalized it all along.
      assertThat(keys("MATCH (a:C {n:'c1'})-[*]->(b:A) RETURN b.n AS k")).containsExactly("a1");
    }

    // Regression: #6370
    @Test
    void aBareStarStillReachesAOneHopNeighbour() {
      // The counterweight: [*1..] includes the single hop, so widening the bound must not lose it.
      assertThat(listOf("MATCH (a:C {n:'c2'}) RETURN [(a)-[*]->(b:A) | b.n] AS l")).containsExactly("a2");
    }

    // Regression: #6370
    @Test
    void theOtherBoundedSpellingsAreUnchanged() {
      assertThat(listOf("MATCH (a:C {n:'c1'}) RETURN [(a)-[*2]->(b:A) | b.n] AS l")).containsExactly("a1");
      assertThat(listOf("MATCH (a:C {n:'c1'}) RETURN [(a)-[*1..1]->(b:A) | b.n] AS l")).isEmpty();
      assertThat(listOf("MATCH (a:C {n:'c1'}) RETURN [(a)-[*..2]->(b:A) | b.n] AS l")).containsExactly("a1");
      assertThat(listOf("MATCH (a:C {n:'c1'}) RETURN [(a)-[:R]->(b:E) | b.n] AS l")).containsExactly("e1");
    }

    // Regression: #6370
    @Test
    void aBackquotedLabelInAComprehensionIsOneLabel() {
      // The expression-side builder split the label expression on ':', '&' and '|' in the raw text, so a quoted
      // name carrying one of those was chopped into pieces and every piece kept its backticks.
      database.transaction(() -> database.command("opencypher", "CREATE (:C {n:'c3'})-[:R]->(:`A|B` {n:'ab1'})"));

      assertThat(listOf("MATCH (a:C {n:'c3'}) RETURN [(a)-[:R]->(b:`A|B`) | b.n] AS l")).containsExactly("ab1");
      // The MATCH spelling of the same question, which is the answer the comprehension has to match.
      assertThat(keys("MATCH (a:C {n:'c3'})-[:R]->(b:`A|B`) RETURN b.n AS k")).containsExactly("ab1");
    }

    // Regression: #6370
    @Test
    void aBackquotedVariableInAComprehensionBindsTheSameNameAsInAMatch() {
      assertThat(listOf("MATCH (a:C {n:'c2'}) RETURN [(a)-[:R]->(`my node`:A) | `my node`.n] AS l"))
          .containsExactly("a2");
    }

    // ---------------------------------------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private List<Object> listOf(final String query) {
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        return (List<Object>) resultSet.next().getProperty("l");
      }
    }

    private List<Object> keys(final String query) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet resultSet = database.query("opencypher", query)) {
        while (resultSet.hasNext())
          values.add(resultSet.next().getProperty("k"));
      }
      return values;
    }
  }

  /**
   * Issue #12723: a list comprehension, reduce(), allReduce(), the list predicates and a pattern comprehension evaluate their
   * expressions on the outer row with their own variables bound over it, instead of on a copy of every outer column made per
   * element. These tests pin what the expressions answer in the shapes the binding has to get right: a variable shadowing an
   * outer column, nesting, an accumulator, a wide row, null items under three-valued logic, a mapping that builds a value per
   * element, and the hops of a pattern comprehension.
   */
  @Nested
  class ComprehensionRowCopy extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:P {name: 'a'})-[:K {w: 1}]->(b:P {name: 'b'}), (a)-[:K {w: 2}]->(c:P {name: 'c'}), (b)-[:K {w: 3}]->(c)"""));
    }

    // Regression: #12723
    @Test
    void comprehensionVariableShadowsAnOuterColumnOnlyInsideTheComprehension() {
      final Result row = single("WITH 1 AS x, 10 AS y RETURN [x IN [5, 6] | x + y] AS r, x AS outer");
      assertThat(row.<List<Object>>getProperty("r")).containsExactly(15L, 16L);
      assertThat(row.<Object>getProperty("outer")).isEqualTo(1L);

      assertThat(value("WITH 1 AS x RETURN [x IN [5, 6, 7] WHERE x > 5 | x * 2] AS r")).isEqualTo(List.of(12L, 14L));
      assertThat(value("WITH 1 AS x RETURN [x IN [5, 6, 7] WHERE x > 5] AS r")).isEqualTo(List.of(6L, 7L));
      // The outer column stays readable next to the variable
      assertThat(value("WITH 2 AS t RETURN [x IN [1, 2, 3] WHERE x <> t | x + t] AS r")).isEqualTo(List.of(3L, 5L));
    }

    // Regression: #12723
    @Test
    void nestedComprehensionsSeeEveryEnclosingVariable() {
      assertThat(value("WITH 100 AS base RETURN [x IN [1, 2] | [y IN [10, 20] | base + x + y]] AS r"))
          .isEqualTo(List.of(List.of(111L, 121L), List.of(112L, 122L)));
      // An inner variable shadowing the outer one, whose list reads the outer one
      assertThat(value("RETURN [x IN [1, 2] | [x IN [x * 10, x * 100] | x + 1]] AS r"))
          .isEqualTo(List.of(List.of(11L, 101L), List.of(21L, 201L)));
      assertThat(value("RETURN [x IN [1, 2, 3] WHERE any(y IN [2, 3] WHERE y = x) | reduce(s = x, z IN [x, x] | s + z)] AS r"))
          .isEqualTo(List.of(6L, 9L));
    }

    // Regression: #12723
    @Test
    void mappingBuildsItsOwnValuePerElement() {
      // Each element keeps the value bound while it was built, so nothing built for one element sees a later element
      final List<Object> maps = (List<Object>) value("MATCH (n:P {name: 'a'}) RETURN [x IN [1, 2, 3] | n {.name, x: x}] AS r");
      assertThat(maps).containsExactly(Map.of("name", "a", "x", 1L), Map.of("name", "a", "x", 2L), Map.of("name", "a", "x", 3L));

      assertThat(value("RETURN [x IN [1, 2] | {x: x, inner: [y IN [x] | y * 10]}] AS r"))
          .isEqualTo(List.of(Map.of("x", 1L, "inner", List.of(10L)), Map.of("x", 2L, "inner", List.of(20L))));
    }

    // Regression: #12723
    @Test
    void reduceOverAWideRowReadsTheOuterColumnsAndItsAccumulator() {
      final String columns = "WITH 1 AS c1, 2 AS c2, 3 AS c3, 4 AS c4, 5 AS c5, 6 AS c6, 7 AS c7, 8 AS c8, 9 AS c9, 10 AS c10, "
          + "11 AS c11, 12 AS c12, 13 AS c13 ";
      // 1..20 sum to 210, plus (1 + 13) on each of the 20 steps
      assertThat(value(columns + "RETURN reduce(s = 0, x IN range(1, 20) | s + x + c1 + c13) AS r")).isEqualTo(490L);
      assertThat(value(columns + "RETURN reduce(s = '', x IN ['a', 'b'] | s + x + toString(c7)) AS r")).isEqualTo("a7b7");

      // The accumulator shadows an outer column of the same name only inside reduce()
      final Result row = single("WITH 1000 AS s RETURN reduce(s = 0, x IN [1, 2, 3] | s + x) AS r, s AS outer");
      assertThat(row.<Object>getProperty("r")).isEqualTo(6L);
      assertThat(row.<Object>getProperty("outer")).isEqualTo(1000L);

      assertThat(value("RETURN reduce(s = 0, x IN [1, null, 2] | s + coalesce(x, 10)) AS r")).isEqualTo(13L);
      assertThat(value("RETURN reduce(s = [], x IN [1, 2, 3] | s + [x * x]) AS r")).isEqualTo(List.of(1L, 4L, 9L));
      assertThat(value("RETURN reduce(s = 0, x IN [] | s + x) AS r")).isEqualTo(0L);
      assertThat(value("RETURN reduce(s = 0, x IN null | s + x) AS r")).isNull();
    }

    // Regression: #12723
    @Test
    void allReduceChecksEveryAccumulatedValue() {
      assertThat(value("RETURN allReduce(acc = 0, x IN [1, 2, 3] | acc + x, acc < 10) AS r")).isEqualTo(true);
      assertThat(value("RETURN allReduce(acc = 0, x IN [5, 6] | acc + x, acc < 10) AS r")).isEqualTo(false);
      assertThat(value("WITH 4 AS limit RETURN allReduce(acc = 0, x IN [1, 2, 3] | acc + x, acc < limit + x) AS r")).isEqualTo(true);
      assertThat(value("WITH 100 AS acc RETURN allReduce(acc = 0, x IN [1, 2] | acc + x, acc < 5) AS r")).isEqualTo(true);
      assertThat(value("RETURN allReduce(acc = 0, x IN [] | acc + x, acc < 0) AS r")).isEqualTo(true);
    }

    // Regression: #12723
    @Test
    void listPredicatesKeepThreeValuedLogicOverNullItems() {
      assertThat(value("RETURN any(x IN [1, null, 3] WHERE x > 2) AS r")).isEqualTo(true);
      assertThat(value("RETURN any(x IN [1, null] WHERE x > 2) AS r")).isNull();
      assertThat(value("RETURN any(x IN [1, 2] WHERE x > 2) AS r")).isEqualTo(false);
      assertThat(value("RETURN all(x IN [3, 4] WHERE x > 2) AS r")).isEqualTo(true);
      assertThat(value("RETURN all(x IN [3, null] WHERE x > 2) AS r")).isNull();
      assertThat(value("RETURN all(x IN [1, null] WHERE x > 2) AS r")).isEqualTo(false);
      assertThat(value("RETURN none(x IN [1, 2] WHERE x > 2) AS r")).isEqualTo(true);
      assertThat(value("RETURN none(x IN [1, null] WHERE x > 2) AS r")).isNull();
      assertThat(value("RETURN none(x IN [3, null] WHERE x > 2) AS r")).isEqualTo(false);
      assertThat(value("RETURN single(x IN [3, 1] WHERE x > 2) AS r")).isEqualTo(true);
      assertThat(value("RETURN single(x IN [3, null] WHERE x > 2) AS r")).isNull();
      assertThat(value("RETURN single(x IN [3, 4] WHERE x > 2) AS r")).isEqualTo(false);
      assertThat(value("RETURN single(x IN [1, 2] WHERE x > 2) AS r")).isEqualTo(false);
      assertThat(value("RETURN any(x IN null WHERE x > 2) AS r")).isNull();
    }

    // Regression: #12723
    @Test
    void listPredicateVariableShadowsAnOuterColumnAndReadsTheOthers() {
      assertThat(value("WITH 5 AS x RETURN any(x IN [1, 2] WHERE x = 5) AS r")).isEqualTo(false);
      assertThat(value("WITH 2 AS t RETURN any(x IN [1, 2] WHERE x = t) AS r")).isEqualTo(true);
      assertThat(value("WITH 2 AS t RETURN all(x IN [1, 2] WHERE x <= t) AS r")).isEqualTo(true);
      // The same predicate filters rows, where the outer row is every column of the match
      assertThat(names("MATCH (n:P) WHERE any(x IN ['a', 'c'] WHERE x = n.name) RETURN n.name AS name ORDER BY name"))
          .containsExactly("a", "c");
      assertThat(names("MATCH (n:P) WHERE none(x IN ['a', 'c'] WHERE x = n.name) RETURN n.name AS name ORDER BY name"))
          .containsExactly("b");
    }

    // Regression: #12723
    @Test
    void patternComprehensionBindsItsHopsOverTheOuterRow() {
      assertThat(sorted(value("MATCH (a:P {name: 'a'}) RETURN [(a)-[r:K]->(m) | m.name + toString(r.w)] AS r")))
          .containsExactly("b1", "c2");
      // Two hops, an anonymous middle node and a path variable
      assertThat(value("MATCH (a:P {name: 'a'}) RETURN [p = (a)-->()-->(z) | z.name + toString(length(p))] AS r"))
          .isEqualTo(List.of("c2"));
      // An outer column read by the projection and by the filter
      assertThat(sorted(value("MATCH (a:P {name: 'a'}) WITH a, 2 AS minW RETURN [(a)-[r:K]->(m) WHERE r.w >= minW | m.name] AS r")))
          .containsExactly("c");
      // Uncorrelated start: every candidate is bound in turn
      assertThat(sorted(value("RETURN [(x:P)-[:K]->(y) | x.name + y.name] AS r"))).containsExactly("ab", "ac", "bc");
      // A list comprehension around a pattern comprehension, whose filter reads the comprehension's variable
      assertThat(value("MATCH (a:P {name: 'a'}) RETURN [w IN [1, 2] | [(a)-[r:K]->(m) WHERE r.w = w | m.name]] AS r"))
          .isEqualTo(List.of(List.of("b"), List.of("c")));
      // A pattern comprehension around a list comprehension reading the hop's variables
      assertThat(sorted(value("MATCH (a:P {name: 'a'}) RETURN [(a)-[r:K]->(m) | [x IN [r.w] | m.name + toString(x)][0]] AS r")))
          .containsExactly("b1", "c2");
    }

    // Regression: #12723
    @Test
    void comprehensionOverAnAggregateReadsTheGroupingColumn() {
      final Result row = single("UNWIND [1, 2, 3] AS v WITH 10 AS k, v RETURN k, [x IN collect(v) WHERE x > 1 | x + k] AS r");
      assertThat(row.<Object>getProperty("k")).isEqualTo(10L);
      assertThat(row.<List<Object>>getProperty("r")).containsExactly(12L, 13L);
    }

    // Regression: #12723
    @Test
    void subqueryExpressionsInsideAComprehensionReadEachElementBinding() {
      // The body of a COUNT/COLLECT/EXISTS is seeded with the row the comprehension rebinds per element, and its step chain is
      // run again for the next element: each run must read the element it was seeded with
      assertThat(value("RETURN [x IN [1, 2, 3] | COUNT { UNWIND range(1, x) AS y RETURN y }] AS r")).isEqualTo(List.of(1L, 2L, 3L));
      assertThat(value("RETURN [x IN [1, 2, 3] | COLLECT { UNWIND range(1, x) AS y RETURN y * 10 }] AS r"))
          .isEqualTo(List.of(List.of(10L), List.of(10L, 20L), List.of(10L, 20L, 30L)));
      assertThat(value("RETURN [x IN [0, 1, 2] WHERE EXISTS { UNWIND range(1, x) AS y RETURN y }] AS r")).isEqualTo(List.of(1L, 2L));
      assertThat(value("RETURN reduce(s = 0, x IN [1, 2, 3] | s + COUNT { UNWIND range(1, x) AS y RETURN y }) AS r")).isEqualTo(6L);
      assertThat(value("RETURN any(x IN [1, 2] WHERE COUNT { UNWIND range(1, x) AS y RETURN y } = 2) AS r")).isEqualTo(true);
      // A body that matches against an outer node and the element
      assertThat(value("MATCH (a:P {name: 'a'}) RETURN [n IN ['b', 'c', 'z'] | COUNT { MATCH (a)-[:K]->(m:P) WHERE m.name = n RETURN m }] AS r"))
          .isEqualTo(List.of(1L, 1L, 0L));
    }

    // Regression: #12723
    @Test
    void theOuterRowIsNotCopiedPerElement() {
      // The defect: every element of the list copied every column of the outer row, which enumerated the outer row's names once
      // per element. The row is now read through, so the names are not enumerated whatever the length of the list
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      final ExpressionEvaluator evaluator = OpenCypherQueryEngine.getExpressionEvaluator();

      final Expression list = longList(ELEMENTS);
      final Expression x = new VariableExpression("x");
      final Expression c1 = new VariableExpression("c1");

      final ListComprehensionExpression comprehension = new ListComprehensionExpression("x", list,
          new ComparisonExpressionWrapper(x, ComparisonExpression.Operator.GREATER_THAN, new LiteralExpression(0L, "0")),
          new ArithmeticExpression(x, ArithmeticExpression.Operator.ADD, c1), "[x IN list WHERE x > 0 | x + c1]");
      CountingRow row = wideRow();
      final List<Object> expected = new ArrayList<>();
      for (long i = 1; i <= ELEMENTS; i++)
        expected.add(i + 1);
      assertThat(evaluator.evaluate(comprehension, row, context)).isEqualTo(expected);
      assertNotEnumeratedPerElement(row, "list comprehension");

      // The comprehension of an aggregating projection, which the evaluator runs itself
      row = wideRow();
      evaluator.setAggregationOverrides(Map.of());
      try {
        assertThat(evaluator.evaluate(comprehension, row, context)).isEqualTo(expected);
      } finally {
        evaluator.clearAggregationOverrides();
      }
      assertNotEnumeratedPerElement(row, "list comprehension under aggregation");

      final Expression s = new VariableExpression("s");
      row = wideRow();
      assertThat(evaluator.evaluate(new ReduceExpression("s", new LiteralExpression(0L, "0"), "x", list,
          new ArithmeticExpression(s, ArithmeticExpression.Operator.ADD, x), "reduce(s = 0, x IN list | s + x)"), row, context))
          .isEqualTo((long) ELEMENTS * (ELEMENTS + 1) / 2);
      assertNotEnumeratedPerElement(row, "reduce()");

      row = wideRow();
      assertThat(evaluator.evaluate(new AllReduceExpression("s", new LiteralExpression(0L, "0"), "x", list,
          new ArithmeticExpression(s, ArithmeticExpression.Operator.ADD, x),
          new ComparisonExpressionWrapper(s, ComparisonExpression.Operator.GREATER_THAN, new LiteralExpression(0L, "0")),
          "allReduce(s = 0, x IN list | s + x, s > 0)"), row, context)).isEqualTo(true);
      assertNotEnumeratedPerElement(row, "allReduce()");

      for (final ListPredicateExpression.PredicateType type : ListPredicateExpression.PredicateType.values()) {
        row = wideRow();
        // Always true for all() and never true for the others, so none of them stops before the last element
        final Expression where = type == ListPredicateExpression.PredicateType.ALL ?
            new ComparisonExpressionWrapper(x, ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL, c1) :
            new ComparisonExpressionWrapper(x, ComparisonExpression.Operator.LESS_THAN, c1);
        evaluator.evaluate(new ListPredicateExpression(type, "x", list, where, type + "(x IN list WHERE ...)"), row, context);
        assertNotEnumeratedPerElement(row, type.name().toLowerCase() + "()");
      }
    }

    private static final int ELEMENTS = 50;

    private static void assertNotEnumeratedPerElement(final CountingRow row, final String what) {
      assertThat(row.nameListings).as("%s over %d elements enumerated the outer row's names %d times", what, ELEMENTS,
          row.nameListings).isLessThanOrEqualTo(1);
    }

    private static Expression longList(final int size) {
      final List<Expression> elements = new ArrayList<>(size);
      for (long i = 1; i <= size; i++)
        elements.add(new LiteralExpression(i, Long.toString(i)));
      return new ListExpression(elements, "list");
    }

    private static CountingRow wideRow() {
      final Map<String, Object> columns = new LinkedHashMap<>();
      for (int i = 1; i <= 13; i++)
        columns.put("c" + i, (long) i);
      return new CountingRow(columns);
    }

    /**
     * An outer row that counts how often its names are enumerated, which a copy of it does once per copy.
     */
    private static final class CountingRow extends ResultInternal {
      private int nameListings;

      private CountingRow(final Map<String, Object> columns) {
        super(columns);
      }

      @Override
      public Set<String> getPropertyNames() {
        ++nameListings;
        return super.getPropertyNames();
      }

      @Override
      public boolean listsProperty(final String name) {
        return content.containsKey(name);
      }
    }

    private Object value(final String query) {
      return single(query).getProperty("r");
    }

    private Result single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final List<Result> rows = new ArrayList<>();
        rs.forEachRemaining(rows::add);
        assertThat(rows).as(query).hasSize(1);
        return rows.getFirst();
      }
    }

    private List<String> names(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final List<String> names = new ArrayList<>();
        rs.forEachRemaining(row -> names.add(row.getProperty("name")));
        return names;
      }
    }

    private static List<String> sorted(final Object list) {
      final String[] values = ((List<?>) list).stream().map(String::valueOf).toArray(String[]::new);
      Arrays.sort(values);
      return List.of(values);
    }
  }

  /**
   * Issue #11686: an unbound variable in the projection or WHERE of a pattern comprehension, or in the operand of a list
   * slice, evaluated to null instead of being refused like a top-level {@code RETURN p}.
   */
  @Nested
  class ComprehensionUnboundVariable extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:Node {id:1})-[:R {k:1}]->(b:Node {id:2})-[:R {k:2}]->(c:Node {id:3})"));
    }

    // Regression: #11686
    @Test
    void topLevelUnboundVariableIsRejected() {
      assertUnbound("RETURN p AS v", "p");
    }

    // Regression: #11686
    @Test
    void patternComprehensionProjectionUnboundVariableIsRejected() {
      assertUnbound("RETURN [(x)-[:R]->(y) | p] AS v", "p");
    }

    // Regression: #11686
    @Test
    void patternComprehensionWithBoundStartUnboundProjectionIsRejected() {
      assertUnbound("MATCH (a:Node {id:1}) RETURN [(a)-[:R]->(b) | p] AS v", "p");
    }

    // Regression: #11686
    @Test
    void patternComprehensionWhereUnboundVariableIsRejected() {
      assertUnbound("RETURN [(x)-[:R]->(y) WHERE q.k = 1 | y] AS v", "q");
    }

    // Regression: #11686
    @Test
    void nestedPatternComprehensionUnboundProjectionIsRejected() {
      assertUnbound("RETURN [p IN [(x)-[:R]->(y) | p] | p] AS v", "p");
    }

    // Regression: #11686
    @Test
    void outerListComprehensionVariableDoesNotLeakIntoPatternComprehensionSource() {
      assertUnbound("RETURN [p IN [(x)-[:R]->(y) | p] | 1] AS v", "p");
    }

    // Regression: #11686
    @Test
    void listSliceUnboundOperandIsRejected() {
      assertUnbound("RETURN l[0..3] AS slice", "l");
    }

    // Regression: #11686
    @Test
    void listSliceUnboundBoundIsRejected() {
      assertUnbound("RETURN [1, 2, 3][0..n] AS slice", "n");
    }

    // Regression: #11686
    @Test
    void listComprehensionSelfReferenceIsRejected() {
      assertUnbound("RETURN [p IN [p] | p] AS v", "p");
    }

    // Regression: #11686
    @Test
    void patternComprehensionOverConstantProjectionStillWorks() {
      final List<Object> v = single("RETURN [p IN [(x)-[:R]->(y) | 1] | p] AS v");
      assertThat(v).containsExactly(1L, 1L);
    }

    // Regression: #11686
    @Test
    void patternComprehensionProjectingPatternVariableStillWorks() {
      final List<Object> v = single("RETURN [p IN [(x)-[:R]->(y) | y] | p] AS v");
      assertThat(v).hasSize(2);
    }

    // Regression: #11686
    @Test
    void patternComprehensionPathVariableAndRelationshipVariableAreInScope() {
      final List<Object> v = single("MATCH (a:Node {id:1}) RETURN [path = (a)-[r:R]->(b) WHERE r.k = 1 | length(path) + b.id] AS v");
      assertThat(v).containsExactly(3L);
    }

    // Regression: #11686
    @Test
    void listSliceOfBoundVariableStillWorks() {
      final List<Object> v = single("WITH [1, 2, 3, 4] AS l RETURN l[0..3] AS v");
      assertThat(v).containsExactly(1L, 2L, 3L);
    }

    // Regression: #11686
    @Test
    void patternComprehensionUsingWithCarriedAliasStillWorks() {
      final List<Object> v = single(
          "MATCH (a:Node {id:1}) WITH a AS s RETURN [(s)-[:R]->(b) | b.id] AS v");
      assertThat(v).hasSize(1);
    }

    // Regression: #11686
    @Test
    void patternComprehensionInWithUsesOuterVariable() {
      final List<Object> v = single(
          "MATCH (a:Node {id:1}) WITH a, [(a)-[:R]->(b) | b.id] AS ids RETURN ids AS v");
      assertThat(v).hasSize(1);
    }

    // Regression: #11686
    @Test
    void patternComprehensionInWithUnboundProjectionIsRejected() {
      assertUnbound("MATCH (a:Node {id:1}) WITH [(a)-[:R]->(b) | p] AS ids RETURN ids AS v", "p");
    }

    // Regression: #11686
    @Test
    void patternComprehensionInMatchWhereUsesOuterVariable() {
      final List<Object> v = single(
          "MATCH (a:Node) WHERE size([(a)-[:R]->(b) | b]) > 0 RETURN collect(a.id) AS v");
      assertThat(v).hasSize(2);
    }

    // Regression: #11686
    @Test
    void patternComprehensionInMatchWhereUnboundProjectionIsRejected() {
      assertUnbound("MATCH (a:Node) WHERE size([(a)-[:R]->(b) | p]) > 0 RETURN a AS v", "p");
    }

    // Regression: #11686
    @Test
    void patternComprehensionInOrderByUsesOuterVariable() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:Node) RETURN a.id AS v ORDER BY size([(a)-[:R]->(b) | b]) DESC, a.id")) {
        assertThat(rs.next().<Number>getProperty("v").longValue()).isEqualTo(1L);
      }
    }

    // Regression: #11686
    @Test
    void patternComprehensionInOrderByUnboundProjectionIsRejected() {
      assertUnbound("MATCH (a:Node) RETURN a.id AS v ORDER BY size([(a)-[:R]->(b) | p])", "p");
    }

    /** The inline WHERE of a node or relationship stays on the comprehension's pattern and was not scope-checked. */
    // Regression: #11686
    @Test
    void inlineNodeAndRelationshipWhereUnboundVariableIsRejected() {
      assertUnbound("RETURN [(x:Node WHERE q.k = 1)-[:R]->(y) | y] AS v", "q");
      assertUnbound("RETURN [(x:Node)-[:R]->(y:Node WHERE q.k = 1) | y] AS v", "q");
      assertUnbound("RETURN [(x:Node)-[r:R WHERE q.k = 1]->(y) | y] AS v", "q");
      assertThat(single("RETURN [(x:Node WHERE x.id = 1)-[r:R WHERE r.k = 1]->(y WHERE y.id = 2) | y.id] AS v"))
          .extracting(id -> ((Number) id).intValue()).containsExactly(2);
    }

    /** A map projection's source variable and computed values were not scope-checked, so they evaluated to null. */
    // Regression: #11686
    @Test
    void mapProjectionUnboundVariableIsRejected() {
      assertUnbound("RETURN [(x)-[:R]->(y) | q{.id}] AS v", "q");
      assertUnbound("RETURN [(x)-[:R]->(y) | y{value: p}] AS v", "p");
      assertUnbound("RETURN [(x)-[:R]->(y) | y{p}] AS v", "p");
      assertUnbound("RETURN q{.id} AS v", "q");
      assertUnbound("MATCH (y:Node) RETURN y{.id, value: p} AS v", "p");
      final List<Object> projected = single("MATCH (a:Node {id: 1}) RETURN [(a)-[:R]->(y) | y{.id, from: a.id}] AS v");
      assertThat(projected).hasSize(1);
      final Map<?, ?> map = (Map<?, ?>) projected.getFirst();
      assertThat(((Number) map.get("id")).intValue()).isEqualTo(2);
      assertThat(((Number) map.get("from")).intValue()).isEqualTo(1);
    }

    private List<Object> single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        final Result row = rs.next();
        return row.getProperty("v");
      }
    }

    private void assertUnbound(final String query, final String variable) {
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("opencypher", query)) {
          rs.next();
        }
      })
          .isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("UndefinedVariable")
          .hasMessageContaining("'" + variable + "'");
    }
  }
}
