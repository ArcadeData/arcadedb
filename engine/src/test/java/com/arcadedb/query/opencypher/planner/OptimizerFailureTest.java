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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.log.DefaultLogger;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.executor.CypherExecutionPlan;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.operators.PhysicalOperator;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #15585: an exception thrown by the openCypher optimizer was swallowed without a trace, and EXPLAIN reported the query as a
 * pattern the optimizer does not support. The query still has to be answered by the step pipeline.
 */
class OptimizerFailureTest extends TestHelper {
  private static final String QUERY        = "MATCH (p:Person) RETURN p.name";
  private static final String FAILURE_LINE = "Optimizer failed: IllegalStateException, see the log";

  private static final IllegalStateException FAILURE = new IllegalStateException("boom");
  /** Three runs of MATCH clauses, at clauses 0, 2 and 4, each one planned by the optimizer. */
  private static final String SEGMENTS_QUERY = """
      MATCH (p:Person {name: 'Alice'}) WITH p
      MATCH (p)-[:KNOWS]->(q) WITH q
      MATCH (q)-[:KNOWS]->(r) RETURN q.name""";

  private final List<String>        warnings  = new CopyOnWriteArrayList<>();
  private final List<String>        fineLines = new CopyOnWriteArrayList<>();
  private       OptimizerStrictMode fallback;

  @BeforeEach
  void captureWarnings() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("KNOWS");
    database.transaction(() -> {
      final MutableVertex alice = database.newVertex("Person").set("name", "Alice").save();
      final MutableVertex bob = database.newVertex("Person").set("name", "Bob").save();
      alice.newEdge("KNOWS", bob).save();
      bob.newEdge("KNOWS", alice).save();
    });
    OptimizerFailures.resetThrottleForTest();
    LogManager.instance().setLogger(new WarningCollector());
    fallback = OptimizerStrictMode.off();
  }

  @AfterEach
  void restore() {
    fallback.close();
    LogManager.instance().setLogger(new DefaultLogger());
    OptimizerFailures.resetThrottleForTest();
  }

  @Test
  void aFailedOptimizationStillAnswers() {
    try (final ResultSet result = failingPlan(QUERY, Map.of()).execute()) {
      assertThat(result.stream().map(r -> r.<String>getProperty("p.name")).toList()).containsExactlyInAnyOrder("Alice", "Bob");
    }
  }

  @Test
  void everyFailureIsCounted() {
    final long before = OptimizerFailures.getCount();
    for (int i = 0; i < 3; i++)
      failingPlan(QUERY, Map.of());
    assertThat(OptimizerFailures.getCount() - before).isEqualTo(3);
  }

  @Test
  void repeatedFailuresWarnOnce() {
    for (int i = 0; i < 3; i++)
      failingPlan(QUERY, Map.of());
    assertThat(warnings).hasSize(1);
    assertThat(warnings.getFirst()).contains("IllegalStateException").contains(QUERY);
  }

  /** EXPLAIN sends its reader to the log, so a failure the throttle keeps out of the warnings has to be findable there. */
  @Test
  void aThrottledFailureIsLoggedAtFine() {
    OptimizerFailures.record(new IllegalStateException("first"), "RETURN 1");
    OptimizerFailures.record(new IllegalArgumentException("second"), "RETURN 2");
    assertThat(warnings).hasSize(1);
    assertThat(fineLines).hasSize(1);
    assertThat(fineLines.getFirst()).contains("IllegalArgumentException").contains("RETURN 2");
  }

  @Test
  void parameterValuesAreNotLogged() {
    failingPlan("MATCH (p:Person) WHERE p.name = $name RETURN p", Map.of("name", "s3cret"));
    assertThat(warnings).hasSize(1);
    assertThat(warnings.getFirst()).contains("$name").doesNotContain("s3cret");
  }

  @Test
  void aMissingQueryTextIsNotPrintedAsNull() {
    OptimizerFailures.record(new IllegalStateException("boom"), null);
    assertThat(warnings.getFirst()).contains("(query text not available)").doesNotContain("null");
  }

  @Test
  void aPlanCachePrefixIsRemoved() {
    OptimizerFailures.record(new IllegalStateException("boom"), "\u0000WHEN#0\u0000MATCH (n) RETURN n");
    assertThat(warnings.getFirst()).contains("MATCH (n) RETURN n").doesNotContain("\u0000").doesNotContain("WHEN#");
  }

  @Test
  void anElsePlanCachePrefixIsRemoved() {
    OptimizerFailures.record(new IllegalStateException("boom"), "\u0000ELSE\u0000RETURN 1");
    assertThat(warnings.getFirst()).endsWith("Query: RETURN 1");
  }

  /** A NUL is legal inside a string literal: the query keeps it, escaped, instead of being cut at it. */
  @Test
  void aNulInsideAStringLiteralIsEscaped() {
    OptimizerFailures.record(new IllegalStateException("boom"), "\u0000WHEN#1\u0000MATCH (p) RETURN 'a\u0000b' AS s");
    assertThat(warnings.getFirst()).endsWith("Query: MATCH (p) RETURN 'a\\u0000b' AS s").doesNotContain("\u0000");
  }

  /** The query is caller text: its line breaks must not start what reads as another log record. */
  @Test
  void lineBreaksStayInsideTheLogLine() {
    OptimizerFailures.record(new IllegalStateException("boom"), "MATCH (p)\nRETURN p\r\nLIMIT 1");
    assertThat(warnings.getFirst()).endsWith("Query: MATCH (p)\\nRETURN p\\r\\nLIMIT 1").doesNotContain("\n").doesNotContain("\r");
  }

  @Test
  void aLongQueryIsCut() {
    OptimizerFailures.record(new IllegalStateException("boom"), "RETURN '" + "x".repeat(10_000) + "'");
    assertThat(warnings.getFirst()).contains("RETURN 'xxx").hasSizeLessThan(1_000);
  }

  @Test
  void aSuccessfulOptimizationRecordsNothing() {
    final long before = OptimizerFailures.getCount();
    final CypherExecutionPlan plan = new CypherExecutionPlanner((DatabaseInternal) database, parse(QUERY), Map.of(), evaluator(),
        QUERY).createExecutionPlan(database.getConfiguration());
    assertThat(plan.getPhysicalPlan()).isNotNull();
    assertThat(OptimizerFailures.getCount()).isEqualTo(before);
    assertThat(warnings).isEmpty();
  }

  @Test
  void explainNamesTheFailure() {
    assertThat(explain(failingPlan(QUERY, Map.of()))).contains(FAILURE_LINE).contains("Using Traditional Execution (Non-Optimized)")
        .doesNotContain("not yet supported by optimizer");
  }

  @Test
  void profileNamesTheFailure() {
    assertThat(profile(failingPlan(QUERY, Map.of()))).contains(FAILURE_LINE);
  }

  @Test
  void explainAndProfileNameTheFailingUnionBranch() {
    final String query = "MATCH (p:Person {name: 'Alice'}) RETURN p.name AS n UNION ALL MATCH (p:Person {name: 'Bob'}) RETURN p.name AS n";
    final String explained = explain(secondBranchFailingPlan(query));
    assertThat(explained).containsOnlyOnce(FAILURE_LINE);
    assertThat(explained.indexOf(FAILURE_LINE)).isGreaterThan(explained.indexOf("Branch 2:"));

    assertThat(profile(secondBranchFailingPlan(query))).containsOnlyOnce(FAILURE_LINE).contains("Branch 2: " + FAILURE_LINE);
  }

  /** A braced UNION is a branch of its own: the failure of one of its leaves is reported once, under its path. */
  @Test
  void explainAndProfileNameAFailingLeafOfANestedUnion() {
    final String query = "{ MATCH (p:Person {name: 'Alice'}) RETURN p.name AS n UNION ALL MATCH (p:Person {name: 'Bob'}) RETURN p.name AS n }"
        + " UNION ALL MATCH (p:Person {name: 'Carol'}) RETURN p.name AS n";
    assertThat(explain(nestedLeafFailingPlan(query))).containsOnlyOnce(FAILURE_LINE);
    assertThat(profile(nestedLeafFailingPlan(query))).containsOnlyOnce(FAILURE_LINE).contains("Branch 1.1: " + FAILURE_LINE);
  }

  @Test
  void explainOfACountPushDownNamesTheFailure() {
    assertThat(explain(failingPlan("MATCH (p:Person) RETURN count(p)", Map.of()))).contains("Using Count Push-Down")
        .containsOnlyOnce(FAILURE_LINE);
  }

  @Test
  void anUnsupportedPatternReadsAsBefore() {
    final String query = "MATCH path = (p:Person) RETURN path";
    final CypherExecutionPlan plan = new CypherExecutionPlanner((DatabaseInternal) database, parse(query), Map.of(), evaluator(),
        query).createExecutionPlan(database.getConfiguration());
    assertThat(plan.getOptimizerFailure()).isNull();
    assertThat(explain(plan)).contains("Query pattern not yet supported by optimizer").doesNotContain("Optimizer failed");
  }

  @Test
  void strictModeRethrows() {
    final long before = OptimizerFailures.getCount();
    GlobalConfiguration.OPENCYPHER_OPTIMIZER_STRICT.setValue(true);
    assertThatThrownBy(() -> failingPlan(QUERY, Map.of())).isSameAs(FAILURE);
    assertThat(OptimizerFailures.getCount()).isEqualTo(before);
  }

  @Test
  void engineTestsRunInStrictMode() {
    assertThat(System.getProperty("arcadedb.opencypher.optimizerStrict")).isEqualTo("true");
  }

  /** Many tests call GlobalConfiguration.resetAll(): it must not switch the strict mode off for the rest of the JVM. */
  @Test
  void strictModeSurvivesAReset() {
    GlobalConfiguration.OPENCYPHER_OPTIMIZER_STRICT.reset();
    assertThat(GlobalConfiguration.OPENCYPHER_OPTIMIZER_STRICT.getValueAsBoolean()).isTrue();
  }

  @Test
  void aKnownFailureThatIsFixedIsReported() {
    final OptimizerStrictMode stillFailing = OptimizerStrictMode.knownFailure(15585);
    failingPlan(QUERY, Map.of());
    stillFailing.close();

    final OptimizerStrictMode fixed = OptimizerStrictMode.knownFailure(15585);
    assertThatThrownBy(fixed::close).isInstanceOf(AssertionError.class).hasMessageContaining("#15585");
  }

  /** Found by the strict mode: the optimizer looked for an index order on a type the schema does not have, and threw. */
  @Test
  void orderingByAPropertyOfAMissingTypeIsNotAFailure() {
    final long before = OptimizerFailures.getCount();
    try (final ResultSet result = database.query("opencypher", "MATCH (p:Missing) RETURN p.name AS name ORDER BY p.name LIMIT 5")) {
      assertThat(result.hasNext()).isFalse();
    }
    assertThat(OptimizerFailures.getCount()).isEqualTo(before);
    assertThat(warnings).isEmpty();
  }

  /**
   * A run of MATCH clauses the optimizer owns has no fallback (#15769): what the optimizer throws while planning it is the answer to
   * the statement, outside the strict mode too, and is not recorded as a failure the steps answered for. A failure on the second run
   * does not leave the first one planned and the second on the steps.
   */
  @Test
  void aFailureWhilePlanningARunOfMatchClausesReachesTheUser() {
    final long before = OptimizerFailures.getCount();
    final List<Integer> planned = new ArrayList<>();
    final String query = SEGMENTS_QUERY;
    final CypherExecutionPlanner planner = new CypherExecutionPlanner((DatabaseInternal) database, parse(query), Map.of(), evaluator(),
        query) {
      @Override
      protected PhysicalPlan optimizeSegment(final MatchSegment segment) {
        planned.add(segment.firstClause());
        if (segment.firstClause() == 2)
          throw FAILURE;
        return super.optimizeSegment(segment);
      }
    };
    assertThatThrownBy(() -> planner.createExecutionPlan(database.getConfiguration())).isSameAs(FAILURE);
    assertThat(planned).containsExactly(0, 2);
    assertThat(OptimizerFailures.getCount()).isEqualTo(before);
    assertThat(warnings).isEmpty();
  }

  /** The same while the plan of a run runs: the rows are not answered by the steps instead. */
  @Test
  void aFailureWhileRunningARunOfMatchClausesReachesTheUser() {
    final String query = SEGMENTS_QUERY;
    final CypherExecutionPlan plan = new CypherExecutionPlanner((DatabaseInternal) database, parse(query), Map.of(), evaluator(), query) {
      @Override
      protected PhysicalPlan optimizeSegment(final MatchSegment segment) {
        final PhysicalPlan real = super.optimizeSegment(segment);
        if (segment.firstClause() != 2)
          return real;
        return new PhysicalPlan(real.getLogicalPlan(), real.getAnchor(), new FailingOperator(), 0, 0);
      }
    }.createExecutionPlan(database.getConfiguration());
    assertThat(plan.getPhysicalPlan().hasSegments()).isTrue();
    assertThatThrownBy(() -> {
      try (final ResultSet result = plan.execute()) {
        while (result.hasNext())
          result.next();
      }
    }).isSameAs(FAILURE);
  }

  /**
   * A run of MATCH clauses with a part of its pattern that holds no node of the input rows is the optimizer's (#15778), as a run whose
   * every part holds one: what the optimizer throws on it, planning it or running its plan, reaches the user, and the steps do not
   * answer instead. So does a run with no node of the input rows at all.
   */
  @Test
  void aFailureOnASegmentWithAFreePartReachesTheUser() {
    final long before = OptimizerFailures.getCount();
    for (final String query : List.of(//
        "UNWIND ['Alice'] AS n MATCH (p:Person {name: n}) RETURN p.name",//
        "MATCH (q:Person {name: 'Bob'}) WITH q MATCH (q)-[:KNOWS]->(r), (p:Person {name: q.name}) RETURN p.name",//
        "WITH 1 AS x MATCH (p:Person) RETURN p.name")) {
      final List<Integer> planned = new ArrayList<>();
      final CypherExecutionPlanner failingWhilePlanning = new CypherExecutionPlanner((DatabaseInternal) database, parse(query), Map.of(),
          evaluator(), query) {
        @Override
        protected PhysicalPlan optimizeSegment(final MatchSegment segment) {
          planned.add(segment.firstClause());
          if (segment.firstClause() > 0)
            throw FAILURE;
          return super.optimizeSegment(segment);
        }
      };
      assertThatThrownBy(() -> failingWhilePlanning.createExecutionPlan(database.getConfiguration())).as(query).isSameAs(FAILURE);
      assertThat(planned).as(query).isNotEmpty();

      final CypherExecutionPlan failingWhileRunning = new CypherExecutionPlanner((DatabaseInternal) database, parse(query), Map.of(),
          evaluator(), query) {
        @Override
        protected PhysicalPlan optimizeSegment(final MatchSegment segment) {
          final PhysicalPlan real = super.optimizeSegment(segment);
          if (segment.firstClause() == 0)
            return real;
          return new PhysicalPlan(real.getLogicalPlan(), real.getAnchor(), new FailingOperator(), 0, 0);
        }
      }.createExecutionPlan(database.getConfiguration());
      assertThatThrownBy(() -> {
        try (final ResultSet result = failingWhileRunning.execute()) {
          while (result.hasNext())
            result.next();
        }
      }).as(query).isSameAs(FAILURE);
    }
    assertThat(OptimizerFailures.getCount()).isEqualTo(before);
    assertThat(warnings).isEmpty();
  }

  /**
   * A run of MATCH clauses of a statement that writes has no fallback either (#15799): what the optimizer throws on it reaches the
   * user, planning it or running its plan, and the statement writes nothing.
   */
  @Test
  void aFailureOnASegmentOfAStatementThatWritesReachesTheUser() {
    final long before = OptimizerFailures.getCount();
    for (final String query : List.of(//
        "UNWIND ['Alice'] AS n MATCH (p:Person {name: n}) SET p.seen = true",//
        "UNWIND ['Alice'] AS n MATCH (p:Person {name: n}) CREATE (p)-[:KNOWS]->(:Person {name: 'Carol'})",//
        "MATCH (p:Person) WITH p SET p.seen = true")) {
      final CypherExecutionPlanner failingWhilePlanning = new SegmentFailingPlanner((DatabaseInternal) database, parse(query), query, true);
      assertThatThrownBy(() -> failingWhilePlanning.createExecutionPlan(database.getConfiguration())).as(query).isSameAs(FAILURE);

      final CypherExecutionPlan failingWhileRunning = new SegmentFailingPlanner((DatabaseInternal) database, parse(query), query,
          false).createExecutionPlan(database.getConfiguration());
      assertThatThrownBy(() -> database.transaction(() -> failingWhileRunning.execute().close())).as(query).isSameAs(FAILURE);
    }
    try (final ResultSet result = database.query("opencypher", "MATCH (p:Person) RETURN p.name AS name, p.seen AS seen")) {
      assertThat(result.stream().map(r -> r.getProperty("name") + "-" + r.getProperty("seen")).toList())
          .containsExactlyInAnyOrder("Alice-null", "Bob-null");
    }
    assertThat(OptimizerFailures.getCount()).isEqualTo(before);
    assertThat(warnings).isEmpty();
  }

  /** A run the optimizer declines is not a failure: it keeps its steps, beside the runs the optimizer planned. */
  @Test
  void aDeclinedRunOfMatchClausesKeepsItsSteps() {
    final long before = OptimizerFailures.getCount();
    final String query = SEGMENTS_QUERY;
    final CypherExecutionPlan plan = new CypherExecutionPlanner((DatabaseInternal) database, parse(query), Map.of(), evaluator(), query) {
      @Override
      protected PhysicalPlan optimizeSegment(final MatchSegment segment) {
        return segment.firstClause() == 2 ? null : super.optimizeSegment(segment);
      }
    }.createExecutionPlan(database.getConfiguration());
    assertThat(plan.getPhysicalPlan().getSegment(0)).isNotNull();
    assertThat(plan.getPhysicalPlan().getSegment(2)).isNull();
    assertThat(plan.getOptimizerFailure()).isNull();
    try (final ResultSet result = plan.execute()) {
      assertThat(result.stream().map(r -> r.<String>getProperty("q.name")).toList()).containsExactly("Bob");
    }
    assertThat(OptimizerFailures.getCount()).isEqualTo(before);
  }

  /** A run its route keeps on the steps is never given to the optimizer, so the optimizer cannot fail on it. */
  @Test
  void aRunOfMatchClausesTheStepsKeepNeverReachesTheOptimizer() {
    // a CALL before the run, whose bindings a segment does not model (a MATCH that looks a node up by a value of the row is planned
    // by the optimizer since #15778)
    final String query = "CALL { RETURN 'Alice' AS name } MATCH (p:Person {name: name}) RETURN p.name";
    final CypherExecutionPlan plan = new CypherExecutionPlanner((DatabaseInternal) database, parse(query), Map.of(), evaluator(), query) {
      @Override
      protected PhysicalPlan optimizeSegment(final MatchSegment segment) {
        throw FAILURE;
      }
    }.createExecutionPlan(database.getConfiguration());
    try (final ResultSet result = plan.execute()) {
      assertThat(result.stream().map(r -> r.<String>getProperty("p.name")).toList()).containsExactly("Alice");
    }
  }

  private static String explain(final CypherExecutionPlan plan) {
    try (final ResultSet result = plan.explain()) {
      return result.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private static String profile(final CypherExecutionPlan plan) {
    try (final ResultSet result = plan.profile()) {
      return result.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  /** The plan of a UNION whose optimizer throws on the second branch only. */
  private CypherExecutionPlan secondBranchFailingPlan(final String query) {
    final AtomicInteger branches = new AtomicInteger();
    return new CypherExecutionPlanner((DatabaseInternal) database, parse(query), Map.of(), evaluator(), query) {
      @Override
      protected CypherExecutionPlanner branchPlanner(final CypherStatement branch) {
        return branches.incrementAndGet() == 2 ?
            new FailingPlanner((DatabaseInternal) database, branch, Map.of(), query) :
            super.branchPlanner(branch);
      }
    }.createExecutionPlan(database.getConfiguration());
  }

  /** The plan of a UNION whose optimizer throws on the first leaf of a nested UNION only. */
  private CypherExecutionPlan nestedLeafFailingPlan(final String query) {
    return new NestedLeafFailingPlanner((DatabaseInternal) database, parse(query), query, 0, new AtomicBoolean())
        .createExecutionPlan(database.getConfiguration());
  }

  private static class NestedLeafFailingPlanner extends CypherExecutionPlanner {
    private final DatabaseInternal database;
    private final String           query;
    private final int              depth;
    private final AtomicBoolean    failed;

    private NestedLeafFailingPlanner(final DatabaseInternal database, final CypherStatement statement, final String query,
        final int depth, final AtomicBoolean failed) {
      super(database, statement, Map.of(), evaluator(), query);
      this.database = database;
      this.query = query;
      this.depth = depth;
      this.failed = failed;
    }

    @Override
    protected CypherExecutionPlanner branchPlanner(final CypherStatement branch) {
      if (depth == 1 && !failed.getAndSet(true))
        return new FailingPlanner(database, branch, Map.of(), query);
      return new NestedLeafFailingPlanner(database, branch, query, depth + 1, failed);
    }
  }

  private CypherExecutionPlan failingPlan(final String query, final Map<String, Object> parameters) {
    return new FailingPlanner((DatabaseInternal) database, parse(query), parameters, query).createExecutionPlan(
        database.getConfiguration());
  }

  private static CypherStatement parse(final String query) {
    return new Cypher25AntlrParser().parse(query);
  }

  private static ExpressionEvaluator evaluator() {
    return new ExpressionEvaluator(new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance()));
  }

  /** A planner whose optimizer throws. */
  private static class FailingPlanner extends CypherExecutionPlanner {
    private FailingPlanner(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
        final String queryText) {
      super(database, statement, parameters, evaluator(), queryText);
    }

    @Override
    protected PhysicalPlan optimize() {
      throw FAILURE;
    }
  }

  /** A planner whose optimizer throws on every run of MATCH clauses it is given, or plans it with an operator that throws. */
  private static final class SegmentFailingPlanner extends CypherExecutionPlanner {
    private final boolean whilePlanning;

    private SegmentFailingPlanner(final DatabaseInternal database, final CypherStatement statement, final String query,
        final boolean whilePlanning) {
      super(database, statement, Map.of(), evaluator(), query);
      this.whilePlanning = whilePlanning;
    }

    @Override
    protected PhysicalPlan optimizeSegment(final MatchSegment segment) {
      if (whilePlanning)
        throw FAILURE;
      final PhysicalPlan real = super.optimizeSegment(segment);
      return new PhysicalPlan(real.getLogicalPlan(), real.getAnchor(), new FailingOperator(), 0, 0);
    }
  }

  /** An operator whose execution throws. */
  private static final class FailingOperator implements PhysicalOperator {
    @Override
    public ResultSet execute(final CommandContext context, final int nRecords) {
      throw FAILURE;
    }

    @Override
    public double getEstimatedCost() {
      return 0;
    }

    @Override
    public long getEstimatedCardinality() {
      return 0;
    }

    @Override
    public String getOperatorType() {
      return "Failing";
    }

    @Override
    public String explain(final int depth) {
      return "+ Failing\n";
    }

    @Override
    public PhysicalOperator getChild() {
      return null;
    }

    @Override
    public void setChild(final PhysicalOperator child) {
    }
  }

  private final class WarningCollector implements Logger {
    @Override
    public void log(final Object iRequester, final Level iLevel, final String iMessage, final Throwable iException, final String context,
        final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6, final Object arg7,
        final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12, final Object arg13,
        final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
      collect(iRequester, iLevel, iMessage, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9);
    }

    @Override
    public void log(final Object iRequester, final Level iLevel, final String iMessage, final Throwable iException, final String context,
        final Object... args) {
      collect(iRequester, iLevel, iMessage, args);
    }

    // The lines of the recorder only: a background thread of another test may log while this one runs
    private void collect(final Object requester, final Level level, final String message, final Object... args) {
      if (requester != OptimizerFailures.class)
        return;
      if (level == Level.WARNING)
        warnings.add(String.format(message, args));
      else if (level == Level.FINE)
        fineLines.add(String.format(message, args));
    }

    @Override
    public void flush() {
    }
  }
}
