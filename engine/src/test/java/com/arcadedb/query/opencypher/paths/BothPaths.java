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
package com.arcadedb.query.opencypher.paths;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.executor.CypherExecutionPlan;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.opencypher.planner.CypherExecutionPlanner;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs one openCypher query on both execution paths and compares the rows (#15724): the legacy step path, by a planner whose
 * optimizer has no plan, and the optimizer path, by the ordinary planner. Each move of a shape from the legacy steps to the
 * optimizer (#15593) is proven with {@link #assertBothPathsAgree}, before the legacy step is deleted.
 * <p>
 * Both runs share the caller's transaction, if any. A query the optimizer does not plan answers {@link Verdict#NOT_OPTIMIZED}, so a
 * pin test cannot pass by comparing the legacy path with itself.
 */
public final class BothPaths {
  /** Set while this thread runs a comparison: the plans the harness builds are not the statements of the test run. */
  private static final ThreadLocal<Boolean> COMPARING = ThreadLocal.withInitial(() -> false);

  private static final long NO_BUDGET = -1;

  private BothPaths() {
  }

  /** Whether this thread is running a comparison, whose plans a {@link ShadowObserver} does not count. */
  static boolean isComparing() {
    return COMPARING.get();
  }

  /**
   * Fails unless the two paths return the same rows ({@link Verdict#AGREE}, or {@link Verdict#COUNT_ONLY} under SKIP/LIMIT), or
   * refuse the query alike ({@link Verdict#BOTH_FAILED}).
   */
  public static void assertBothPathsAgree(final Database database, final String query, final Map<String, Object> parameters) {
    final Outcome outcome = compare((DatabaseInternal) database, query, parameters);
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isIn(Verdict.AGREE, Verdict.COUNT_ONLY, Verdict.BOTH_FAILED);
  }

  public static Outcome compare(final DatabaseInternal database, final String query, final Map<String, Object> parameters) {
    return compare(database, query, parameters, NO_BUDGET);
  }

  /**
   * {@link #compare(DatabaseInternal, String, Map)}, each path stopped once it has run {@code budgetMillis}: a path that does is
   * reported as {@link Verdict#OPTIMIZER_TIMEOUT} or {@link Verdict#LEGACY_TIMEOUT}. Shadow mode needs it, because the legacy path
   * is far slower than the optimizer on some shapes on purpose (a WHERE false over a cross product, #15432).
   */
  public static Outcome compare(final DatabaseInternal database, final String query, final Map<String, Object> parameters,
      final long budgetMillis) {
    final Map<String, Object> params = parameters != null ? parameters : Map.of();
    final CypherStatement statement = new Cypher25AntlrParser().parse(query);
    return compare(database, statement, params, query,
        new CypherExecutionPlanner(database, statement, params, OpenCypherQueryEngine.getExpressionEvaluator(), query), budgetMillis);
  }

  /** {@link #compare(DatabaseInternal, String, Map)} with the planner of the optimizer path given: a test feeds it another one. */
  static Outcome compare(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
      final String query, final CypherExecutionPlanner optimizerPlanner) {
    return compare(database, statement, parameters, query, optimizerPlanner, NO_BUDGET);
  }

  private static Outcome compare(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
      final String query, final CypherExecutionPlanner optimizerPlanner, final long budgetMillis) {
    final boolean outermost = !COMPARING.get();
    COMPARING.set(true);
    try {
      return run(database, statement, parameters, query, optimizerPlanner, budgetMillis);
    } finally {
      if (outermost)
        COMPARING.set(false);
    }
  }

  private static Outcome run(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
      final String query, final CypherExecutionPlanner optimizerPlanner, final long budgetMillis) {
    List<Map<String, Object>> optimized = null;
    RuntimeException optimizerFailure = null;
    try {
      final CypherExecutionPlan plan = optimizerPlanner.createExecutionPlan(database.getConfiguration());
      if (plan.getPhysicalPlan() == null)
        return new Outcome(Verdict.NOT_OPTIMIZED, "");
      optimized = rows(plan, budget(database, budgetMillis));
    } catch (final TimeoutException e) {
      return new Outcome(Verdict.OPTIMIZER_TIMEOUT, e.getMessage());
    } catch (final RuntimeException e) {
      optimizerFailure = e;
    }

    // The legacy path runs even when the optimizer path threw: a refusal (a security check, a type error) must be the same on both
    List<Map<String, Object>> legacy = null;
    RuntimeException legacyFailure = null;
    try {
      legacy = rows(new LegacyPlanner(database, statement, parameters, OpenCypherQueryEngine.getExpressionEvaluator(), query)
          .createExecutionPlan(database.getConfiguration()), budget(database, budgetMillis));
    } catch (final TimeoutException e) {
      return new Outcome(Verdict.LEGACY_TIMEOUT, e.getMessage());
    } catch (final RuntimeException e) {
      legacyFailure = e;
    }

    if (optimizerFailure != null && legacyFailure != null)
      return optimizerFailure.getClass() == legacyFailure.getClass() ?
          new Outcome(Verdict.BOTH_FAILED, optimizerFailure.toString()) :
          new Outcome(Verdict.MISMATCH, "optimizer threw " + optimizerFailure + ", legacy threw " + legacyFailure);
    if (optimizerFailure != null)
      return new Outcome(Verdict.OPTIMIZER_FAILED, optimizerFailure + "; legacy answered " + legacy.size() + " rows");
    if (legacyFailure != null)
      return new Outcome(Verdict.LEGACY_FAILED, legacyFailure + "; optimizer answered " + optimized.size() + " rows");

    return RowComparison.compare(legacy, optimized, statement.getOrderByClause() != null, comparesCountsOnly(statement));
  }

  /**
   * Whether only the row counts of the two paths can be compared: a SKIP or a LIMIT keeps whichever rows a path met first, and with
   * an ORDER BY too, the rows tied on its keys may be cut differently by each path.
   */
  static boolean comparesCountsOnly(final CypherStatement statement) {
    return statement.getSkip() != null || statement.getLimit() != null;
  }

  /** The context that carries the budget of one path to the plan, null (a top-level statement) without one. */
  private static CommandContext budget(final DatabaseInternal database, final long budgetMillis) {
    if (budgetMillis < 0)
      return null;
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setCommandDeadline(System.currentTimeMillis() + budgetMillis, "the budget of a both-paths comparison", false);
    return context;
  }

  private static List<Map<String, Object>> rows(final CypherExecutionPlan plan, final CommandContext budget) {
    final List<Map<String, Object>> rows = new ArrayList<>();
    try (final ResultSet resultSet = plan.execute(budget)) {
      while (resultSet.hasNext()) {
        final Result result = resultSet.next();
        final Map<String, Object> row = new HashMap<>();
        for (final String name : result.getPropertyNames())
          row.put(name, result.getProperty(name));
        rows.add(row);
      }
    }
    return rows;
  }

  /** The legacy path: the optimizer has no plan, for the statement and for each branch of a UNION. */
  private static final class LegacyPlanner extends CypherExecutionPlanner {
    private final DatabaseInternal    database;
    private final Map<String, Object> parameters;

    private LegacyPlanner(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
        final ExpressionEvaluator evaluator, final String query) {
      super(database, statement, parameters, evaluator, query);
      this.database = database;
      this.parameters = parameters;
    }

    @Override
    protected PhysicalPlan optimize() {
      return null;
    }

    @Override
    protected CypherExecutionPlanner branchPlanner(final CypherStatement branch) {
      return new LegacyPlanner(database, branch, parameters, OpenCypherQueryEngine.getExpressionEvaluator(), null);
    }
  }
}
