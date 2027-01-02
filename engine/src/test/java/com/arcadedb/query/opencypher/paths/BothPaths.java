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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DeferredExistenceChecks;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.UnionStatement;
import com.arcadedb.query.opencypher.ast.WithClause;
import com.arcadedb.query.opencypher.executor.CypherExecutionPlan;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.opencypher.planner.CypherExecutionPlanner;
import com.arcadedb.query.opencypher.planner.MatchSegment;
import com.arcadedb.query.opencypher.planner.SubqueryBodyPlanner;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Pattern;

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

  /** What may stand between two tokens: blanks and comments. */
  private static final String BLANK = "(?:\\s|/\\*(?s:.*?)\\*/|//[^\\n]*\\n)*";

  /** A subquery with a body of its own. A pattern written without MATCH counts: EXISTS { (a)-->(b) }. */
  static final Pattern HAS_BODY = Pattern.compile("(?i)\\b(CALL|EXISTS|COUNT|COLLECT)" + BLANK + "(\\([^)]*\\)" + BLANK + ")?\\{");

  private static final Pattern HAS_COLLECT_BODY = Pattern.compile("(?i)\\bCOLLECT" + BLANK + "\\{");

  /** How many pairs of tied nodes a comparison of shadow mode tries: only the nodes the statement creates can be tied there. */
  private static final int MAX_PAIRS_ROLLED_BACK = 20;

  private BothPaths() {
  }

  /** The plan of the statement on the legacy steps, not told to a {@link ShadowObserver}: the statement is no work of the engine. */
  static CypherExecutionPlan planOnTheSteps(final DatabaseInternal database, final CypherStatement statement,
      final Map<String, Object> parameters, final String query) {
    final boolean outermost = !COMPARING.get();
    COMPARING.set(true);
    try {
      return new LegacyPlanner(database, statement, parameters, OpenCypherQueryEngine.getExpressionEvaluator(), query)
          .createExecutionPlan(database.getConfiguration());
    } finally {
      if (outermost)
        COMPARING.set(false);
    }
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

  /**
   * Fails unless the two paths return the same rows and leave the same graph ({@link Verdict#AGREE}, or {@link Verdict#COUNT_ONLY}
   * under SKIP/LIMIT, which excuses the rows and never the graph), or refuse the statement alike and leave the graph as it was
   * ({@link Verdict#BOTH_FAILED}).
   */
  public static void assertBothPathsWriteAlike(final Consumer<Database> fixture, final String query,
      final Map<String, Object> parameters) {
    final Outcome outcome = compareWrites(fixture, query, parameters);
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isIn(Verdict.AGREE, Verdict.COUNT_ONLY, Verdict.BOTH_FAILED);
  }

  /**
   * {@link #compare(DatabaseInternal, String, Map)} for a statement that writes: each path runs on a database of its own, built by
   * the fixture, in a transaction of its own that is committed at the end. The rows are compared as for a read, a record in them by
   * its place in the graph and the type and properties the row shows, not by its record ID, then the graphs the two paths left
   * ({@link GraphSnapshot}).
   * <p>
   * The fixture has to build the same graph each time, and commit it. The plan runs without the existence checks the engine defers to
   * the end of a statement, so a node created without a mandatory property fails at once.
   */
  public static Outcome compareWrites(final Consumer<Database> fixture, final String query, final Map<String, Object> parameters) {
    return compareWrites(fixture, fixture, query, parameters);
  }

  /**
   * {@link #compareWrites(Consumer, String, Map)} with a fixture for each path. Both build the same graph, and may differ in what
   * serves its reads: an index, an analytical view.
   */
  public static Outcome compareWrites(final Consumer<Database> optimizerFixture, final Consumer<Database> stepsFixture,
      final String query, final Map<String, Object> parameters) {
    final Map<String, Object> params = parameters != null ? parameters : Map.of();
    return compareWrites(optimizerFixture, stepsFixture, query, params, database -> new CypherExecutionPlanner(database,
        new Cypher25AntlrParser().parse(query), params, OpenCypherQueryEngine.getExpressionEvaluator(), query));
  }

  /** {@link #compareWrites(Consumer, String, Map)} with the planner of the optimizer path given: a test feeds it another one. */
  static Outcome compareWrites(final Consumer<Database> fixture, final String query, final Map<String, Object> parameters,
      final Function<DatabaseInternal, CypherExecutionPlanner> optimizerPlanner) {
    return compareWrites(fixture, fixture, query, parameters, optimizerPlanner);
  }

  private static Outcome compareWrites(final Consumer<Database> optimizerFixture, final Consumer<Database> stepsFixture,
      final String query, final Map<String, Object> parameters,
      final Function<DatabaseInternal, CypherExecutionPlanner> optimizerPlanner) {
    final boolean outermost = !COMPARING.get();
    COMPARING.set(true);
    try (final OwnDatabase optimizer = new OwnDatabase(optimizerFixture); final OwnDatabase legacy = new OwnDatabase(stepsFixture)) {
      return runWrites(optimizer, legacy, query, parameters, optimizerPlanner);
    } finally {
      if (outermost)
        COMPARING.set(false);
    }
  }

  private static Outcome runWrites(final OwnDatabase optimizer, final OwnDatabase legacy, final String query,
      final Map<String, Object> parameters, final Function<DatabaseInternal, CypherExecutionPlanner> optimizerPlanner) {
    final CypherStatement statement = new Cypher25AntlrParser().parse(query);
    final GraphSnapshot optimizerBefore = GraphSnapshot.of(optimizer.database);
    final GraphSnapshot legacyBefore = GraphSnapshot.of(legacy.database);
    final GraphSnapshot.Comparison before = new GraphSnapshot.Comparison(legacyBefore, optimizerBefore);
    if (!before.sameGraph())
      throw new IllegalArgumentException("the fixture does not build the same graph each time: " + before.difference());

    // The body of a subquery is planned as it runs, so a statement that has one is run to know (#15593)
    final Bodies bodies = new Bodies(false);
    final boolean[] planned = new boolean[1];
    final boolean ran = optimizer.run(optimizerPlanner, plan -> {
      planned[0] = isOptimized(optimizer.database, statement, parameters, query, plan);
      plan.withBodyPlanner(bodies);
      return planned[0] || HAS_BODY.matcher(query).find();
    });
    if (!ran || !planned[0] && !bodies.planned() && optimizer.failure == null)
      return new Outcome(Verdict.NOT_OPTIMIZED, "");
    legacy.run(database -> new LegacyPlanner(database, new Cypher25AntlrParser().parse(query), parameters,
        OpenCypherQueryEngine.getExpressionEvaluator(), query), plan -> true);

    final GraphSnapshot optimizerAfter = GraphSnapshot.of(optimizer.database);
    final GraphSnapshot legacyAfter = GraphSnapshot.of(legacy.database);
    if (optimizer.failure != null || legacy.failure != null) {
      final Outcome failures = compareFailures(optimizer.rows, optimizer.failure, legacy.rows, legacy.failure,
          () -> sameRefusal(optimizer.failure, optimizer.database, legacy.failure, legacy.database));
      if (failures.verdict() == Verdict.BOTH_FAILED && !(optimizerAfter.equals(optimizerBefore) && legacyAfter.equals(legacyBefore)))
        return new Outcome(Verdict.MISMATCH, "a refused statement changed the graph: " + failures.detail());
      return failures;
    }

    return compareWritten(statement, bodies.ordersTheListOf(query), before, legacy.rows, legacyAfter, optimizer.rows, optimizerAfter,
        GraphSnapshot.Comparison.MAX_PAIRS);
  }

  /** The verdict on the rows of the two paths and the graphs they left, each row told by the graph its path found and left. */
  private static Outcome compareWritten(final CypherStatement statement, final boolean listsOfBodiesAreOrdered,
      final GraphSnapshot.Comparison before,
      final List<Map<String, Object>> legacyRows, final GraphSnapshot legacyAfter, final List<Map<String, Object>> optimizedRows,
      final GraphSnapshot optimizerAfter, final int maxPairs) {
    final GraphSnapshot.Comparison after = new GraphSnapshot.Comparison(legacyAfter, optimizerAfter, maxPairs);
    final Outcome rows = RowComparison.compare(legacyRows, optimizedRows, statement.getOrderByClause() != null,
        comparesCountsOnly(statement), listsOfBodiesAreOrdered || listsAreOrdered(statement),
        record -> identity(after.inLegacy(record), before.inLegacy(record)),
        record -> identity(after.inOptimized(record), before.inOptimized(record)));
    if (rows.verdict() != Verdict.MISMATCH && !after.sameGraph())
      return new Outcome(Verdict.MISMATCH, "the graphs differ: " + after.difference());
    return rows;
  }

  /**
   * Compares a statement that writes on the database it is about to run on, and leaves the database as it was (shadow mode, #15799):
   * each path runs in a transaction of its own, opened beside the one of the caller, that is never committed. The rows and the graph
   * are read before the rollback and compared as in {@link #compareWrites(Consumer, String, Map)}, except that a record both paths
   * started from is told by its record ID. What only the commit would refuse, a duplicate key, is the same for both paths where the
   * graphs are.
   *
   * @param maxRecords how many nodes, and how many relationships, the graph may hold
   *
   * @throws NotComparableException when the statement would leave something behind, or the answers cannot be told apart
   */
  static Outcome compareWritesRolledBack(final DatabaseInternal database, final CypherStatement statement,
      final Map<String, Object> parameters, final String query, final long budgetMillis, final int maxRecords) {
    final Map<String, Object> params = parameters != null ? parameters : Map.of();
    return compareWritesRolledBack(database, statement, params, budgetMillis, maxRecords,
        target -> new CypherExecutionPlanner(target, statement, params, OpenCypherQueryEngine.getExpressionEvaluator(), query), query);
  }

  /** The same with the planner of the optimizer path given, made for the database it is to run on: a test feeds it another one. */
  static Outcome compareWritesRolledBack(final DatabaseInternal database, final CypherStatement statement,
      final Map<String, Object> parameters, final long budgetMillis, final int maxRecords,
      final Function<DatabaseInternal, CypherExecutionPlanner> optimizerPlanner, final String query) {
    final boolean outermost = !COMPARING.get();
    COMPARING.set(true);
    try (final Footprint footprint = new Footprint(database, false)) {
      final GraphSnapshot before = rolledBack(database, () -> snapshot(database, maxRecords));
      // Both paths run on a database that refuses to create a type. The steps go first: a statement they need one for is skipped
      final DatabaseInternal fixedSchema = FixedSchema.of(database);
      final Written legacy = runRolledBack(database, new LegacyPlanner(fixedSchema, statement, parameters,
          OpenCypherQueryEngine.getExpressionEvaluator(), query), new Bodies(true), statement, query, budgetMillis, maxRecords);
      final NotComparableException refused = CauseChain.find(legacy.failure, NotComparableException.class);
      if (refused != null)
        throw refused;
      final Written optimized = runRolledBack(database, optimizerPlanner.apply(fixedSchema), new Bodies(false), statement, query,
          budgetMillis, maxRecords);
      checkUnchanged(database, before, maxRecords, () -> compareRolledBack(statement, before, legacy, optimized));
      return compareRolledBack(statement, before, legacy, optimized);
    } finally {
      if (outermost)
        COMPARING.set(false);
    }
  }

  /** The verdict on what the two paths answered and left before their rollback. */
  private static Outcome compareRolledBack(final CypherStatement statement, final GraphSnapshot before, final Written legacy,
      final Written optimized) {
    if (optimized.failure instanceof TimeoutException)
      return new Outcome(Verdict.OPTIMIZER_TIMEOUT, optimized.failure.getMessage());
    if (legacy.failure instanceof TimeoutException)
      return new Outcome(Verdict.LEGACY_TIMEOUT, legacy.failure.getMessage());
    final NotComparableException refused = CauseChain.find(optimized.failure, NotComparableException.class);
    if (refused != null)
      return new Outcome(Verdict.MISMATCH, "only the optimizer: " + refused.getMessage());
    if (optimized.failure == null && !optimized.planned)
      return new Outcome(Verdict.NOT_OPTIMIZED, "");
    if (optimized.failure != null || legacy.failure != null)
      return compareFailures(optimized.rows, optimized.failure, legacy.rows, legacy.failure,
          () -> sameRefusal(optimized.failure, legacy.failure));
    if (optimized.tooLarge != null && legacy.tooLarge != null)
      throw legacy.tooLarge;
    // One path stayed within the cap, so the graphs differ
    if (optimized.tooLarge != null)
      return new Outcome(Verdict.MISMATCH, "the graphs differ: only the optimizer left " + optimized.tooLarge.getMessage());
    if (legacy.tooLarge != null)
      return new Outcome(Verdict.MISMATCH, "the graphs differ: only the steps left " + legacy.tooLarge.getMessage());
    return compareWritten(statement, optimized.listsOfBodiesAreOrdered, new GraphSnapshot.Comparison(before.knowing(before), before.knowing(before)), legacy.rows,
        legacy.graph.knowing(before), optimized.rows, optimized.graph.knowing(before), MAX_PAIRS_ROLLED_BACK);
  }

  /**
   * Refuses the comparison when the graph is not the one it started from. Another thread of the test may have written, or a path may
   * have left something behind: the two cannot be told apart, so the message holds what changed and what the paths compared as.
   */
  private static void checkUnchanged(final DatabaseInternal database, final GraphSnapshot before, final int maxRecords,
      final Supplier<Outcome> compared) {
    String changed;
    try {
      final GraphSnapshot after = rolledBack(database, () -> snapshot(database, maxRecords));
      if (before.equals(after))
        return;
      changed = new GraphSnapshot.Comparison(before.knowing(before), after.knowing(before), MAX_PAIRS_ROLLED_BACK).difference()
          .replace("only legacy", "only at the start").replace("only optimizer", "only at the end");
    } catch (final NotComparableException e) {
      changed = e.getMessage();
    }
    String paths;
    try {
      final Outcome outcome = compared.get();
      paths = outcome.verdict() + " " + outcome.detail();
    } catch (final NotComparableException e) {
      paths = e.reason() + " " + e.getMessage();
    }
    throw new NotComparableException(WriteSkip.GRAPH_CHANGED_MEANWHILE,
        "the graph is not the one the comparison started from: " + changed + "; the paths compared as " + paths);
  }

  /**
   * What a path answered and the graph its transaction held at the end, or what it threw. A graph over the cap is not kept:
   * {@code tooLarge} says so in its place.
   */
  private record Written(boolean planned, boolean listsOfBodiesAreOrdered, List<Map<String, Object>> rows, GraphSnapshot graph,
                         NotComparableException tooLarge, RuntimeException failure) {
  }

  private static Written runRolledBack(final DatabaseInternal database, final CypherExecutionPlanner planner, final Bodies bodies,
      final CypherStatement statement, final String query, final long budgetMillis, final int maxRecords) {
    // Both paths find the bucket at the same place, so that a message that names a created record is the same
    try (final Footprint footprint = new Footprint(database, true)) {
      return rolledBack(database, () -> run(database, planner, bodies, statement, query, budgetMillis, maxRecords));
    }
  }

  private static Written run(final DatabaseInternal database, final CypherExecutionPlanner planner, final Bodies bodies,
      final CypherStatement statement, final String query, final long budgetMillis, final int maxRecords) {
    final List<Map<String, Object>> rows = new ArrayList<>();
    final boolean planned;
    // As the engine runs a statement that writes: a mandatory property may be set by a later clause
    final DeferredExistenceChecks existence = DeferredExistenceChecks.open(database);
    try {
      final CypherExecutionPlan plan = planner.createExecutionPlan(database.getConfiguration()).withBodyPlanner(bodies);
      rows.addAll(rows(plan, budget(database, statement, budgetMillis)));
      // The body of a subquery is planned as it runs (#15593)
      planned = plan.getPhysicalPlan() != null || bodies.planned();
      if (existence != null)
        existence.check();
      rows.replaceAll(RowComparison::asRead);
    } catch (final RuntimeException e) {
      return new Written(false, false, null, null, null, e);
    } finally {
      if (existence != null)
        existence.close();
    }
    try {
      return new Written(planned, bodies.ordersTheListOf(query), rows, snapshot(database, maxRecords), null, null);
    } catch (final NotComparableException e) {
      if (e.reason() != WriteSkip.GRAPH_TOO_LARGE)
        throw e;
      return new Written(planned, bodies.ordersTheListOf(query), rows, null, e, null);
    }
  }

  /** The graph read as the owner of the database, whatever the user of the statement may read. */
  private static GraphSnapshot snapshot(final DatabaseInternal database, final int maxRecords) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(database.getDatabasePath());
    final SecurityDatabaseUser user = context.getCurrentUser();
    context.setCurrentUser(null);
    try {
      return GraphSnapshot.of(database, maxRecords);
    } catch (final ConcurrentModificationException e) {
      throw new NotComparableException(WriteSkip.GRAPH_CHANGED_MEANWHILE, e.getMessage());
    } finally {
      context.setCurrentUser(user);
    }
  }

  /** Runs in a transaction of its own, nested in the open one if any, that is rolled back. */
  private static <T> T rolledBack(final DatabaseInternal database, final Supplier<T> work) {
    final int levels = database.isTransactionActive() ? database.getNestedTransactions() : 0;
    database.begin();
    try {
      return work.get();
    } finally {
      while (database.isTransactionActive() && database.getNestedTransactions() > levels)
        database.rollback();
    }
  }

  /**
   * What stands for a record of a row when each path has a database of its own: its place in the graph the statement left, or for a
   * record it deleted, in the graph it found.
   */
  private static Object identity(final Object after, final Object before) {
    if (after != null)
      return after;
    return before != null ? List.of("deleted", before) : "created and deleted by the statement";
  }

  /**
   * The statement as the engine planned it, not as its text parses: a branch of a UNION or of a conditional query is planned on its
   * own, while its text is the whole statement (shadow mode).
   */
  static Outcome compare(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
      final String query, final long budgetMillis) {
    final Map<String, Object> params = parameters != null ? parameters : Map.of();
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
    final Bodies bodies = new Bodies(false);
    try {
      final CypherExecutionPlan plan = optimizerPlanner.createExecutionPlan(database.getConfiguration()).withBodyPlanner(bodies);
      final boolean planned = isOptimized(database, statement, parameters, query, plan);
      // The body of a subquery is planned as it runs, so a statement that has one is run to know (#15593)
      if (!planned && !HAS_BODY.matcher(query).find())
        return new Outcome(Verdict.NOT_OPTIMIZED, "");
      optimized = rows(plan, budget(database, statement, budgetMillis));
      if (!planned && !bodies.planned())
        return new Outcome(Verdict.NOT_OPTIMIZED, "");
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
          .createExecutionPlan(database.getConfiguration()), budget(database, statement, budgetMillis));
    } catch (final TimeoutException e) {
      return new Outcome(Verdict.LEGACY_TIMEOUT, e.getMessage());
    } catch (final RuntimeException e) {
      legacyFailure = e;
    }

    if (optimizerFailure != null || legacyFailure != null) {
      final RuntimeException ofOptimizer = optimizerFailure;
      final RuntimeException ofLegacy = legacyFailure;
      return compareFailures(optimized, ofOptimizer, legacy, ofLegacy, () -> sameRefusal(ofOptimizer, ofLegacy));
    }
    return RowComparison.compare(legacy, optimized, statement.getOrderByClause() != null, comparesCountsOnly(statement),
        listsAreOrdered(statement) || bodies.ordersTheListOf(query));
  }

  /** The outcome of two runs of which one or both threw: a path that did has a failure and no rows. */
  private static Outcome compareFailures(final List<Map<String, Object>> optimized, final RuntimeException optimizerFailure,
      final List<Map<String, Object>> legacy, final RuntimeException legacyFailure, final BooleanSupplier sameRefusal) {
    if (optimizerFailure != null && legacyFailure != null)
      return sameRefusal.getAsBoolean() ?
          new Outcome(Verdict.BOTH_FAILED, optimizerFailure.toString()) :
          new Outcome(Verdict.MISMATCH, "optimizer threw " + optimizerFailure + ", legacy threw " + legacyFailure);
    if (optimizerFailure != null)
      return new Outcome(Verdict.OPTIMIZER_FAILED, optimizerFailure + "; legacy answered " + legacy.size() + " rows");
    return new Outcome(Verdict.LEGACY_FAILED, legacyFailure + "; optimizer answered " + optimized.size() + " rows");
  }

  /**
   * Whether only the row counts of the two paths can be compared: a SKIP or a LIMIT keeps whichever rows a path met first, and with
   * an ORDER BY too, the rows tied on its keys may be cut differently by each path.
   */
  static boolean comparesCountsOnly(final CypherStatement statement) {
    if (statement instanceof UnionStatement union) {
      for (final CypherStatement branch : union.getQueries())
        if (comparesCountsOnly(branch))
          return true;
      return false;
    }
    if (statement.getSkip() != null || statement.getLimit() != null)
      return true;
    // A SKIP or a LIMIT of a WITH cuts the rows of the clauses after it the same way
    for (final ClauseEntry entry : statement.getClausesInOrder())
      if (entry.getType() == ClauseEntry.ClauseType.WITH) {
        final WithClause with = entry.getTypedClause();
        if (with.getSkip() != null || with.getLimit() != null)
          return true;
      }
    return false;
  }

  /** Whether the optimizer plans the statement, or for a UNION at least one of its branches. */
  private static boolean isOptimized(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
      final String query, final CypherExecutionPlan plan) {
    // A plan the statement does not run on would make the comparison one of the steps with themselves
    if (plan.getPhysicalPlan() != null) {
      if (!plan.runsPhysicalPlan())
        throw new IllegalStateException("The optimizer planned the statement, and it runs on the steps: " + query);
      return true;
    }
    if (!(statement instanceof UnionStatement union))
      return false;
    for (final CypherStatement branch : union.getQueries())
      if (new CypherExecutionPlanner(database, branch, parameters, OpenCypherQueryEngine.getExpressionEvaluator(), query).createExecutionPlan(
          database.getConfiguration()).getPhysicalPlan() != null)
        return true;
    return false;
  }

  /** Whether a list in the rows holds them in a defined order: only an ORDER BY of the statement, in a WITH or the RETURN, gives one. */
  static boolean listsAreOrdered(final CypherStatement statement) {
    if (statement instanceof UnionStatement union) {
      for (final CypherStatement branch : union.getQueries())
        if (!listsAreOrdered(branch))
          return false;
      return true;
    }
    if (statement.getOrderByClause() != null)
      return true;
    for (final ClauseEntry entry : statement.getClausesInOrder())
      if (entry.getType() == ClauseEntry.ClauseType.WITH && entry.<WithClause>getTypedClause().getOrderByClause() != null)
        return true;
    return false;
  }

  /**
   * Whether two failures are the same refusal: the engine wraps most of them in one exception class, so it is their root causes that
   * have to agree, class and message.
   */
  static boolean sameRefusal(final RuntimeException a, final RuntimeException b) {
    final Throwable rootA = rootCause(a);
    final Throwable rootB = rootCause(b);
    return rootA.getClass() == rootB.getClass() && Objects.equals(rootA.getMessage(), rootB.getMessage());
  }

  /**
   * The same for two failures of which each path had a database of its own: a duplicate key names the index of one bucket, whose name
   * ends in a number made up when the index is created. It is compared by its bucket, its type and its properties instead.
   */
  static boolean sameRefusal(final RuntimeException a, final Database databaseOfA, final RuntimeException b,
      final Database databaseOfB) {
    final Throwable rootA = rootCause(a);
    final Throwable rootB = rootCause(b);
    return rootA.getClass() == rootB.getClass() && Objects.equals(refusal(rootA, databaseOfA), refusal(rootB, databaseOfB));
  }

  private static String refusal(final Throwable root, final Database database) {
    if (!(root instanceof DuplicatedKeyException duplicate) || !database.getSchema().existsIndex(duplicate.getIndexName()))
      return root.getMessage();
    final Index index = database.getSchema().getIndexByName(duplicate.getIndexName());
    if (index instanceof TypeIndex)
      return root.getMessage();
    final String bucket = database.getSchema().getBucketById(index.getAssociatedBucketId()).getName();
    return root.getMessage().replace("'" + index.getName() + "'", bucket + " " + index.getTypeName() + index.getPropertyNames());
  }

  private static Throwable rootCause(final Throwable throwable) {
    Throwable root = throwable;
    while (root.getCause() != null && root.getCause() != root)
      root = root.getCause();
    return root;
  }

  /**
   * The context that carries the budget of one path to the plan, null (a top-level statement) without one. A plan given an outer
   * context runs as a nested one unless the context says otherwise, so it says what a top-level run of the statement would.
   */
  static BasicCommandContext budget(final DatabaseInternal database, final CypherStatement statement, final long budgetMillis) {
    if (budgetMillis < 0)
      return null;
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setCurrentRecordsOnly(statement.isReadOnly());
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

  /**
   * The bodies of the subqueries of one path (#15593), planned without the plan cache: the legacy path keeps every run of their MATCH
   * clauses on the steps, the optimizer path tells whether it planned one. A body is planned as it runs.
   */
  static final class Bodies extends SubqueryBodyPlanner {
    private final boolean legacy;
    private       boolean planned;
    private       boolean ordered;

    Bodies(final boolean legacy) {
      this.legacy = legacy;
    }

    /** Whether the optimizer planned a run of MATCH clauses of a body that ran. */
    boolean planned() {
      return planned;
    }

    /** Whether a body that ran has an ORDER BY, which gives the list a COLLECT { } of the query makes of it a defined order. */
    boolean ordersTheListOf(final String query) {
      return ordered && HAS_COLLECT_BODY.matcher(query).find();
    }

    @Override
    public PhysicalPlan plan(final DatabaseInternal database, final CypherStatement body, final Map<String, Object> parameters,
        final Set<String> seedNames, final boolean seedsGlobal, final boolean readsViews) {
      ordered |= listsAreOrdered(body);
      if (legacy)
        return PhysicalPlan.ofSegments(Map.of());
      return noted(planNow(database, body, parameters, seedNames, seedsGlobal, readsViews), body);
    }

    @Override
    public PhysicalPlan planCountPart(final DatabaseInternal database, final CypherStatement part, final Map<String, Object> parameters,
        final boolean readsViews) {
      return legacy ? PhysicalPlan.ofSegments(Map.of()) : noted(super.planCountPart(database, part, parameters, readsViews), part);
    }

    private PhysicalPlan noted(final PhysicalPlan plan, final CypherStatement body) {
      for (int i = 0; i < body.getClausesInOrder().size() && !planned; i++)
        planned = plan.getSegment(i) != null;
      return plan;
    }
  }

  /** The legacy path: the optimizer has no plan, for the statement, for each of its runs of MATCH clauses and for each branch of a UNION. */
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
    protected SubqueryBodyPlanner bodyPlanner() {
      return new Bodies(true);
    }

    @Override
    protected PhysicalPlan optimizeSegment(final MatchSegment segment) {
      return null;
    }

    @Override
    protected CypherExecutionPlanner branchPlanner(final CypherStatement branch) {
      return new LegacyPlanner(database, branch, parameters, OpenCypherQueryEngine.getExpressionEvaluator(), null);
    }
  }

  /** A database one path has for itself, built by the fixture and dropped at the end, and what the path answered on it. */
  private static final class OwnDatabase implements AutoCloseable {
    private final DatabaseInternal          database;
    private       List<Map<String, Object>> rows;
    private       RuntimeException          failure;

    private OwnDatabase(final Consumer<Database> fixture) {
      database = (DatabaseInternal) new DatabaseFactory("./target/databases/BothPaths-" + UUID.randomUUID()).create();
      try {
        fixture.accept(database);
      } catch (final RuntimeException | Error e) {
        close();
        throw e;
      }
    }

    /**
     * Runs the plan of the planner in a transaction, to the commit, and keeps its rows or its failure. False, with nothing run, when
     * the plan is not one to compare.
     */
    private boolean run(final Function<DatabaseInternal, CypherExecutionPlanner> planner, final Predicate<CypherExecutionPlan> compared) {
      database.begin();
      try {
        final CypherExecutionPlan plan = planner.apply(database).createExecutionPlan(database.getConfiguration());
        if (!compared.test(plan))
          return false;
        final List<Map<String, Object>> answered = new ArrayList<>();
        for (final Map<String, Object> row : rows(plan, null))
          answered.add(RowComparison.asRead(row));
        database.commit();
        rows = answered;
      } catch (final RuntimeException e) {
        failure = e;
      } finally {
        rollback();
      }
      return true;
    }

    private void rollback() {
      while (database.isTransactionActive())
        database.rollback();
    }

    @Override
    public void close() {
      rollback();
      database.drop();
    }
  }
}
