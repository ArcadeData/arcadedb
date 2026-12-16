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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.UnknownProcedureException;
import com.arcadedb.function.CypherBuiltinFunctions;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.agg.ApocAggregates;
import com.arcadedb.function.agg.CollectDistinctFunction;
import com.arcadedb.function.agg.CollectFunction;
import com.arcadedb.function.agg.CypherAvgFunction;
import com.arcadedb.function.agg.CypherMaxFunction;
import com.arcadedb.function.agg.CypherMinFunction;
import com.arcadedb.function.agg.CypherSumFunction;
import com.arcadedb.function.agg.DistinctAggregationWrapper;
import com.arcadedb.function.agg.PercentileContFunction;
import com.arcadedb.function.agg.PercentileDiscFunction;
import com.arcadedb.function.coll.HeadFunction;
import com.arcadedb.function.coll.LastFunction;
import com.arcadedb.function.coll.RangeFunction;
import com.arcadedb.function.coll.SizeFunction;
import com.arcadedb.function.coll.TailFunction;
import com.arcadedb.function.convert.ToBooleanFunction;
import com.arcadedb.function.convert.ToBooleanListFunction;
import com.arcadedb.function.convert.ToFloatFunction;
import com.arcadedb.function.convert.ToFloatListFunction;
import com.arcadedb.function.convert.ToIntegerFunction;
import com.arcadedb.function.convert.ToIntegerListFunction;
import com.arcadedb.function.convert.ToStringFunction;
import com.arcadedb.function.convert.ToStringListFunction;
import com.arcadedb.function.convert.ValueTypeFunction;
import com.arcadedb.function.cypher.CustomFunctionAdapter;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.function.cypher.CypherFunctionHelper.Clock;
import com.arcadedb.function.cypher.CypherNumericAggregateBridge;
import com.arcadedb.function.cypher.LoadCSVFileFunction;
import com.arcadedb.function.cypher.LoadCSVLineNumberFunction;
import com.arcadedb.function.cypher.SQLFunctionBridge;
import com.arcadedb.function.geo.CypherDistanceFunction;
import com.arcadedb.function.geo.CypherPointDistanceFunction;
import com.arcadedb.function.geo.CypherPointFunction;
import com.arcadedb.function.geo.PointWithinBBoxFunction;
import com.arcadedb.function.graph.ElementIdFunction;
import com.arcadedb.function.graph.EndNodeFunction;
import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.function.graph.KeysFunction;
import com.arcadedb.function.graph.LabelsFunction;
import com.arcadedb.function.graph.LengthFunction;
import com.arcadedb.function.graph.NodesFunction;
import com.arcadedb.function.graph.PropertiesFunction;
import com.arcadedb.function.graph.RelationshipsFunction;
import com.arcadedb.function.graph.StartNodeFunction;
import com.arcadedb.function.graph.TypeFunction;
import com.arcadedb.function.math.ConstantFunction;
import com.arcadedb.function.math.IsNaNFunction;
import com.arcadedb.function.math.AbsFunction;
import com.arcadedb.function.math.MathBinaryFunction;
import com.arcadedb.function.math.MathUnaryFunction;
import com.arcadedb.function.math.RandFunction;
import com.arcadedb.function.math.RoundFunction;
import com.arcadedb.function.math.SignFunction;
import com.arcadedb.function.misc.CoalesceFunction;
import com.arcadedb.function.misc.ExistsFunction;
import com.arcadedb.function.misc.IsEmptyFunction;
import com.arcadedb.function.misc.NullIfFunction;
import com.arcadedb.function.misc.OrNullFunction;
import com.arcadedb.function.misc.RandomUuidFunction;
import com.arcadedb.function.misc.ReverseFunction;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.function.sql.geo.SQLFunctionGeoDistance;
import com.arcadedb.function.temporal.DateConstructorFunction;
import com.arcadedb.function.temporal.DateTimeConstructorFunction;
import com.arcadedb.function.temporal.DateTimeFromEpochFunction;
import com.arcadedb.function.temporal.DateTimeFromEpochMillisFunction;
import com.arcadedb.function.temporal.DateTimeTruncateFunction;
import com.arcadedb.function.temporal.DateTruncateFunction;
import com.arcadedb.function.temporal.DurationBetweenFunction;
import com.arcadedb.function.temporal.DurationConstructorFunction;
import com.arcadedb.function.temporal.DurationInDaysFunction;
import com.arcadedb.function.temporal.DurationInMonthsFunction;
import com.arcadedb.function.temporal.DurationInSecondsFunction;
import com.arcadedb.function.temporal.LocalDateTimeConstructorFunction;
import com.arcadedb.function.temporal.LocalDateTimeTruncateFunction;
import com.arcadedb.function.temporal.LocalTimeConstructorFunction;
import com.arcadedb.function.temporal.LocalTimeTruncateFunction;
import com.arcadedb.function.temporal.TimeConstructorFunction;
import com.arcadedb.function.temporal.TimeTruncateFunction;
import com.arcadedb.function.temporal.TimestampFunction;
import com.arcadedb.function.text.CharLengthFunction;
import com.arcadedb.function.text.FormatFunction;
import com.arcadedb.function.text.IsNormalizedFunction;
import com.arcadedb.function.text.LTrimFunction;
import com.arcadedb.function.text.LeftFunction;
import com.arcadedb.function.text.NormalizeFunction;
import com.arcadedb.function.text.RTrimFunction;
import com.arcadedb.function.text.ReplaceFunction;
import com.arcadedb.function.text.RightFunction;
import com.arcadedb.function.text.ToLowerFunction;
import com.arcadedb.function.text.ToUpperFunction;
import com.arcadedb.function.vector.VectorCreateFunction;
import com.arcadedb.function.vector.VectorDimensionCountFunction;
import com.arcadedb.function.vector.VectorDistanceCosineFunction;
import com.arcadedb.function.vector.VectorDistanceEuclideanFunction;
import com.arcadedb.function.vector.VectorDistanceFunction;
import com.arcadedb.function.vector.VectorDistanceManhattanFunction;
import com.arcadedb.function.vector.VectorNormFunction;
import com.arcadedb.function.vector.VectorSimilarityCosineFunction;
import com.arcadedb.function.vector.VectorSimilarityEuclideanFunction;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.opencypher.ast.CallClause;
import com.arcadedb.query.opencypher.ast.ConditionalStatement;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.UnionStatement;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;
import com.arcadedb.query.opencypher.parser.FunctionValidator;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.executor.SQLFunction;

import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;

/**
 * Factory for Cypher functions.
 * Provides a bridge between Cypher function names and ArcadeDB SQL functions.
 * Also implements Cypher-specific functions that don't have SQL equivalents.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class CypherFunctionFactory {
  private static final String SQL_PREFIX = "sql.";
  // THE AGGREGATIONS BRIDGED TO A SQL FUNCTION THAT WOULD ADD THE ELEMENTS OF A LIST OR MAP OPERAND: IN CYPHER THAT OPERAND IS A
  // TYPE ERROR, AS IN avg() AND NEO4J (ISSUE #13516). THE VALUE IS THE ACCEPTED DOMAIN, PHRASED FOR THE ERROR MESSAGE
  private static final Map<String, String> NUMERIC_AGGREGATE_DOMAINS = Map.of(//
      "sum", "an INTEGER, a FLOAT or a DURATION",//
      "stdev", CypherFunctionHelper.NUMERIC_DOMAIN,//
      "stdevp", CypherFunctionHelper.NUMERIC_DOMAIN,//
      "stdev_samp", CypherFunctionHelper.NUMERIC_DOMAIN,//
      "stdev_pop", CypherFunctionHelper.NUMERIC_DOMAIN);

  private final DefaultSQLFunctionFactory sqlFunctionFactory;
  private final Map<String, String>       cypherToSqlMapping;

  public CypherFunctionFactory(final DefaultSQLFunctionFactory sqlFunctionFactory) {
    this.sqlFunctionFactory = sqlFunctionFactory;
    this.cypherToSqlMapping = createFunctionMapping();
  }

  /**
   * Returns the underlying SQL function factory.
   */
  public DefaultSQLFunctionFactory getSQLFunctionFactory() {
    return sqlFunctionFactory;
  }

  /**
   * Create a mapping from Cypher function names to SQL function names.
   * Many functions have the same name, but some need mapping.
   */
  private Map<String, String> createFunctionMapping() {
    final Map<String, String> mapping = new HashMap<>();

    // Direct mappings (same name in Cypher and SQL)
    // Math functions
    mapping.put("abs", "abs");
    mapping.put("ceil", "ceil");
    mapping.put("floor", "floor");
    mapping.put("round", "round");
    mapping.put("sqrt", "sqrt");
    // rand() is handled as Cypher-specific (returns float 0.0-1.0)

    // Aggregation functions
    mapping.put("count", "count");
    // sum is handled as Cypher-specific: an INTEGER total past the long range is a long overflow, not a DECIMAL (issue #12993)
    // avg is handled as Cypher-specific (always returns Double, matching Neo4j)
    // min/max handled as Cypher-specific to support mixed-type comparison
    mapping.put("stdev", "stddev");
    mapping.put("stdevp", "stddevp");
    // Aliases for stdev/stdevp
    mapping.put("stdev_samp", "stddev");
    mapping.put("stdev_pop", "stddevp");

    // String functions - need to check if SQL has these
    mapping.put("toupper", "upper");
    mapping.put("tolower", "lower");
    // trim and replace are handled as Cypher-specific functions

    // Date/Time functions
    // Note: timestamp() is handled as Cypher-specific (returns millis since epoch, not a date object)

    // Cypher-specific functions (no SQL equivalent, handled specially)
    // id(), labels(), type(), keys(), properties(), startNode(), endNode()
    // nodes(), relationships(), length() (for paths)

    return mapping;
  }

  /**
   * Check if a function is available (either as SQL function or Cypher-specific).
   */
  public boolean hasFunction(final String cypherFunctionName) {
    final String functionName = cypherFunctionName.toLowerCase(Locale.ROOT);

    // Check for sql. prefix - explicit SQL function access
    if (functionName.startsWith(SQL_PREFIX)) {
      final String sqlFunctionName = functionName.substring(SQL_PREFIX.length());
      return sqlFunctionFactory.hasFunction(sqlFunctionName);
    }

    // Check CypherFunctionRegistry for namespaced functions (text.*, map.*, util.*, date.*, etc.)
    if (CypherFunctionRegistry.hasFunction(functionName)) {
      return true;
    }

    // Check Cypher-specific functions
    if (isCypherSpecificFunction(functionName)) {
      return true;
    }

    // Note: Custom functions (library.function pattern) cannot be checked here
    // because we don't have database access. They will be validated during getFunctionExecutor().

    // Check if we have a mapping to SQL
    if (cypherToSqlMapping.containsKey(functionName)) {
      final String sqlFunctionName = cypherToSqlMapping.get(functionName);
      return sqlFunctionFactory.hasFunction(sqlFunctionName);
    }

    // Try direct lookup in SQL functions
    return sqlFunctionFactory.hasFunction(functionName);
  }

  /**
   * Whether a call of the NAMESPACED function {@code lowercaseName} ({@code vector.sum}, {@code sql.vector.sum}) with
   * {@code argumentCount} arguments aggregates, because the function it resolves to says so. The resolution is
   * {@link #getFunctionExecutor}'s, minus the Cypher-specific functions, whose aggregates the caller lists by name.
   * <p>
   * It is asked while the query is still an AST, because the planner decides what aggregates by walking it: an aggregate it
   * does not know is called once per row and answers a NULL for each (issue #9768). An undotted name is never asked, since a
   * Cypher function can mean something else than the SQL function of the same name ({@code last(list)} is scalar here and an
   * aggregate there).
   */
  public static boolean isNamespacedAggregation(final String lowercaseName, final int argumentCount) {
    if (lowercaseName.indexOf('.') < 1 || CypherBuiltinFunctions.isBuiltin(lowercaseName))
      return false;

    final String sqlFunctionName;
    if (lowercaseName.startsWith(SQL_PREFIX))
      sqlFunctionName = lowercaseName.substring(SQL_PREFIX.length());
    else {
      // apoc.agg.* aggregate as in APOC, where agg.* of the same name are scalar functions over a list (issue #12102)
      if (isApocAggregate(lowercaseName))
        return true;
      final StatelessFunction registryFunction = CypherFunctionRegistry.get(lowercaseName);
      if (registryFunction != null)
        return registryFunction.aggregateResults();
      sqlFunctionName = lowercaseName;
    }

    final DefaultSQLFunctionFactory factory = DefaultSQLFunctionFactory.getInstance();
    if (!factory.hasFunction(sqlFunctionName))
      return false;

    try {
      final SQLFunction function = factory.getFunctionInstance(sqlFunctionName);
      // A function registered as an instance is the one every query shares: it is asked as it is and never reconfigured from
      // here. A class-registered one (the stateful aggregates) is a fresh instance of ours, configured as the bridge does it:
      // whether some SQL functions aggregate depends on their arguments (sum(a) does, sum(a, b) does not), and the values are
      // irrelevant to that decision
      if (factory.isSharedInstance(sqlFunctionName))
        return function.aggregateResults();

      final Object[] placeholders = new Object[argumentCount];
      Arrays.fill(placeholders, "dummy");
      return function.config(placeholders).aggregateResults();
    } catch (final RuntimeException e) {
      // a function that validates its arguments in config() refuses the placeholders. It is not an aggregation as far as the
      // planner can tell, and the call reports the real error when it is configured with its real arguments.
      // CypherFunctionResolutionTest.Issue9768CypherDottedAggregate sweeps the registry so that a registered function that does this fails a test
      LogManager.instance().log(CypherFunctionFactory.class, Level.FINE,
          "Function '%s' refused the probe configuration, so it is not planned as an aggregation: %s", sqlFunctionName, e.getMessage());
      return false;
    }
  }

  /**
   * Get a function executor for the given Cypher function name.
   */
  public StatelessFunction getFunctionExecutor(final String cypherFunctionName) {
    return getFunctionExecutor(cypherFunctionName, false);
  }

  /**
   * Get a function executor for a Cypher function with optional DISTINCT handling.
   *
   * @param cypherFunctionName the function name
   * @param distinct           true if DISTINCT keyword was used
   */
  public StatelessFunction getFunctionExecutor(final String cypherFunctionName, final boolean distinct) {
    final String functionName = cypherFunctionName.toLowerCase(Locale.ROOT);

    // Handle sql. prefix - explicit SQL function access
    if (functionName.startsWith(SQL_PREFIX)) {
      final String sqlFunctionName = functionName.substring(SQL_PREFIX.length());
      if (sqlFunctionFactory.hasFunction(sqlFunctionName)) {
        final SQLFunction sqlFunction = sqlFunctionFactory.getFunctionInstance(sqlFunctionName);
        return new SQLFunctionBridge(sqlFunction, cypherFunctionName);
      }
      throw FunctionValidator.unknownFunction(cypherFunctionName);
    }

    // apoc.agg.*: a new aggregator for each group, with APOC's semantics (issue #12102)
    if (isApocAggregate(functionName)) {
      final StatelessFunction aggregate = ApocAggregates.create(functionName);
      return distinct ? new DistinctAggregationWrapper(aggregate) : aggregate;
    }

    // Check CypherFunctionRegistry for namespaced functions (text.*, map.*, util.*, date.*, etc.)
    final StatelessFunction registryFunction = CypherFunctionRegistry.get(functionName);
    if (registryFunction != null) {
      return registryFunction;
    }

    // Handle Cypher-specific functions
    if (isCypherSpecificFunction(functionName)) {
      return createCypherSpecificExecutor(functionName, distinct);
    }

    // Get SQL function (either mapped or direct) - checked BEFORE custom functions
    // so that registered SQL functions (e.g., vector.magnitude) are found
    final String sqlFunctionName = cypherToSqlMapping.getOrDefault(functionName, functionName);
    if (sqlFunctionFactory.hasFunction(sqlFunctionName)) {
      final SQLFunction sqlFunction = sqlFunctionFactory.getFunctionInstance(sqlFunctionName);
      final String numericDomain = NUMERIC_AGGREGATE_DOMAINS.get(functionName);
      final SQLFunctionBridge bridge = numericDomain != null ?
          new CypherNumericAggregateBridge(sqlFunction, functionName, numericDomain) :
          new SQLFunctionBridge(sqlFunction, functionName);
      if (distinct && bridge.aggregateResults())
        return new DistinctAggregationWrapper(bridge);
      return bridge;
    }

    // Check for custom functions (library.function pattern) - checked AFTER SQL functions
    if (functionName.contains(".")) {
      final StatelessFunction customFunction = getOrCreateCustomFunctionAdapter(functionName);
      if (customFunction != null)
        return customFunction;
    }

    throw FunctionValidator.unknownFunction(cypherFunctionName);
  }

  /**
   * Whether {@code lowercaseName} is one of APOC's aggregating {@code apoc.agg.*} functions, unless an application registered a
   * function of its own under the name (issue #12102).
   */
  public static boolean isApocAggregate(final String lowercaseName) {
    return lowercaseName.startsWith(ApocAggregates.PREFIX) && ApocAggregates.isAggregate(lowercaseName)
        && CypherFunctionRegistry.isBuiltInOrUnregistered(lowercaseName);
  }

  /**
   * Refuses a statement calling a namespaced function that neither a built-in nor a user-defined function of
   * {@code database} answers, before anything of it runs: Neo4j's {@code Unknown function '...'} syntax error, naming it as
   * written, which is what an unknown PLAIN function already gets at parse time. The parse cannot decide a namespaced name,
   * since only the database knows its function libraries, so the name used to reach the execution and fail there as a
   * server error, and only once a row called it (issue #11115).
   *
   * @param namespacedFunctionCalls the calls the parse could not answer with a built-in
   *                                ({@code ParsedQuery.namespacedFunctionCalls()}), as written
   */
  public void checkNamespacedFunctionsResolve(final List<String> namespacedFunctionCalls, final Database database) {
    for (int i = 0; i < namespacedFunctionCalls.size(); i++) {
      final String name = namespacedFunctionCalls.get(i);
      if (!hasFunction(name) && !CustomFunctionAdapter.exists(database.getSchema(), name))
        throw FunctionValidator.unknownFunction(name);
    }
  }

  /**
   * Refuses a statement whose {@code CALL} names a procedure that nothing answers, as {@code CallStep} refuses it once a row
   * reaches the call: Neo4j's {@code ProcedureNotFound}, naming it as written. Neo4j resolves the name while it plans, so the
   * refusal does not wait for a row: an {@code EXPLAIN} runs nothing (issue #13721), and a misspelt name after a {@code MATCH}
   * that finds nothing used to read as "no data" (issue #13919). It also keeps a dotted name that is simply unknown from being
   * refused as the write it might have been, a {@code DEFINE FUNCTION} whose body writes (issues #6418, #13564).
   * <p>
   * The names are collected once per parse ({@link #collectCalledProcedures}, carried by {@code ParsedQuery.calledProcedures()}),
   * so a statement with no {@code CALL} costs one size test per execution. They are resolved on every execution, since a
   * user-defined function can be defined or dropped after the parse. The resolution is the chain of
   * {@code CallStep.executeCall}: a registered procedure, a registered function, the SQL function the name spells in full or
   * behind the {@code sql.} prefix, then a user-defined function of {@code database}: a built-in is always the one a call by
   * its name runs.
   *
   * @param calledProcedures the procedure names of every {@code CALL} of the statement, as written
   */
  public void checkCalledProceduresResolve(final List<String> calledProcedures, final Database database) {
    for (int i = 0; i < calledProcedures.size(); i++) {
      final String name = calledProcedures.get(i);
      if (!answersCall(name, database))
        throw new UnknownProcedureException(name, "Unknown procedure/function: " + name);
    }
  }

  /**
   * The same for a statement that was not parsed with its names collected, such as the body of an {@code EXISTS},
   * {@code COUNT} or {@code COLLECT} subquery the parse is about to refuse as a possible write (issue #13808).
   */
  public void checkCalledProceduresResolve(final CypherStatement statement, final Database database) {
    checkCalledProceduresResolve(collectCalledProcedures(statement), database);
  }

  /**
   * The procedure names of every {@code CALL} of {@code statement}, as written, without duplicates, in the order they are
   * met: the statement's own calls, the ones of every statement nested in it ({@code CALL { ... }} subqueries and
   * {@code EXISTS}/{@code COUNT}/{@code COLLECT} subquery expressions, at any depth) and of the branches of a UNION or a
   * conditional query. Empty, and shared, for a statement that calls none. A clause bound to its procedure by the AST, not by
   * name, is left out: nothing can make it unknown.
   */
  public static List<String> collectCalledProcedures(final CypherStatement statement) {
    final Set<String> names = new LinkedHashSet<>();
    collectCalledProcedures(statement, names);
    return names.isEmpty() ? List.of() : List.copyOf(names);
  }

  private static void collectCalledProcedures(final CypherStatement statement, final Set<String> names) {
    if (statement instanceof UnionStatement union) {
      final List<CypherStatement> queries = union.getQueries();
      for (int i = 0; i < queries.size(); i++)
        collectCalledProcedures(queries.get(i), names);
      return;
    }
    if (statement instanceof ConditionalStatement conditional) {
      final List<CypherStatement> branches = conditional.getAllBranches();
      for (int i = 0; i < branches.size(); i++)
        collectCalledProcedures(branches.get(i), names);
      return;
    }

    collectOwnCalls(statement, names);

    // Every statement nested in this one, at any depth: a CALL { ... } body, and the body of an EXISTS / COUNT / COLLECT
    // subquery expression wherever it is written (a WHERE, a projection, an argument), which no clause list shows. The walk
    // is the one every "wherever it appears" check of the parse goes through (issue #13721)
    CypherExpressionWalker.walk(statement, new CypherExpressionWalker.Visitor() {
      @Override
      public void visit(final Expression expression) {
        // only the nested statements matter
      }

      @Override
      public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement nested) {
        if (nested instanceof ConditionalStatement) {
          // the walk does not open a conditional query's branches
          collectCalledProcedures(nested, names);
          return null;
        }
        // a UNION's own calls are its branches', which the walk enters one by one
        if (!(nested instanceof UnionStatement))
          collectOwnCalls(nested, names);
        return this;
      }
    });
  }

  private static void collectOwnCalls(final CypherStatement statement, final Set<String> names) {
    final List<CallClause> calls = statement.getCallClauses();
    for (int i = 0; i < calls.size(); i++) {
      final CallClause call = calls.get(i);
      // a clause that carries its procedure itself, not by a name the registry looks up (the SEARCH clause, issue #10776),
      // always answers: its name is no registry's
      if (call.resolveProcedure() != null && CypherProcedureRegistry.get(call.getProcedureName()) == null)
        continue;
      names.add(call.getProcedureName());
    }
  }

  private boolean answersCall(final String name, final Database database) {
    if (CypherProcedureRegistry.get(name) != null)
      return true;
    if (CypherFunctionRegistry.get(name) != null)
      return true;
    // in the order CallStep.executeCall resolves them: the SQL function before a user-defined one
    if (sqlFunctionFactory.hasFunction(name.regionMatches(true, 0, SQL_PREFIX, 0, SQL_PREFIX.length()) ?
        name.substring(SQL_PREFIX.length()) :
        name))
      return true;
    return CustomFunctionAdapter.exists(database.getSchema(), name);
  }

  private StatelessFunction getOrCreateCustomFunctionAdapter(final String functionName) {
    // Parse library.function
    final int dotIndex = functionName.lastIndexOf('.');
    if (dotIndex <= 0 || dotIndex >= functionName.length() - 1)
      return null;

    final String libraryName = functionName.substring(0, dotIndex);
    final String simpleName = functionName.substring(dotIndex + 1);

    // Create adapter (it will do lazy schema lookup on execute each time)
    // Not cached to avoid stale references when databases are dropped/recreated
    return new CustomFunctionAdapter(libraryName, simpleName);
  }

  /**
   * Check if this is a Cypher-specific function (not available in SQL).
   * <p>
   * The name list is {@link CypherBuiltinFunctions}, shared with {@code SimpleCypherStatement}'s parse-time
   * read-only classification (issue #6418), which needs the same "is this name closed and pure" answer without
   * being able to reach this executor-layer class.
   */
  private boolean isCypherSpecificFunction(final String functionName) {
    return CypherBuiltinFunctions.isBuiltin(functionName);
  }

  /**
   * The openCypher {@code sum()}: an integral total past the {@code long} range is a {@code long overflow} (issue #12993), and a
   * LIST or MAP operand is a type error, as for the other numeric aggregations (issue #13516), so it goes through the same bridge
   * with the domain of {@link #NUMERIC_AGGREGATE_DOMAINS}.
   */
  private static StatelessFunction createCypherSum(final boolean distinct) {
    final StatelessFunction sum = new CypherNumericAggregateBridge(new CypherSumFunction(), "sum",
        NUMERIC_AGGREGATE_DOMAINS.get("sum"));
    return distinct ? new DistinctAggregationWrapper(sum) : sum;
  }

  /**
   * Create executor for Cypher-specific functions.
   *
   * @param functionName the function name (lowercase)
   * @param distinct     true if DISTINCT keyword was used (for aggregation functions)
   */
  private StatelessFunction createCypherSpecificExecutor(final String functionName, final boolean distinct) {
    return switch (functionName) {
      // Math functions
      case "rand" -> new RandFunction();
      case "randomuuid" -> new RandomUuidFunction();
      case "sign" -> new SignFunction();
      case "ceil" -> new MathUnaryFunction("ceil", Math::ceil);
      case "ceiling" -> new MathUnaryFunction("ceiling", Math::ceil);
      case "floor" -> new MathUnaryFunction("floor", Math::floor);
      case "abs" -> new AbsFunction();
      case "sqrt" -> new MathUnaryFunction("sqrt", Math::sqrt);
      case "round" -> new RoundFunction();
      case "isnan" -> new IsNaNFunction();
      case "cosh" -> new MathUnaryFunction("cosh", Math::cosh);
      case "sinh" -> new MathUnaryFunction("sinh", Math::sinh);
      case "tanh" -> new MathUnaryFunction("tanh", Math::tanh);
      case "cot" -> new MathUnaryFunction("cot", v -> Math.cos(v) / Math.sin(v));
      case "coth" -> new MathUnaryFunction("coth", v -> Math.cosh(v) / Math.sinh(v));
      case "pi" -> new ConstantFunction("pi", Math.PI);
      case "e" -> new ConstantFunction("e", Math.E);
      // Trigonometric functions
      case "acos" -> new MathUnaryFunction("acos", Math::acos);
      case "asin" -> new MathUnaryFunction("asin", Math::asin);
      case "atan" -> new MathUnaryFunction("atan", Math::atan);
      case "atan2" -> new MathBinaryFunction("atan2", Math::atan2);
      case "cos" -> new MathUnaryFunction("cos", Math::cos);
      case "sin" -> new MathUnaryFunction("sin", Math::sin);
      case "tan" -> new MathUnaryFunction("tan", Math::tan);
      case "degrees" -> new MathUnaryFunction("degrees", Math::toDegrees);
      case "radians" -> new MathUnaryFunction("radians", Math::toRadians);
      case "haversin" -> new MathUnaryFunction("haversin", v -> (1.0 - Math.cos(v)) / 2.0);
      // Logarithmic functions
      case "exp" -> new MathUnaryFunction("exp", Math::exp);
      // ln() is an alias of log(), but each keeps its own name so a type error echoes the one the client wrote (#5484).
      case "log" -> new MathUnaryFunction("log", Math::log);
      case "ln" -> new MathUnaryFunction("ln", Math::log);
      case "log10" -> new MathUnaryFunction("log10", Math::log10);
      // General functions
      case "coalesce" -> new CoalesceFunction();
      // Graph functions
      case "id" -> new IdFunction();
      case "elementid" -> new ElementIdFunction();
      case "labels" -> new LabelsFunction();
      case "type" -> new TypeFunction();
      case "keys" -> new KeysFunction();
      case "properties" -> new PropertiesFunction();
      case "startnode" -> new StartNodeFunction();
      case "endnode" -> new EndNodeFunction();
      // Path functions
      case "nodes" -> new NodesFunction();
      case "relationships" -> new RelationshipsFunction();
      case "length", "path_length" -> new LengthFunction();
      // List functions
      case "size" -> new SizeFunction();
      case "head" -> new HeadFunction();
      case "tail" -> new TailFunction();
      case "last" -> new LastFunction();
      case "range" -> new RangeFunction();
      // Predicate functions
      case "isempty" -> new IsEmptyFunction();
      case "exists" -> new ExistsFunction();
      // String functions
      case "left" -> new LeftFunction();
      case "right" -> new RightFunction();
      case "reverse" -> new ReverseFunction();
      case "split" -> new CypherSplitFunction();
      case "substring" -> new CypherSubstringFunction();
      case "tolower", "lower" -> new ToLowerFunction();
      case "toupper", "upper" -> new ToUpperFunction();
      case "ltrim" -> new LTrimFunction();
      case "rtrim" -> new RTrimFunction();
      case "trim", "btrim" -> new CypherTrimFunction();
      case "replace" -> new ReplaceFunction();
      // charLength is the camel-case spelling Neo4j 5 uses; the underscored and dotted forms were already here.
      case "char.length", "character.length", "char_length", "character_length", "charlength" -> new CharLengthFunction();
      case "normalize" -> new NormalizeFunction();
      case "isnormalized" -> new IsNormalizedFunction();
      // Type conversion functions
      case "tostring" -> new ToStringFunction();
      case "tointeger" -> new ToIntegerFunction();
      case "tofloat" -> new ToFloatFunction();
      case "toboolean" -> new ToBooleanFunction();
      case "tostringornull" -> new OrNullFunction("toStringOrNull", new ToStringFunction());
      case "tointegerornull" -> new OrNullFunction("toIntegerOrNull", new ToIntegerFunction());
      case "tofloatornull" -> new OrNullFunction("toFloatOrNull", new ToFloatFunction());
      case "tobooleanornull" -> new OrNullFunction("toBooleanOrNull", new ToBooleanFunction());
      // List conversion functions
      case "tobooleanlist" -> new ToBooleanListFunction();
      case "tofloatlist" -> new ToFloatListFunction();
      case "tointegerlist" -> new ToIntegerListFunction();
      case "tostringlist" -> new ToStringListFunction();
      // Scalar functions
      case "nullif" -> new NullIfFunction();
      case "valuetype" -> new ValueTypeFunction();
      // Aggregation functions
      case "avg" -> distinct ? new DistinctAggregationWrapper(new CypherAvgFunction()) : new CypherAvgFunction();
      case "sum" -> createCypherSum(distinct);
      case "collect", "collect_list" -> distinct ? new CollectDistinctFunction() : new CollectFunction();
      case "min" -> distinct ? new DistinctAggregationWrapper(new CypherMinFunction()) : new CypherMinFunction();
      case "max" -> distinct ? new DistinctAggregationWrapper(new CypherMaxFunction()) : new CypherMaxFunction();
      case "percentiledisc", "percentile_disc" ->
          distinct ? new DistinctAggregationWrapper(new PercentileDiscFunction(), 1) : new PercentileDiscFunction();
      case "percentilecont", "percentile_cont" ->
          distinct ? new DistinctAggregationWrapper(new PercentileContFunction(), 1) : new PercentileContFunction();
      // stdev/stdevp are SQL functions, not Cypher-specific
      // Temporal functions
      case "timestamp" -> new TimestampFunction();
      // Temporal format function
      case "format" -> new FormatFunction();
      // LOAD CSV context functions
      case "file" -> new LoadCSVFileFunction();
      case "linenumber" -> new LoadCSVLineNumberFunction();
      // Vector similarity functions
      case "vector.similarity.cosine" -> new VectorSimilarityCosineFunction();
      case "vector.similarity.euclidean" -> new VectorSimilarityEuclideanFunction();
      // Vector construction and distance functions
      case "vector", "vector.create" -> new VectorCreateFunction();
      case "vector.distance.manhattan" -> new VectorDistanceManhattanFunction();
      case "vector.distance.cosine" -> new VectorDistanceCosineFunction();
      case "vector.dimension.count", "vector_dimension_count" -> new VectorDimensionCountFunction();
      case "vector.distance" -> new VectorDistanceFunction();
      // Vector distance functions
      case "vector.distance.euclidean" -> new VectorDistanceEuclideanFunction();
      // Vector norm function
      case "vector.norm" -> new VectorNormFunction();
      // Geo-spatial functions
      case "point" -> new CypherPointFunction();
      // Neo4j's old name of point.distance() for two points (issue #12604), the SQL geo.distance for every other form
      case "distance" -> new CypherDistanceFunction(
          new SQLFunctionBridge(sqlFunctionFactory.getFunctionInstance(SQLFunctionGeoDistance.NAME), "distance"));
      case "point.withinbbox" -> new PointWithinBBoxFunction();
      case "point.distance" -> new CypherPointDistanceFunction();
      // Temporal constructor functions
      case "date" -> new DateConstructorFunction();
      case "localtime", "local_time" -> new LocalTimeConstructorFunction();
      case "time", "zoned_time" -> new TimeConstructorFunction();
      case "localdatetime", "local_datetime" -> new LocalDateTimeConstructorFunction();
      case "datetime", "zoned_datetime" -> new DateTimeConstructorFunction();
      case "duration" -> new DurationConstructorFunction();
      // Temporal truncation functions
      case "date.truncate" -> new DateTruncateFunction();
      case "localtime.truncate" -> new LocalTimeTruncateFunction();
      case "time.truncate" -> new TimeTruncateFunction();
      case "localdatetime.truncate" -> new LocalDateTimeTruncateFunction();
      case "datetime.truncate" -> new DateTimeTruncateFunction();
      // Temporal epoch functions
      case "datetime.fromepoch" -> new DateTimeFromEpochFunction();
      case "datetime.fromepochmillis" -> new DateTimeFromEpochMillisFunction();
      // Duration calculation functions
      case "duration.between", "duration_between" -> new DurationBetweenFunction();
      case "duration.inmonths" -> new DurationInMonthsFunction();
      case "duration.indays" -> new DurationInDaysFunction();
      case "duration.inseconds" -> new DurationInSecondsFunction();
      // Temporal clock functions (aliases for no-arg constructors). X.statement answers the statement's pinned instant,
      // X.transaction the transaction's (issue #13852), X.realtime reads the wall clock at each evaluation (issue #13853)
      case "date.statement" -> new DateConstructorFunction();
      case "date.transaction" -> new DateConstructorFunction(Clock.TRANSACTION);
      case "date.realtime" -> new DateConstructorFunction(Clock.REALTIME);
      case "localtime.statement" -> new LocalTimeConstructorFunction();
      case "localtime.transaction" -> new LocalTimeConstructorFunction(Clock.TRANSACTION);
      case "localtime.realtime" -> new LocalTimeConstructorFunction(Clock.REALTIME);
      case "time.statement" -> new TimeConstructorFunction();
      case "time.transaction" -> new TimeConstructorFunction(Clock.TRANSACTION);
      case "time.realtime" -> new TimeConstructorFunction(Clock.REALTIME);
      case "localdatetime.statement" -> new LocalDateTimeConstructorFunction();
      case "localdatetime.transaction" -> new LocalDateTimeConstructorFunction(Clock.TRANSACTION);
      case "localdatetime.realtime" -> new LocalDateTimeConstructorFunction(Clock.REALTIME);
      case "datetime.statement" -> new DateTimeConstructorFunction();
      case "datetime.transaction" -> new DateTimeConstructorFunction(Clock.TRANSACTION);
      case "datetime.realtime" -> new DateTimeConstructorFunction(Clock.REALTIME);
      default -> throw new CommandExecutionException("Cypher function not implemented: " + functionName);
    };
  }
}
