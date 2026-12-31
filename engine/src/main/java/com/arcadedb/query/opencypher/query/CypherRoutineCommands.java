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
package com.arcadedb.query.opencypher.query;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.function.CypherBuiltinFunctions;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.FunctionDefinition;
import com.arcadedb.function.FunctionLibraryDefinition;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.agg.ApocAggregates;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.query.opencypher.ast.CypherShowRoutinesStatement;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.parser.FunctionValidator;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.SQLFunction;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * {@code SHOW PROCEDURES} and {@code SHOW FUNCTIONS} answered from what is registered (issue #13541): {@link CypherProcedureRegistry}
 * for the procedures, and for the functions the hard-coded Cypher ones ({@link CypherBuiltinFunctions} and the plain names
 * {@link FunctionValidator} accepts), {@link CypherFunctionRegistry} and the function libraries of the database. Every transport
 * answers the same, and a client that asks the server whether a procedure exists
 * ({@code SHOW PROCEDURES YIELD name WHERE name = 'db.labels'}) is told what is there.
 * <p>
 * The columns are Neo4j's, in its order: a bare {@code SHOW} answers the default ones and a {@code YIELD} reaches all of them. What
 * the registries do not know is {@code null} rather than made up: the category of a function, the declared type of an argument.
 * A name the engine resolves under the {@code apoc.} prefix is listed under that name too, since that is how a client that probes
 * for APOC asks.
 */
public final class CypherRoutineCommands {
  static final List<String> PROCEDURE_DEFAULT_COLUMNS = List.of("name", "description", "mode", "worksOnSystem");
  static final List<String> PROCEDURE_ALL_COLUMNS     = List.of("name", "description", "mode", "worksOnSystem", "signature",
      "argumentDescription", "returnDescription", "admin", "rolesExecution", "rolesBoostedExecution", "isDeprecated", "deprecatedBy",
      "option");
  static final List<String> FUNCTION_DEFAULT_COLUMNS  = List.of("name", "category", "description");
  static final List<String> FUNCTION_ALL_COLUMNS      = List.of("name", "category", "description", "signature", "isBuiltIn",
      "argumentDescription", "returnDescription", "aggregating", "rolesExecution", "rolesBoostedExecution", "isDeprecated",
      "deprecatedBy");

  private static final String APOC_PREFIX = "apoc.";
  // Neo4j's spelling of the functions it spells in camel case. The engine matches names lower-cased, so only these need a table
  private static final Map<String, String> CANONICAL_NAMES = canonicalNames("duration.inDays", "duration.inMonths",
      "duration.inSeconds", "elementId", "endNode", "isEmpty", "isNaN", "nullIf", "percentileCont", "percentileDisc",
      "point.withinBBox", "randomUUID", "startNode", "toBoolean", "toBooleanList", "toBooleanOrNull", "toFloat", "toFloatList",
      "toFloatOrNull", "toInteger", "toIntegerList", "toIntegerOrNull", "toLower", "toString", "toStringList", "toStringOrNull",
      "toUpper", "valueType", "stDev", "stDevP");

  private CypherRoutineCommands() {
  }

  static ResultSet execute(final DatabaseInternal database, final CypherShowRoutinesStatement statement, final String query,
      final Map<String, Object> parameters) {
    final ShowCommandTail.Table untailed = table(database, statement, ShowCommandTail.hasTail(query));
    final ShowCommandTail.Table table = ShowCommandTail.apply(database, query, untailed.fields(), untailed.rows(), parameters,
        untailed.defaultFields());
    final InternalResultSet resultSet = new InternalResultSet();
    for (final List<Object> row : table.rows()) {
      final ResultInternal result = new ResultInternal();
      for (int i = 0; i < table.fields().size(); i++)
        result.setProperty(table.fields().get(i), i < row.size() ? row.get(i) : null);
      resultSet.add(result);
    }
    return resultSet;
  }

  /**
   * The table a {@code SHOW PROCEDURES} / {@code SHOW FUNCTIONS} command produces before its {@code YIELD}/{@code WHERE} tail is
   * applied, or null when the command is not one of them. For a wire protocol that serves the {@code SHOW} commands itself and
   * applies the tail on its own, so it reports the columns even when no row comes back.
   */
  public static ShowCommandTail.Table untailedTable(final DatabaseInternal database, final String query) {
    final String stripped = OpenCypherQueryEngine.stripLeadingComments(query);
    // asked of the text as it is: no copy of the query is lower-cased and no regular expression is run to find out it is not a SHOW
    if (stripped.length() < 5 || !stripped.regionMatches(true, 0, "show", 0, 4) || !Character.isWhitespace(stripped.charAt(4)))
      return null;
    final CypherStatement parsed;
    try {
      parsed = database.getCypherStatementCache().getAsWritten(stripped).statement().statement();
    } catch (final CommandParsingException e) {
      // not ours to report: the caller runs it as a query, where the command fails with the parse error any other client gets
      return null;
    }
    if (!(parsed instanceof CypherShowRoutinesStatement show))
      return null;
    return table(database, show, ShowCommandTail.hasTail(stripped));
  }

  private static ShowCommandTail.Table table(final DatabaseInternal database, final CypherShowRoutinesStatement statement,
      final boolean allColumns) {
    if (statement.getKind() == CypherShowRoutinesStatement.Kind.PROCEDURES)
      return new ShowCommandTail.Table(allColumns ? PROCEDURE_ALL_COLUMNS : PROCEDURE_DEFAULT_COLUMNS, procedureRows(allColumns),
          PROCEDURE_DEFAULT_COLUMNS);
    return new ShowCommandTail.Table(allColumns ? FUNCTION_ALL_COLUMNS : FUNCTION_DEFAULT_COLUMNS,
        functionRows(database, statement.getFunctionFilter(), allColumns), FUNCTION_DEFAULT_COLUMNS);
  }

  // ----------------------------------------------------------------------------------------------------------------- PROCEDURES

  private static List<List<Object>> procedureRows(final boolean allColumns) {
    final Map<String, CypherProcedure> byName = new TreeMap<>(Comparator.comparing((String n) -> n.toLowerCase(Locale.ROOT))
        .thenComparing(Comparator.naturalOrder()));
    // Every procedure under its own name first, and only then the apoc. names the engine resolves: a procedure registered under an
    // apoc. name is that name's, and the namesake it would otherwise be resolved to must not describe it
    final Collection<CypherProcedure> procedures = CypherProcedureRegistry.getAllProcedures();
    for (final CypherProcedure procedure : procedures)
      byName.putIfAbsent(procedure.getName(), procedure);
    final Set<String> registered = CypherProcedureRegistry.getProcedureNames();
    for (final CypherProcedure procedure : procedures) {
      final String alias = apocAliasOf(procedure.getName());
      if (alias != null && !registered.contains(alias.toLowerCase(Locale.ROOT)))
        byName.putIfAbsent(alias, procedure);
    }

    final List<List<Object>> rows = new ArrayList<>(byName.size());
    for (final Map.Entry<String, CypherProcedure> entry : byName.entrySet()) {
      final CypherProcedure procedure = entry.getValue();
      final String mode = procedure.isSchemaProcedure() ? "SCHEMA" : procedure.isWriteProcedure() ? "WRITE" : "READ";
      final String name = entry.getKey();
      if (!allColumns) {
        rows.add(Arrays.asList(name, descriptionOf(procedure), mode, false));
        continue;
      }
      final List<Map<String, Object>> returned = new ArrayList<>();
      final List<String> signatureColumns = new ArrayList<>();
      for (final String field : procedure.getYieldFields()) {
        returned.add(described(field, "ANY"));
        signatureColumns.add(field + " :: ANY");
      }
      // the registry knows how many arguments a procedure takes, not what they are called or what type they are
      final String signature = name + (procedure.getMaxArgs() == 0 ? "()" : "(...)") + " :: ("
          + String.join(", ", signatureColumns) + ")";
      rows.add(Arrays.asList(name, descriptionOf(procedure), mode, false, signature, List.of(), returned, false, null, null, false,
          null, Map.of("deprecated", false)));
    }
    return rows;
  }

  // ------------------------------------------------------------------------------------------------------------------ FUNCTIONS

  private static List<List<Object>> functionRows(final DatabaseInternal database, final CypherShowRoutinesStatement.FunctionFilter filter,
      final boolean allColumns) {
    final Map<String, List<Object>> byName = new TreeMap<>(Comparator.comparing((String n) -> n.toLowerCase(Locale.ROOT))
        .thenComparing(Comparator.naturalOrder()));

    if (filter != CypherShowRoutinesStatement.FunctionFilter.USER_DEFINED) {
      // The hard-coded Cypher functions, and every plain name the parser accepts (FunctionValidator refuses any other): that adds the
      // ones the engine runs through the SQL bridge (count, sum, stDev, stDevP and the stdev_samp / stdev_pop aliases)
      final Set<String> builtIns = new TreeSet<>(CypherBuiltinFunctions.getNames());
      builtIns.addAll(FunctionValidator.getKnownFunctionNames());
      for (final String lowerName : builtIns) {
        final String name = CANONICAL_NAMES.getOrDefault(lowerName, lowerName);
        byName.putIfAbsent(name,
            functionRow(name, null, name + "(...)", true, FunctionValidator.isAggregationFunction(lowerName), allColumns));
      }
    }

    if (filter != CypherShowRoutinesStatement.FunctionFilter.BUILT_IN) {
      // The functions of the registry are the ones ArcadeDB adds to the language, as APOC does on Neo4j: not built in
      // Every function under its own name first, and only then the apoc. names the engine resolves: a function registered under
      // an apoc. name is that name's (apoc.date.format follows APOC, date.format does not), so the row of apoc.date.format must
      // not be described by date.format, whichever the registry happens to hand out first
      final Collection<StatelessFunction> functions = CypherFunctionRegistry.getAllFunctions();
      for (final StatelessFunction function : functions)
        byName.putIfAbsent(function.getName(), registeredFunctionRow(function.getName(), function, allColumns));
      final Set<String> registered = CypherFunctionRegistry.getFunctionNames();
      for (final StatelessFunction function : functions) {
        final String alias = apocAliasOf(function.getName());
        if (alias == null || registered.contains(alias.toLowerCase(Locale.ROOT)))
          continue;
        // described by what the name runs as: apoc.agg.median is APOC's aggregate, agg.median the scalar function over a list
        final StatelessFunction runs = CypherFunctionFactory.isApocAggregate(alias.toLowerCase(Locale.ROOT)) ?
            ApocAggregates.create(alias) :
            function;
        byName.putIfAbsent(alias, registeredFunctionRow(alias, runs, allColumns));
      }

      // The functions the database defines (DEFINE FUNCTION), resolved last as a call resolves them: a name a function above or a SQL
      // function answers first is that one's
      final DefaultSQLFunctionFactory sqlFunctions = DefaultSQLFunctionFactory.getInstance();
      for (final FunctionLibraryDefinition<?> library : database.getSchema().getFunctionLibraries())
        for (final FunctionDefinition function : library.getFunctions()) {
          final String name = library.getName() + "." + function.getName();
          final String lowerName = name.toLowerCase(Locale.ROOT);
          if (CypherFunctionRegistry.hasFunction(lowerName) || CypherFunctionFactory.isApocAggregate(lowerName)
              || sqlFunctions.hasFunction(lowerName))
            continue;
          byName.putIfAbsent(name, functionRow(name, null, name + "(...)", false, false, allColumns));
        }

      // The SQL functions, which a call reaches under the sql. prefix (RETURN sql.abs(-1)): last, as the prefix is an explicit way in
      // and no name above starts with it
      for (final String sqlName : new TreeSet<>(sqlFunctions.getFunctionNames())) {
        // No description and no syntax: a SQL function describes itself from the parameters it is configured with for one call, and
        // asked unconfigured it throws. Whether it aggregates depends on them too (sql.max(x) does, sql.max(x, y) does not), so it is
        // asked as the call of one argument, the form the aggregates are written in
        final SQLFunction function = sqlFunctions.getFunctionInstance(sqlName);
        function.config(new Object[] { 0 });
        final String name = "sql." + sqlName;
        byName.putIfAbsent(name, functionRow(name, null, name + "(...)", false, function.aggregateResults(), allColumns));
      }
    }
    return new ArrayList<>(byName.values());
  }

  private static List<Object> registeredFunctionRow(final String name, final StatelessFunction function, final boolean allColumns) {
    return functionRow(name, function.getDescription(), function.getSyntax(), false, function.aggregateResults(), allColumns);
  }

  private static List<Object> functionRow(final String name, final String description, final String signature, final boolean builtIn,
      final boolean aggregating, final boolean allColumns) {
    // Neo4j answers a text for the description and the returned type of every function, and the neo4j JDBC driver puts them in a Map.of()
    // (a null there is a NullPointerException in prepareCall): a function that has none answers an empty description and the type ANY
    final String text = description == null ? "" : description;
    if (!allColumns)
      return Arrays.asList(name, null, text);
    return Arrays.asList(name, null, text, signature, builtIn, List.of(), "ANY", aggregating, null, null, false, null);
  }

  // --------------------------------------------------------------------------------------------------------------------- HELPERS

  private static String descriptionOf(final CypherProcedure procedure) {
    final String description = procedure.getDescription();
    return description == null ? "" : description;
  }

  /**
   * The {@code apoc.} name the engine resolves a registered routine under besides its own, or null when it has none: a name that
   * is an {@code apoc.} one already, and the {@code db.} and {@code dbms.} ones, which are Neo4j's own and have no APOC namesake.
   */
  private static String apocAliasOf(final String name) {
    final String lowerName = name.toLowerCase(Locale.ROOT);
    if (lowerName.startsWith(APOC_PREFIX) || lowerName.startsWith("db.") || lowerName.startsWith("dbms."))
      return null;
    return APOC_PREFIX + name;
  }

  private static Map<String, Object> described(final String name, final String type) {
    final Map<String, Object> description = new LinkedHashMap<>();
    description.put("name", name);
    description.put("description", "");
    description.put("isDeprecated", false);
    description.put("type", type);
    return description;
  }

  private static Map<String, String> canonicalNames(final String... names) {
    final Map<String, String> byLowerCase = new HashMap<>();
    for (final String name : names)
      byLowerCase.put(name.toLowerCase(Locale.ROOT), name);
    return Map.copyOf(byLowerCase);
  }
}
