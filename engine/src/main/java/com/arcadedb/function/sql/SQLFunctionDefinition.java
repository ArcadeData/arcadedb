package com.arcadedb.function.sql;/*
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

import com.arcadedb.database.Database;
import com.arcadedb.database.UserCodeNesting;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.function.FunctionDefinition;
import com.arcadedb.function.FunctionMemberWithCreator;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.StatementLengthLimit;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.parser.Statement;

import java.util.*;

/**
 * SQL implementation of a function. To define the function, pass the function name, code and optional parameters in the constructor.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class SQLFunctionDefinition extends FunctionMemberWithCreator implements FunctionDefinition {
  /** How many functions can call one another before the one at the bottom is taken to write: a chain no real library holds. */
  private static final int MAX_CALL_DEPTH = 16;

  private static final Statement[] NO_STATEMENTS = new Statement[0];

  private final Database database;
  private final String   functionName;
  private final String   implementation;
  private final String[] parameterNames;

  /** The statements of the body, parsed the first time a statement that calls the function is classified. */
  private volatile Statement[] body;

  /**
   * Creates the function with its name, implementation in form of text and optional parameters.
   *
   * @param functionName   Name of the function
   * @param implementation Implementation code as string
   * @param parameterNames Names of the parameters
   */
  public SQLFunctionDefinition(final Database database, final String functionName, final String implementation, final String... parameterNames) {
    this.database = database;
    this.functionName = functionName;
    this.implementation = implementation;
    this.parameterNames = parameterNames;
  }

  @Override
  public String getName() {
    return functionName;
  }

  public String getImplementation() {
    return implementation;
  }

  public String[] getParameters() {
    return parameterNames;
  }

  /**
   * Adds to {@code operations} what running this function does other than read, the operation types its statements declare and
   * those of the functions they call in turn, so that a statement that calls it is classified by what it runs and not by the call
   * alone. {@code inProgress} holds the functions being classified above this one: a function that is already in it adds nothing
   * more, and a chain longer than {@link #MAX_CALL_DEPTH} is taken to write.
   */
  void addWritesTo(final EnumSet<OperationType> operations, final List<SQLFunctionDefinition> inProgress) {
    if (inProgress.size() >= MAX_CALL_DEPTH) {
      operations.add(OperationType.CREATE);
      operations.add(OperationType.UPDATE);
      operations.add(OperationType.DELETE);
      return;
    }
    for (final SQLFunctionDefinition function : inProgress)
      if (function == this)
        return;

    inProgress.add(this);
    try {
      for (final Statement statement : body()) {
        boolean declared = false;
        for (final OperationType type : statement.getOperationTypes())
          if (type != OperationType.READ) {
            operations.add(type);
            declared = true;
          }
        // A statement that is not idempotent and declares no operation of its own is taken to write records
        if (!declared && !statement.isIdempotent()) {
          operations.add(OperationType.CREATE);
          operations.add(OperationType.UPDATE);
          operations.add(OperationType.DELETE);
        }
        SQLLibraryFunctionWrites.addTo(database, statement.getDottedFunctionNames(), operations, inProgress);
      }
    } finally {
      inProgress.removeLast();
    }
  }

  /**
   * The statements of the body. None for a body that does not parse, which fails when it is called before it runs anything. Two
   * threads that find it unset both parse the same text and store equal results, so the race is harmless.
   */
  private Statement[] body() {
    Statement[] result = body;
    if (result == null) {
      try {
        final List<Statement> statements = StatementLengthLimit.allowing(implementation,
            () -> new SQLAntlrParser(database).parseScript(implementation));
        result = statements == null ? NO_STATEMENTS : statements.toArray(NO_STATEMENTS);
      } catch (final CommandSQLParsingException e) {
        result = NO_STATEMENTS;
      }
      body = result;
    }
    return result;
  }

  @Override
  public Object execute(final Object... parameters) {
    // Bind parameters to a Map with their names. A declared parameter the call omits is bound to null: optional by design, and
    // bound, so the body is not refused for a placeholder with no value (issue #11098)
    final Map<String, Object> paramMap = new HashMap<>();
    if (parameterNames != null) {
      for (int i = 0; i < parameterNames.length; i++)
        paramMap.put(parameterNames[i], i < parameters.length ? parameters[i] : null);
    }

    // The rows of the body are held in a list, so they are under the element cap like any other sub-plan materialised (issue #10080)
    final List<Result> rows;
    final int outerNesting = UserCodeNesting.enter(database, "SQL function", functionName);
    // for the whole execution: the statements of the body are parsed on the way, see StatementLengthLimit.allow
    final long outerLength = StatementLengthLimit.allow(implementation.length());
    try {
      rows = OperationHeapLimit.of(database, "SQL function '" + functionName + "'")
          .materialize(database.command("sqlscript", implementation, paramMap));
    } finally {
      StatementLengthLimit.restore(outerLength);
      UserCodeNesting.exit(outerNesting);
    }

    if (rows.isEmpty())
      return null;
    if (rows.size() == 1)
      return extractResult(rows.getFirst());

    // The list is ours and nothing else holds it: the rows are replaced by what they stand for in place, instead of copying them
    // into a second list for every call of a function that is often called per row
    @SuppressWarnings("unchecked") final List<Object> values = (List<Object>) (List<?>) rows;
    for (int i = 0; i < rows.size(); i++)
      values.set(i, extractResult(rows.get(i)));
    return values;
  }

  private static Object extractResult(Object first) {
    if (first instanceof Result result) {
      if (result.isElement())
        first = result.toElement();
      else if (result.isProjection()) {
        final Set<String> properties = result.getPropertyNames();
        if (properties.size() == 1)
          first = result.getProperty(properties.iterator().next());
      }
    }
    return first;
  }
}
