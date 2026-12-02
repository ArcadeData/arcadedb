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
package com.arcadedb.function.sql;

import com.arcadedb.database.Database;
import com.arcadedb.exception.UnknownFunctionException;
import com.arcadedb.function.FunctionDefinition;
import com.arcadedb.function.FunctionLibraryDefinition;
import com.arcadedb.function.polyglot.PolyglotFunctionDefinition;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.sql.executor.SqlAstInspector;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.schema.Schema;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * What the SQL functions of a function library do when a statement calls them. A call is a name in the statement; the body that
 * runs is not, so the classification of the statement (idempotent, schema change, operation types) has to add what the bodies
 * declare. It is asked of the database at each classification, never kept: a function can be defined again, and the statement that
 * calls it is cached.
 * <p>
 * A SQL body is read. A Cypher body runs through {@code query()}, which refuses a write. A JavaScript body is not read and counts as
 * a write (issue #14679). A Java method is not counted: the application registered it in its own code, it was not stored with
 * {@code DEFINE FUNCTION}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class SQLLibraryFunctionWrites {
  private SQLLibraryFunctionWrites() {
  }

  /**
   * The operation types, other than READ, that the SQL library functions named in {@code dottedNames} perform, with the functions
   * their bodies call. Empty when none writes, which is the case of a statement that calls no library function.
   *
   * @param database    the database the statement runs on
   * @param dottedNames the names the statement calls with a dot in them ({@link Statement#getDottedFunctionNames()})
   */
  public static Set<OperationType> of(final Database database, final String[] dottedNames) {
    if (dottedNames.length == 0)
      return Collections.emptySet();

    final EnumSet<OperationType> operations = EnumSet.noneOf(OperationType.class);
    addTo(database, dottedNames, operations, new ArrayList<>(2));
    return operations.isEmpty() ? Collections.emptySet() : operations;
  }

  /**
   * Whether a fragment parsed while a statement runs, the text of a condition, can write: it holds a statement that does not only
   * read, or calls a library function that writes.
   */
  public static boolean mayWrite(final Database database, final Object fragment) {
    if (!SqlAstInspector.allNodesMatch(fragment, node -> !(node instanceof Statement statement) || onlyReads(statement)))
      return true;
    return !of(database, SqlAstInspector.dottedFunctionNames(fragment)).isEmpty();
  }

  static void addTo(final Database database, final String[] dottedNames, final EnumSet<OperationType> operations,
      final List<SQLFunctionDefinition> inProgress) {
    final Schema schema = database.getSchema();
    for (final String name : dottedNames) {
      final int dot = name.indexOf('.');
      if (dot <= 0)
        continue;
      final String libraryName = name.substring(0, dot);
      if (!schema.hasFunctionLibrary(libraryName))
        continue;
      try {
        final FunctionLibraryDefinition<?> library = schema.getFunctionLibrary(libraryName);
        final String functionName = name.substring(dot + 1);
        if (!library.hasFunction(functionName))
          continue;
        final FunctionDefinition function = library.getFunction(functionName);
        if (function instanceof SQLFunctionDefinition sqlFunction)
          sqlFunction.addWritesTo(operations, inProgress);
        else if (function instanceof PolyglotFunctionDefinition) {
          // A JavaScript body is not read: it can write through the database it reaches, and nothing tells before it runs
          // whether it does, so it counts as a write (issue #14679)
          operations.add(OperationType.CREATE);
          operations.add(OperationType.UPDATE);
          operations.add(OperationType.DELETE);
        }
      } catch (final UnknownFunctionException e) {
        // Not defined any more: calling it fails before anything runs
      }
    }
  }

  private static boolean onlyReads(final Statement statement) {
    if (!statement.isIdempotent() || statement.isDDL())
      return false;
    final Set<OperationType> operations = statement.getOperationTypes();
    return operations.size() == 1 && operations.contains(OperationType.READ);
  }
}
