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
package com.arcadedb.function.cypher;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.List;
import java.util.Map;

/**
 * apoc.cypher.runFirstColumnSingle / runFirstColumnMany (issue #14008): the first column of the rows a read-only Cypher statement answers, as one value (the first
 * row's, null for none) or as a list.
 */
abstract class AbstractCypherFirstColumnFunction implements StatelessFunction {
  private final String  simpleName;
  private final boolean many;

  AbstractCypherFirstColumnFunction(final String simpleName, final boolean many) {
    this.simpleName = simpleName;
    this.many = many;
  }

  @Override
  public String getName() {
    return "cypher." + simpleName;
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return many ? "The first column of every row a read-only Cypher statement answers, as a list" : "The first column of the first row a read-only Cypher statement answers";
  }

  @Override
  @SuppressWarnings("unchecked")
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (!(args[0] instanceof String statement))
      throw new CommandSemanticException(getName() + "(): the statement must be a string, got " + (args[0] == null ? "null" : args[0].getClass().getSimpleName()));
    if (args[1] != null && !(args[1] instanceof Map))
      throw new CommandSemanticException(getName() + "(): the parameters must be a map, got " + args[1].getClass().getSimpleName());
    final Map<String, Object> params = args[1] == null ? Map.of() : (Map<String, Object>) args[1];

    final ResultSet resultSet = context.getDatabase().query("opencypher", statement, params);
    if (many)
      // Drained under the per-operation element cap and the query heap budget, as a subquery expression is, and closed whatever happens
      return OperationHeapLimit.materializeForExpression(context, getName() + "()", resultSet, AbstractCypherFirstColumnFunction::firstColumn);
    // The first row only: nothing is held
    try (resultSet) {
      return resultSet.hasNext() ? firstColumn(resultSet.next()) : null;
    }
  }

  private static Object firstColumn(final Result row) {
    for (final String name : row.getPropertyNames())
      return row.getProperty(name);
    return null;
  }
}
