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
package com.arcadedb.query.opencypher.procedures.cypher;

import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.OperationType;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.control.DoWhen;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * The {@code apoc.cypher.run} family (issue #14008): runs a Cypher statement given as a string, with parameters, inside the calling statement's transaction and
 * answers one {@code value} map per row (the columns of the row, as APOC answers them: {@code {n: node}} for {@code RETURN n}).
 * <p>
 * {@code run} is read-only, as in APOC: a statement that writes is refused. {@code doIt} and {@code runWrite} may write. As with {@code apoc.do.when}, the
 * statement runs with the privileges the caller already has, so never build it by concatenating untrusted input.
 */
abstract class AbstractCypherRunProcedure implements CypherProcedure {
  private final String  name;
  private final boolean write;

  AbstractCypherRunProcedure(final String name, final boolean write) {
    this.name = name;
    this.write = write;
  }

  @Override
  public String getName() {
    return name;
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
    return write ?
        "Runs a Cypher statement given as a string, which may write, and answers a map of its columns per row" :
        "Runs a read-only Cypher statement given as a string and answers a map of its columns per row";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("value");
  }

  @Override
  public boolean isWriteProcedure() {
    return write;
  }

  /** The statement runs with the caller's privileges: a write variant declares what the statement it is given can run, as {@code apoc.do.when} does. */
  @Override
  public void collectWriteOperations(final List<Expression> arguments, final Set<OperationType> operations) {
    if (arguments.isEmpty())
      return;
    DoWhen.collectBranchOperations(arguments.getFirst(), operations);
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);
    if (!(args[0] instanceof String statement))
      throw new CommandSemanticException(name + "(): the statement must be a string, got " + (args[0] == null ? "null" : args[0].getClass().getSimpleName()));
    final Map<String, Object> params = optionalMapArgOrRefuse(args, 1, "params");

    final Database database = context.getDatabase();
    final ResultSet resultSet = write ? database.command("opencypher", statement, params) : database.query("opencypher", statement, params);
    // Drained under the per-operation element cap and the query heap budget, as a subquery is, and closed whatever happens
    final OperationHeapLimit limit = OperationHeapLimit.of(context, name + "()");
    final List<Result> rows = limit.materialize(resultSet, row -> {
      final ResultInternal wrapped = new ResultInternal();
      wrapped.setProperty("value", row.toPropertyMap(false));
      return wrapped;
    });
    return rows.stream().onClose(limit::release);
  }
}
