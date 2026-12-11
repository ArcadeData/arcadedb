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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.query.sql.parser.DDLStatement;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * @author Luigi Dell'Aquila (luigi.dellaquila-(at)-gmail.com)
 */
public class DDLExecutionPlan implements InternalExecutionPlan {

  private final DDLStatement       statement;
  private final CommandContext     context;
  private final List<Result>       results  = new ArrayList<>();
  private       int                next     = 0;
  private       boolean            executed = false;

  public DDLExecutionPlan(final CommandContext context, final DDLStatement stm) {
    this.context = context;
    this.statement = stm;
  }

  @Override
  public ResultSet fetchNext(final int n) {
    if (next >= results.size())
      return new InternalResultSet(); // empty

    final IteratorResultSet nextBlock = new IteratorResultSet(
        results.subList(next, Math.min(next + n, results.size())).iterator());
    next += n;
    return nextBlock;
  }

  public void reset(final CommandContext context) {
    executed = false;
    results.clear();
    next = 0;
  }

  @Override
  public boolean canBeCached() {
    return false;
  }

  public ResultSet executeInternal() throws CommandExecutionException {
    if (executed) {
      throw new CommandExecutionException("Trying to execute a result-set twice. Please use reset()");
    }
    executed = true;
    final DatabaseInternal database = context.getDatabase();
    final long schemaChanges = schemaChangesOf(database);
    final ResultSet result;
    try {
      result = statement.executeDDL(this.context);
    } finally {
      // Also when the statement failed half way: what it changed before failing stays
      reportSchemaChangeSince(database, schemaChanges);
    }
    if (result instanceof InternalResultSet set) {
      set.plan = this;
    }
    // Store results for later retrieval via fetchNext()
    while (result.hasNext()) {
      results.add(result.next());
    }
    return new IteratorResultSet(results.iterator());
  }

  /**
   * How many times the schema of {@code database} was asked to be saved, or -1 when there is no database, to hand to
   * {@link #reportSchemaChangeSince}. Not the version of the schema, which moves when the file is written and an open transaction
   * postpones that to its commit.
   * <p>
   * The counter belongs to the schema, not to the thread: a save another thread asks for while the statement runs is counted too, and
   * the block then loses its retry for a change it did not make. That is the safe direction, a retry refused and never one replayed.
   */
  public static long schemaChangesOf(final DatabaseInternal database) {
    return database != null ? database.getSchema().getEmbedded().getSaveRequests() : -1L;
  }

  /**
   * Tells the transactions of this thread that a schema statement changed the schema since {@code changesBefore}, which no rollback
   * takes back: a retry loop that replays the block would run the statement again on the schema it left (issue #14550). A statement
   * that left the schema as it found it (a {@code CREATE ... IF NOT EXISTS} of what is there) reports nothing, and its block can still be
   * replayed.
   * <p>
   * Public for the statements that change the schema without being a {@link DDLStatement} (DEFINE and
   * DELETE FUNCTION) and for the openCypher schema statements, which the plan above does not wrap (issue #15233).
   */
  public static void reportSchemaChangeSince(final DatabaseInternal database, final long changesBefore) {
    // A database closed or killed by the statement has no schema to ask, and asking would replace the failure that closed it
    if (database == null || !database.isOpen() || database.getSchema().getEmbedded().getSaveRequests() == changesBefore)
      return;

    final DatabaseContext.DatabaseContextTL threadContext = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (threadContext != null)
      threadContext.reportSchemaChange();
  }

  @Override
  public List<ExecutionStep> getSteps() {
    return Collections.emptyList();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final String result = spaces + "+ DDL\n" + "  " + statement.toString();
    return result;
  }

  @Override
  public Result toResult() {
    final ResultInternal result = new ResultInternal(context.getDatabase());
    result.setProperty("type", "DDLExecutionPlan");
    result.setProperty(JAVA_TYPE, getClass().getName());
    result.setProperty("stmText", statement.toString());
    result.setProperty("cost", getCost());
    result.setProperty("prettyPrint", prettyPrint(0, 2));
    return result;
  }
}
