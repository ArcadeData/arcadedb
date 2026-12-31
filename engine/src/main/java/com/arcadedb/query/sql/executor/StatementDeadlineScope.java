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

import com.arcadedb.database.UserCodeNesting;
import com.arcadedb.exception.PartialResultTimeoutException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.function.FunctionDefinition;
import com.arcadedb.function.java.JavaMethodFunctionDefinition;
import com.arcadedb.query.facet.FacetResults;

import java.util.Optional;

/**
 * The statement the calling thread is working for, so the functions of a library and the triggers it runs stay within the deadline of
 * that statement ({@link CommandContext#getCommandDeadline()}: {@code arcadedb.command.timeout}, a SQL {@code TIMEOUT} clause).
 * <p>
 * A trigger is fired by the read or the write of a record and is handed no {@link CommandContext}, and what a function or a trigger
 * runs is a statement of its own, on a context that derives from none. Both find the statement here:
 * <ul>
 * <li>{@link #current()} is the statement a script runs for, whose deadline ends the script;</li>
 * <li>{@link #ofUserCode()} is the statement whose function or trigger is running, whose deadline the statements of its body share.</li>
 * </ul>
 * The scope is entered around each pull of a plan and around each call of a library function, on the thread that does the work, a worker
 * of a parallel scan included. A statement that reads and writes records without a plan ({@code IMPORT DATABASE}, {@code REBUILD TYPE},
 * {@code TRUNCATE TYPE}) does not enter it: such a statement is not bounded by its deadline, and neither is what it fires.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class StatementDeadlineScope {
  /** One element, the innermost scope of the thread: written in place, so entering and leaving cost one thread-local read each. */
  private static final ThreadLocal<Scope[]> CURRENT = ThreadLocal.withInitial(() -> new Scope[1]);

  /** A statement, and how many functions and triggers the thread was already running when it started working for it. */
  public static final class Scope {
    private final CommandContext statement;
    private       int            nesting;

    private Scope(final CommandContext statement) {
      this.statement = statement;
    }
  }

  private StatementDeadlineScope() {
  }

  /**
   * Enters the scope of {@code statement}.
   *
   * @return the scope outside this one, {@code null} for none, to give back to {@link #exit} in a {@code finally}
   */
  public static Scope enter(final CommandContext statement) {
    return enter(statement != null ? new Scope(statement) : null);
  }

  private static Scope enter(final Scope scope) {
    final Scope[] current = CURRENT.get();
    final Scope outer = current[0];
    if (scope != null) {
      scope.nesting = UserCodeNesting.current();
      current[0] = scope;
    }
    return outer;
  }

  /** Leaves the scope whose {@link #enter} answered {@code outer}. */
  public static void exit(final Scope outer) {
    CURRENT.get()[0] = outer;
  }

  /** The statement the calling thread is working for, or {@code null} when it works for none. */
  public static CommandContext current() {
    final Scope scope = CURRENT.get()[0];
    return scope != null ? scope.statement : null;
  }

  /**
   * The statement whose function or trigger the calling thread is running, or {@code null} when it runs none, or when that statement
   * has no deadline.
   */
  static CommandContext ofUserCode() {
    final Scope scope = CURRENT.get()[0];
    if (scope == null || UserCodeNesting.current() <= scope.nesting)
      return null;
    return scope.statement.getCommandDeadline() < Long.MAX_VALUE ? scope.statement : null;
  }

  /**
   * The rows of {@code statement}, each produced inside its scope: a step hands on a batch that reads, filters and projects while it is
   * iterated, which is after the pull that answered it returned. The result set itself when the statement has no deadline, or when it is
   * iterated by a statement that shares it.
   */
  public static ResultSet bind(final CommandContext statement, final ResultSet rows) {
    if (statement == null || rows == null)
      return rows;
    final long deadline = statement.getCommandDeadline();
    if (deadline == Long.MAX_VALUE)
      return rows;
    final Scope outer = CURRENT.get()[0];
    if (outer != null && outer.nesting == UserCodeNesting.current() && outer.statement != statement
        && outer.statement.getCommandDeadline() <= deadline)
      return rows;
    return new ScopedResultSet(new Scope(statement), rows);
  }

  /**
   * Calls a function of a library for a statement, whose deadline then bounds the function. A function of a class of the host runs no
   * script and no body, so there is nothing of it to bound.
   *
   * @param context the context the call is evaluated in
   */
  public static Object call(final FunctionDefinition function, final Object[] parameters, final CommandContext context) {
    if (context == null || function instanceof JavaMethodFunctionDefinition)
      return function.execute(parameters);

    // An expression evaluated on a context of its own (the default value of a property) is still part of the statement that needs it
    final CommandContext enclosing = current();
    final CommandContext statement =
        enclosing != null && enclosing.getCommandDeadline() < context.getCommandDeadline() ? enclosing : context;

    final Scope outer = enter(statement);
    try {
      return function.execute(parameters);
    } catch (final PartialResultTimeoutException e) {
      throw e;
    } catch (final TimeoutException e) {
      // A statement of the body ran into the deadline it shares: when reaching it means "return what you have", the step that owns the
      // TIMEOUT clause has to be told so
      if (statement.isCommandDeadlinePartial())
        WorkGuard.forCommandDeadline(statement).check();
      throw e;
    } finally {
      exit(outer);
    }
  }

  /** See {@link #bind}. */
  private static final class ScopedResultSet implements ResultSet {
    private final Scope     scope;
    private final ResultSet rows;

    private ScopedResultSet(final Scope scope, final ResultSet rows) {
      this.scope = scope;
      this.rows = rows;
    }

    @Override
    public boolean hasNext() {
      final Scope outer = enter(scope);
      try {
        return rows.hasNext();
      } finally {
        exit(outer);
      }
    }

    @Override
    public Result next() {
      final Scope outer = enter(scope);
      try {
        return rows.next();
      } finally {
        exit(outer);
      }
    }

    @Override
    public void close() {
      rows.close();
    }

    @Override
    public void reset() {
      rows.reset();
    }

    @Override
    public long estimateSize() {
      return rows.estimateSize();
    }

    @Override
    public Optional<ExecutionPlan> getExecutionPlan() {
      return rows.getExecutionPlan();
    }

    @Override
    public Optional<QueryStatistics> getStatistics() {
      return rows.getStatistics();
    }

    @Override
    public int getStatementLimit() {
      return rows.getStatementLimit();
    }

    @Override
    public FacetResults getFacets() {
      return rows.getFacets();
    }
  }
}
