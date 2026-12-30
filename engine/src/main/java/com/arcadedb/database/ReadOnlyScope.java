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
package com.arcadedb.database;

import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.function.FunctionDefinition;
import com.arcadedb.function.java.JavaMethodFunctionDefinition;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.StatementDeadlineScope;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The code that a query runs only reads, as the query does. A statement tells before it runs what it writes, and a query is refused
 * when it writes, but the body of a function written in a language of the host (a script) tells nothing: it is a program that
 * asks of the database what it wants. A script called by a query therefore runs inside this scope, where the database refuses
 * what it refuses to a database that is open in read-only mode: the creation, the update and the deletion of a record, a change of
 * the schema, and a statement that writes. A command is not limited.
 * <p>
 * The scope is the calling thread's, and what it covers is whatever that thread runs between {@link #enter} and {@link #exit}, a
 * script that calls other functions or runs other statements included. It is entered where a library function is called from a
 * statement of a query ({@link #call}), never by a statement that is not one.
 * <p>
 * Most threads are never in a scope, so the question {@link #isActive} asks of every write is answered by one read of a counter
 * that is zero, and the thread's own state is read only while some thread is in one.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class ReadOnlyScope {
  /** The threads that are in a scope now. */
  private static final AtomicInteger      IN_SCOPE = new AtomicInteger();
  private static final ThreadLocal<int[]> DEPTH    = ThreadLocal.withInitial(() -> new int[1]);

  /**
   * Raised when code that a query runs asks the database for a write. A {@link QueryNotIdempotentException}, as the refusal of a
   * statement that writes is, so every protocol answers it as the caller's mistake.
   */
  public static class WriteRefusedException extends QueryNotIdempotentException {
    public WriteRefusedException(final String message) {
      super(message);
    }

    public WriteRefusedException(final String message, final Throwable cause) {
      super(message, cause);
    }
  }

  private ReadOnlyScope() {
  }

  /**
   * Enters the scope.
   *
   * @return the depth outside this level, to give back to {@link #exit} in a {@code finally}
   */
  public static int enter() {
    final int[] depth = DEPTH.get();
    final int outer = depth[0];
    if (outer == 0)
      IN_SCOPE.incrementAndGet();
    depth[0] = outer + 1;
    return outer;
  }

  /**
   * Leaves the scope {@link #enter} entered.
   *
   * @param outer what {@link #enter} answered
   */
  public static void exit(final int outer) {
    final int[] depth = DEPTH.get();
    if (outer == 0 && depth[0] > 0)
      IN_SCOPE.decrementAndGet();
    depth[0] = outer;
  }

  /** Whether the calling thread is in a scope. */
  public static boolean isActive() {
    return IN_SCOPE.get() != 0 && DEPTH.get()[0] > 0;
  }

  /**
   * Refuses a write when the calling thread is in a scope.
   *
   * @param what what is being asked, for the message: "create a record"
   *
   * @throws WriteRefusedException when the calling thread is in a scope
   */
  public static void checkWrite(final String what) {
    if (isActive())
      throw refusal(what, null);
  }

  /** The refusal of {@code what}, for the writes that are found out after they were asked as something else. */
  public static WriteRefusedException refusal(final String what, final Throwable cause) {
    final String message = "Cannot " + what + ": it was called by a query, which only reads";
    return cause == null ? new WriteRefusedException(message) : new WriteRefusedException(message, cause);
  }

  /**
   * Calls a function of a library for a statement. The function runs in the scope when the statement belongs to a query: a script
   * tells nothing of what it does, and what a function written in SQL calls is not known to the statement either. A method of a
   * class of the host is code of the deployment, which the database trusts as it is.
   *
   * @param context the context of the statement that calls the function
   */
  public static Object call(final FunctionDefinition function, final Object[] parameters, final CommandContext context) {
    if (context == null || function instanceof JavaMethodFunctionDefinition || !context.isReadOnly())
      return StatementDeadlineScope.call(function, parameters, context);

    final int outer = enter();
    try {
      return StatementDeadlineScope.call(function, parameters, context);
    } finally {
      exit(outer);
    }
  }
}
