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
package com.arcadedb.server.http.handler;

import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.http.RequestRefusedBeforeExecutionException;

import java.util.Map;

public class PostQueryHandler extends PostCommandHandler {
  public PostQueryHandler(final HttpServer httpServer) {
    super(httpServer);
  }

  /**
   * Not what {@link PostCommandHandler} answers: a query cannot write, so its failure leaves nothing half applied in the caller's
   * transaction and rolling it back would only destroy what the caller wrote before (issue #9784). Same as {@code GET /query}.
   * <p>
   * The invariant this relies on: {@code database.query} accepts idempotent statements only, so nothing in the session
   * transaction can be half applied by a failing request here. A subclass that can write must answer true again, because there
   * would be no rollback to clean up after it.
   */
  @Override
  protected boolean rollsBackSessionTransactionOnFailure() {
    return false;
  }

  /**
   * A query is run on this node and never forwarded whole, so a write it issues from inside - through a function it
   * calls - is a part of the request and must not relay the client's key or body (issues #8347, #8359).
   */
  @Override
  protected boolean commandForwardIsWholeRequest() {
    return false;
  }

  /**
   * A query cannot write ({@code database.query} refuses a statement that is not idempotent), so there is nothing for an
   * auto-commit transaction to commit, and inside one a full scan is sequential to keep isolation: the parallel scan is
   * available only outside a transaction (#8775). Same as {@code GET /query}. A request in a session still runs in the
   * session's transaction.
   */
  @Override
  protected boolean requiresTransaction() {
    return false;
  }

  /**
   * Still true, though {@link #requiresTransaction()} is not: a session id this server cannot resolve must be refused, not
   * silently turned into a request outside the transaction its caller believes it is in (#7402).
   */
  @Override
  protected boolean rejectsUnresolvableSession() {
    return true;
  }

  /**
   * Refused: the asynchronous path runs {@code database.async().command()}, which accepts a write, so it would bypass the check of
   * {@code database.query} (issue #14680). An asynchronous query has no use either, because nobody receives its rows.
   * <p>
   * Thrown as a {@link RequestRefusedBeforeExecutionException}: nothing was handed to the asynchronous executor, so the refusal
   * is one made before the statement reached the engine and the session's transaction is left as it was, whatever
   * {@link #rollsBackSessionTransactionOnFailure()} answers.
   */
  @Override
  protected void executeCommandAsync(final Database database, final String language, final String command,
      final Map<String, Object> paramMap) {
    throw new RequestRefusedBeforeExecutionException("The query endpoint does not accept 'awaitResponse': false. Use /api/v1/command");
  }

  @Override
  protected ResultSet executeCommand(final Database database, final String language, final String command, final Map<String, Object> paramMap) {
    final Object params = mapParams(language, paramMap);
    if (params instanceof Object[] objects)
      return database.query(language, command, objects);
    return database.query(language, command, (Map<String, Object>) params);
  }
}
