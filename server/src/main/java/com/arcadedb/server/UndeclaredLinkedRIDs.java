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
package com.arcadedb.server;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Document;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.LinkedRecordsNotSupportedException;
import com.arcadedb.query.facet.FacetResults;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.server.http.handler.DatabaseAbstractHandler;

import java.util.concurrent.Callable;

/**
 * Tells, for the command a thread is running, that its client did not declare that it reads the RIDs of linked databases (issue #15819), so
 * a node that forwards the command to the leader does not declare it either: the leader then refuses the answer inside its transaction, where
 * this node could only refuse it after the commit. Not set for a command that has no such client, whose answer is read by this node.
 * <p>
 * A client of a protocol with typed values takes a text for what it is, whatever it looks like. One that reads JSON cannot tell it from a RID.
 */
public final class UndeclaredLinkedRIDs {
  /** The value of {@link DatabaseAbstractHandler#LINKED_RIDS_HEADER} a node forwards the command of a client with typed values with. */
  public static final String REFUSE_TYPED = "refuse-typed";

  private enum Client {JSON, TYPED}

  /**
   * The command a thread is running.
   *
   * @param transaction the transaction it started in, null for none or when the database is not known
   * @param commitCount the commits counted there by then: what the command commits by itself moves it
   */
  private record Command(Client client, Database database, TransactionContext transaction, long commitCount) {
    private boolean hasCommitted() {
      final TransactionContext current = transaction != null ? transaction : lastTransactionOf(database);
      return TransactionContext.isPartiallyCommitted(current, commitCount);
    }
  }

  private static final ThreadLocal<Command> UNDECLARED = new ThreadLocal<>();

  private UndeclaredLinkedRIDs() {
  }

  public static boolean isSet() {
    return UNDECLARED.get() != null;
  }

  /** Whether the client reads typed values, so only a RID is refused and not a text of the same form. */
  public static boolean isTyped() {
    final Command command = UNDECLARED.get();
    return command != null && command.client == Client.TYPED;
  }

  /** Runs {@code task}, a command on {@code database}, for a client that reads JSON and did not declare them. */
  public static <T> T call(final Database database, final Callable<T> task) throws Exception {
    return call(Client.JSON, database, task);
  }

  /** {@link #call}, for a client that reads typed values. */
  public static <T> T callTyped(final Database database, final Callable<T> task) throws Exception {
    return call(Client.TYPED, database, task);
  }

  /** {@link #callTyped(Database, Callable)}, where the database of the call is not known yet. */
  public static <T> T callTyped(final Callable<T> task) throws Exception {
    return callTyped(null, task);
  }

  private static <T> T call(final Client client, final Database database, final Callable<T> task) throws Exception {
    final Command previous = UNDECLARED.get();
    final TransactionContext transaction = lastTransactionOf(database);
    UNDECLARED.set(new Command(client, database, transaction, transaction != null ? transaction.getCommitCount() : 0L));
    try {
      return task.call();
    } finally {
      if (previous == null)
        UNDECLARED.remove();
      else
        UNDECLARED.set(previous);
    }
  }

  private static TransactionContext lastTransactionOf(final Database database) {
    final DatabaseContext.DatabaseContextTL context = database != null ?
        DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath()) :
        null;
    return context != null ? context.getLastTransaction() : null;
  }

  /** The refusal of an answer to the command the thread is running, which tells whether a part of the command is committed already. */
  public static LinkedRecordsNotSupportedException refusal() {
    final Command command = UNDECLARED.get();
    return LinkedRecordsNotSupportedException.undeclared(DatabaseAbstractHandler.LINKED_RIDS_HEADER, command != null && command.hasCommitted());
  }

  /** Refuses {@code row}, about to be written as JSON for a node that serves a client with typed values, when it holds such a RID. */
  public static Result checked(final Database database, final Result row) {
    if (isTyped() && (canHold(database) ? DatabaseLinks.holdsLinkedRID(row) : DatabaseLinks.namesLinkedRID(row)))
      throw refusal();
    return row;
  }

  /** {@link #checked(Database, Result)}, for a record about to be written with its properties. */
  public static void check(final Database database, final Document record) {
    if (isTyped() && canHold(database))
      checkValue(record);
  }

  /**
   * The records of a database with no links are not read twice, nor is what is lazy in a row: one can hold such a RID only when a command
   * stored it by hand, and it leads nowhere. The query itself can still name one.
   */
  private static boolean canHold(final Database database) {
    return database == null || DatabaseLinks.hasLinks(database);
  }

  /** {@link #checked(Database, Result)}, for the values of the facets. */
  public static FacetResults checked(final FacetResults facets) {
    if (isTyped())
      facets.toJSON((value, type) -> {
        checkValue(value);
        return "";
      });
    return facets;
  }

  private static void checkValue(final Object value) {
    if (DatabaseLinks.holdsLinkedRID(value))
      throw refusal();
  }
}
