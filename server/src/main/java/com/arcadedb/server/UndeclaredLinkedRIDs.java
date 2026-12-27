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
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Document;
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

  private static final ThreadLocal<Client> UNDECLARED = new ThreadLocal<>();

  private UndeclaredLinkedRIDs() {
  }

  public static boolean isSet() {
    return UNDECLARED.get() != null;
  }

  /** Whether the client reads typed values, so only a RID is refused and not a text of the same form. */
  public static boolean isTyped() {
    return UNDECLARED.get() == Client.TYPED;
  }

  /** Runs {@code task} for a client that reads JSON and did not declare them. */
  public static <T> T call(final Callable<T> task) throws Exception {
    return call(Client.JSON, task);
  }

  /** {@link #call}, for a client that reads typed values. */
  public static <T> T callTyped(final Callable<T> task) throws Exception {
    return call(Client.TYPED, task);
  }

  private static <T> T call(final Client client, final Callable<T> task) throws Exception {
    final Client previous = UNDECLARED.get();
    UNDECLARED.set(client);
    try {
      return task.call();
    } finally {
      if (previous == null)
        UNDECLARED.remove();
      else
        UNDECLARED.set(previous);
    }
  }

  /** Refuses {@code row}, about to be written as JSON for a node that serves a client with typed values, when it holds such a RID. */
  public static Result checked(final Database database, final Result row) {
    if (canHold(database))
      checkValue(row);
    return row;
  }

  /** {@link #checked(Database, Result)}, for a record about to be written with its properties. */
  public static void check(final Database database, final Document record) {
    if (canHold(database))
      checkValue(record);
  }

  /** A database with no links has no such RID: its rows, and what is lazy in them, are not read twice. */
  private static boolean canHold(final Database database) {
    return isTyped() && (database == null || DatabaseLinks.hasLinks(database));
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
      throw LinkedRecordsNotSupportedException.undeclared(DatabaseAbstractHandler.LINKED_RIDS_HEADER);
  }
}
