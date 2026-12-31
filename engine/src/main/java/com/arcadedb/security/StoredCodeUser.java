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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.function.Supplier;

/**
 * The user bound to a thread while code stored in the database runs: the body of a JAVASCRIPT or JAVA trigger, or of a js function. It
 * has every permission the user it stands for has on databases, types and records, and is never the administrator of the server: what is
 * reserved to that one ({@link SecurityDatabaseUser#isServerAdministrator()}) is asked for by a statement of the administrator, not by
 * code that a database holds.
 * <p>
 * Whatever the body hands to another thread (an asynchronous command, a callback, a background job) carries this user with it, and so
 * does a result the body leaves unread, see {@link #keepWith}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class StoredCodeUser implements SecurityDatabaseUser {
  private final SecurityDatabaseUser user;

  private StoredCodeUser(final SecurityDatabaseUser user) {
    this.user = user;
  }

  /** {@code user} as the user of stored code. Null, no user, stays null. */
  public static SecurityDatabaseUser of(final SecurityDatabaseUser user) {
    // Not skipped for a user who is not the administrator here: a linked database can see the same user differently, see onDatabase()
    return user == null || user instanceof StoredCodeUser ? user : new StoredCodeUser(user);
  }

  /** The user {@code user} stands for when stored code runs, {@code user} itself otherwise. */
  public static SecurityDatabaseUser unwrap(final SecurityDatabaseUser user) {
    return user instanceof final StoredCodeUser storedCode ? storedCode.user : user;
  }

  /** Whether the calling thread runs stored code of {@code database}, or does something stored code handed to it. */
  public static boolean isBound(final Database database) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    return context != null && context.getCurrentUser() instanceof StoredCodeUser;
  }

  /**
   * Runs {@code code} on the calling thread as the user of stored code, and puts back the user the thread had. A thread with no user
   * (embedded use) has none to replace.
   */
  public static <T> T run(final Database database, final Supplier<T> code) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final SecurityDatabaseUser previous = context != null ? context.getCurrentUser() : null;
    if (previous == null || previous instanceof StoredCodeUser)
      return code.get();

    context.setCurrentUser(of(previous));
    try {
      return code.get();
    } finally {
      context.setCurrentUser(previous);
    }
  }

  /**
   * The result of a command the calling thread has just run. A result is computed while it is read, so one that stored code leaves
   * unread is computed for whoever reads it later: it keeps the user the code ran as. Any other result is returned as it is.
   */
  public static ResultSet keepWith(final Database database, final ResultSet result) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    // An InternalResultSet holds its rows already
    if (context == null || !(context.getCurrentUser() instanceof final StoredCodeUser user) || result == null
        || result.getClass() == InternalResultSet.class)
      return result;
    return new StoredCodeResultSet(database, user, result);
  }

  @Override
  public boolean isServerAdministrator() {
    return false;
  }

  @Override
  public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
    return user.requestAccessOnDatabase(access);
  }

  @Override
  public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
    return user.requestAccessOnFile(fileId, access);
  }

  @Override
  public boolean requestAccessOnType(final String typeName, final ACCESS access) {
    return user.requestAccessOnType(typeName, access);
  }

  @Override
  public Object getAccessState() {
    return user.getAccessState();
  }

  @Override
  public SecurityDatabaseUser onDatabase(final Database database) {
    return of(user.onDatabase(database));
  }

  @Override
  public String getName() {
    return user.getName();
  }

  @Override
  public long getResultSetLimit() {
    return user.getResultSetLimit();
  }

  @Override
  public long getReadTimeout() {
    return user.getReadTimeout();
  }
}
