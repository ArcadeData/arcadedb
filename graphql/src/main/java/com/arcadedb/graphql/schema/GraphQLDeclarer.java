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
package com.arcadedb.graphql.schema;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.security.SecurityManager;

/**
 * Who declared the {@code Query} type of a {@link GraphQLTypeRegistry}. The statement of a {@code @sql}, {@code @cypher} or
 * {@code @gremlin} directive is written by the user who declares the type and run by the ones who query the field, so it may do what
 * both may do, with the permissions each has when it runs.
 *
 * @param user          the user bound when the type was declared: asked again only when no security manager can look the name up
 * @param administrator whether that user was the server administrator then. A session can be narrower than its user (the MCP tools),
 *                      and the name alone does not tell
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
record GraphQLDeclarer(SecurityDatabaseUser user, boolean administrator) {

  /** The user bound to the calling thread, or null when none is (embedded use): what it declares is then not limited. */
  static GraphQLDeclarer current(final Database database) {
    final SecurityDatabaseUser user = SecurityHelper.currentUser(database);
    return user != null ? new GraphQLDeclarer(user, user.isServerAdministrator()) : null;
  }

  /**
   * The user to run the statement of the field {@code fieldName} as, on behalf of the one bound to the calling thread, or null when
   * the bound one is to be left as it is: it is the user who declared the field.
   *
   * @throws SecurityException when the user who declared the field does not exist any more
   */
  SecurityDatabaseUser limitCurrentUser(final DatabaseInternal database, final String fieldName) {
    final SecurityDatabaseUser caller = SecurityHelper.currentUser(database);
    final String name = user.getName();
    if (caller != null && caller.getName().equals(name) && (administrator || !caller.isServerAdministrator()))
      return null;

    final SecurityManager security = database.getSecurity();
    final SecurityDatabaseUser declarer = security != null ? security.getDatabaseUser(database, name) : user;
    if (declarer == null)
      throw new SecurityException("Cannot run the statement of the GraphQL field '" + fieldName + "': the user '" + name
          + "' who declared it does not exist any more. Declare the type again as another user");
    return new LimitedUser(caller, declarer, administrator);
  }

  /**
   * Binds {@code user} to the calling thread and answers the user it had, for {@link #restore}. Nothing is bound to a closed database,
   * which refuses a thread with no user.
   */
  static SecurityDatabaseUser bind(final DatabaseInternal database, final SecurityDatabaseUser user) {
    DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context == null) {
      if (!database.isOpen())
        return null;
      context = DatabaseContext.INSTANCE.init(database);
    }
    final SecurityDatabaseUser previous = context.getCurrentUser();
    context.setCurrentUser(user);
    return previous;
  }

  /** Gives the calling thread the user it had before {@link #bind}, unless the database was closed meanwhile. */
  static void restore(final DatabaseInternal database, final SecurityDatabaseUser previous) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context != null)
      context.setCurrentUser(previous);
  }

  /**
   * The user who runs a query, limited to what the user who declared the statement may do.
   *
   * @param caller null when no user runs the query: only {@code declarer} limits the statement then
   */
  private record LimitedUser(SecurityDatabaseUser caller, SecurityDatabaseUser declarer, boolean administrator)
      implements SecurityDatabaseUser {
    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return (caller == null || caller.requestAccessOnDatabase(access)) && declarer.requestAccessOnDatabase(access);
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return (caller == null || caller.requestAccessOnFile(fileId, access)) && declarer.requestAccessOnFile(fileId, access);
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return (caller == null || caller.requestAccessOnType(typeName, access)) && declarer.requestAccessOnType(typeName, access);
    }

    @Override
    public boolean isServerAdministrator() {
      return administrator && (caller == null || caller.isServerAdministrator()) && declarer.isServerAdministrator();
    }

    @Override
    public SecurityDatabaseUser onDatabase(final Database other) {
      final SecurityDatabaseUser declarerThere = declarer.onDatabase(other);
      if (declarerThere == null)
        return null;
      if (caller == null)
        return new LimitedUser(null, declarerThere, administrator);
      final SecurityDatabaseUser callerThere = caller.onDatabase(other);
      return callerThere != null ? new LimitedUser(callerThere, declarerThere, administrator) : null;
    }

    /**
     * Neither of the two names: what the engine keeps or shows by the name of a user (a view built in a transaction, the running
     * statements) is not the same for this one.
     */
    @Override
    public String getName() {
      return caller != null ? caller.getName() + " with the permissions of " + declarer.getName() : declarer.getName();
    }

    @Override
    public long getResultSetLimit() {
      return caller != null ? caller.getResultSetLimit() : -1L;
    }

    @Override
    public long getReadTimeout() {
      return caller != null ? caller.getReadTimeout() : -1L;
    }
  }
}
