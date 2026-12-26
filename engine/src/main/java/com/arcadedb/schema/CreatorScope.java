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
package com.arcadedb.schema;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.Bucket;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityManager;

import java.util.List;

/**
 * The span of a refresh of a materialized view or of a continuous aggregate, which runs with the permissions its creator has now,
 * whatever thread makes it: the scheduler, a commit of another user, a REFRESH statement. The user bound to the thread before is put
 * back at the end.
 * <p>
 * The limits of the creator's profile on the rows and the time of a query do not apply: they bound what a client is answered, and a
 * view that lacked rows because of them would not be the result of its query.
 * <p>
 * Nothing is bound without a security manager (embedded use), nor for a view with no creator recorded (see {@link #isRecorded}):
 * the refresh then runs as whoever the thread runs as.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class CreatorScope implements AutoCloseable {
  private final Database                          database;
  private final DatabaseContext.DatabaseContextTL context;
  private final SecurityDatabaseUser              previous;

  private CreatorScope(final Database database, final DatabaseContext.DatabaseContextTL context, final SecurityDatabaseUser previous) {
    this.database = database;
    this.context = context;
    this.previous = previous;
  }

  /**
   * @throws SecurityException when the creator does not exist any more
   */
  static CreatorScope open(final Database database, final String creator, final String what) {
    if (!isRecorded(creator)) {
      // Refreshed by the commit of the refresh of another view, whose creator is bound: this one has nothing to do with that user
      final DatabaseContext.DatabaseContextTL outer = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
      if (outer == null || !(outer.getCurrentUser() instanceof Creator other))
        return new CreatorScope(database, null, null);
      outer.setCurrentUser(other.caller());
      return new CreatorScope(database, outer, other);
    }

    final DatabaseInternal internal = (DatabaseInternal) database;
    final SecurityManager security = internal.getSecurity();
    if (security == null)
      return new CreatorScope(database, null, null);

    final SecurityDatabaseUser user = security.getDatabaseUser(internal, creator);
    if (user == null)
      throw new SecurityException("Cannot refresh " + what + ": its creator '" + creator
          + "' does not exist any more. Drop it and create it again as another user");

    DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(internal.getDatabasePath());
    if (context == null)
      context = DatabaseContext.INSTANCE.init(internal);

    final SecurityDatabaseUser previous = context.getCurrentUser();
    final CreatorScope scope = new CreatorScope(database, context, previous);
    context.setCurrentUser(new Creator(user, previous instanceof Creator other ? other.caller() : previous));
    return scope;
  }

  /** The name to record as the creator of what the calling thread creates, null when no user is bound to it. */
  static String current(final Database database) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    final SecurityDatabaseUser user = context != null ? context.getCurrentUser() : null;
    return user != null ? user.getName() : null;
  }

  /**
   * Refuses a refresh asked by a user who may not update the rows it writes. The refresh itself runs as the creator, so without this
   * any user of the database could start one. Nothing is checked with no creator recorded: the refresh is then the caller's own work,
   * checked record by record.
   */
  static void checkMayAskForRefresh(final Database database, final String creator, final String backingTypeName) {
    if (!isRecorded(creator) || !database.getSchema().existsType(backingTypeName))
      return;
    final DatabaseInternal internal = (DatabaseInternal) database;
    for (final Bucket bucket : database.getSchema().getType(backingTypeName).getBuckets(false))
      internal.checkPermissionsOnFile(bucket.getFileId(), SecurityDatabaseUser.ACCESS.UPDATE_RECORD);
  }

  /** Whether the user of this scope may read all the records of {@code typeNames} and of their sub types. True when none is bound. */
  boolean mayReadEveryRecordOf(final List<String> typeNames) {
    if (context == null)
      return true;
    final SecurityDatabaseUser user = context.getCurrentUser();
    if (user == null)
      return true;
    final Schema schema = database.getSchema();
    for (final String typeName : typeNames)
      if (schema.existsType(typeName))
        for (final Bucket bucket : schema.getType(typeName).getBuckets(true))
          if (!user.requestAccessOnFile(bucket.getFileId(), SecurityDatabaseUser.ACCESS.READ_RECORD))
            return false;
    return true;
  }

  static boolean isRecorded(final String creator) {
    return creator != null && !creator.isEmpty();
  }

  @Override
  public void close() {
    if (context != null)
      context.setCurrentUser(previous);
  }

  /** The creator, without the limits of its profile, and the user the thread ran as before any refresh, null when none. */
  private record Creator(SecurityDatabaseUser user, SecurityDatabaseUser caller) implements SecurityDatabaseUser {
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
    public boolean isServerAdministrator() {
      return user.isServerAdministrator();
    }

    @Override
    public Object getAccessState() {
      return user.getAccessState();
    }

    @Override
    public String getName() {
      return user.getName();
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }
}
