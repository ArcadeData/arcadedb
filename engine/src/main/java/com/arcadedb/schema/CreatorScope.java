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
import com.arcadedb.database.Document;
import com.arcadedb.database.Record;
import com.arcadedb.engine.Bucket;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityManager;
import com.arcadedb.security.StoredCodeUser;

import java.util.List;

/**
 * The span of a refresh of a materialized view or of a continuous aggregate, of the body of a trigger, or of the evaluation of a
 * property's default value that runs a query or a function. It runs with the permissions its creator has now, whatever thread makes it:
 * the scheduler, a commit of another user, a REFRESH statement, the write that fires the trigger or lacks the property. The user bound
 * to the thread before is put back at the end.
 * <p>
 * The limits of the creator's profile on the rows and the time of a query do not apply: they bound what a client is answered, and a
 * view that lacked rows because of them would not be the result of its query. The body of a trigger is a part of the statement that
 * fires it, so the time limit of who fires it still bounds it. A default value follows the rules of the body of a trigger.
 * <p>
 * Nothing is bound without a security manager (embedded use). With no creator recorded (see {@link #isRecorded}) a view or a trigger
 * runs as whoever the thread runs as, outside any other scope. A refresh with nobody there (the scheduler) runs as {@link NoCreator},
 * and so does a trigger with no creator it fires. That user may do what a refresh does and no more: a thread with no user passes every
 * permission check, and a refresh runs what users of the database wrote.
 * <p>
 * The body of a JAVASCRIPT or JAVA trigger runs as a {@link StoredCodeUser}, whoever its user is, and so does what it fires.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class CreatorScope implements AutoCloseable {
  private final Database                          database;
  private final DatabaseContext.DatabaseContextTL context;
  private final SecurityDatabaseUser              previous;

  private CreatorScope(final Database database, final DatabaseContext.DatabaseContextTL context, final SecurityDatabaseUser previous) {
    this.database = database;
    this.context = context;
    this.previous = previous;
  }

  /**
   * The scope of a refresh.
   *
   * @throws SecurityException when the creator does not exist any more
   */
  static CreatorScope open(final Database database, final String creator, final String backingTypeName, final String what) {
    return open(database, creator, "refresh", what, null, backingTypeName, false);
  }

  /**
   * The scope of one run of the body of the trigger {@code triggerName}. Opened at every event, so it only looks up what the
   * security manager holds in memory.
   *
   * @param storedCode whether the body is code (a JAVASCRIPT or JAVA trigger) rather than a SQL statement, see {@link StoredCodeUser}
   *
   * @throws SecurityException when the creator does not exist any more
   */
  public static CreatorScope openForTrigger(final Database database, final String creator, final String triggerName,
      final boolean storedCode) {
    return open(database, creator, "run", "trigger", triggerName, null, storedCode);
  }

  /**
   * The scope of one evaluation of the default value of a property, for which the rules are those of the body of a trigger. Opened at
   * every record that takes the default, as {@link #openForTrigger}: the caller names the property in the refusal.
   *
   * @throws SecurityException when the creator does not exist any more
   */
  static CreatorScope openForDefault(final Database database, final String creator) {
    return open(database, creator, "evaluate", "the default value", null, null, false);
  }

  /** @param backingTypeName the type a refresh writes, null for the body of a trigger and for a default value */
  private static CreatorScope open(final Database database, final String creator, final String action, final String what, final String name,
      final String backingTypeName, final boolean storedCode) {
    final boolean trigger = backingTypeName == null;
    if (!isRecorded(creator)) {
      // Run by the refresh of a view or by the body of a trigger, whose creator is bound: this one has nothing to do with that user
      final DatabaseContext.DatabaseContextTL outer = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
      final SecurityDatabaseUser bound = outer != null ? outer.getCurrentUser() : null;
      final SecurityDatabaseUser caller = storedCode ? StoredCodeUser.of(callerOf(bound)) : callerOf(bound);
      if (!trigger && isNobody(caller) && database instanceof final DatabaseInternal internal && internal.getSecurity() != null) {
        final DatabaseContext.DatabaseContextTL context = outer != null ? outer : DatabaseContext.INSTANCE.init(internal);
        final SecurityDatabaseUser nobody = new NoCreator(database, backingTypeName);
        // The bound user, not the caller: stored code started with nobody there has no caller
        context.setCurrentUser(bound instanceof StoredCodeUser ? StoredCodeUser.of(nobody) : nobody);
        return new CreatorScope(database, context, bound);
      }
      if (caller == bound)
        return new CreatorScope(database, null, null);
      outer.setCurrentUser(caller);
      return new CreatorScope(database, outer, bound);
    }

    final DatabaseInternal internal = (DatabaseInternal) database;
    final SecurityManager security = internal.getSecurity();
    if (security == null)
      return new CreatorScope(database, null, null);

    final SecurityDatabaseUser user = security.getDatabaseUser(internal, creator);
    if (user == null)
      throw new SecurityException("Cannot " + action + " " + what + (name != null ? " '" + name + "'" : "") + ": its creator '" + creator
          + "' does not exist any more. " + (trigger && name == null ? "Set it" : "Drop it and create it") + " again as another user");

    DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(internal.getDatabasePath());
    if (context == null)
      context = DatabaseContext.INSTANCE.init(internal);

    final SecurityDatabaseUser previous = context.getCurrentUser();
    final CreatorScope scope = new CreatorScope(database, context, previous);
    // What the refresh fires and has no creator runs as the caller: with nobody there, it has the permissions of a refresh with none
    final SecurityDatabaseUser caller = callerOf(previous);
    final Creator bound = new Creator(user, !trigger && isNobody(caller) ? new NoCreator(database, backingTypeName) : caller, trigger,
        trigger && previous != null ? previous.getReadTimeout() : -1L);
    context.setCurrentUser(storedCode || previous instanceof StoredCodeUser ? StoredCodeUser.of(bound) : bound);
    return scope;
  }

  /** The user the thread ran as before any creator was bound: {@link NoCreator} inside a refresh made with no user. */
  private static SecurityDatabaseUser callerOf(final SecurityDatabaseUser bound) {
    if (!(StoredCodeUser.unwrap(bound) instanceof final Creator creator))
      return bound;
    // What stored code fires is a part of it
    return bound instanceof StoredCodeUser ? StoredCodeUser.of(creator.caller()) : creator.caller();
  }

  /** Whether no user started what the thread does: none is bound, or it is inside a refresh made with none. */
  private static boolean isNobody(final SecurityDatabaseUser caller) {
    return caller == null || StoredCodeUser.unwrap(caller) instanceof NoCreator;
  }

  /**
   * Whether {@code user} is the creator of a trigger, bound while its body runs, or of a default value, bound while it is evaluated.
   * What it updates is written by the commit of the transaction, once the scope is over: see {@code TransactionContext.noteWhoQueuesTheUpdate()}.
   */
  public static boolean isOfTrigger(final SecurityDatabaseUser user) {
    return StoredCodeUser.unwrap(user) instanceof Creator creator && creator.trigger();
  }

  /**
   * Checks that the creator of the trigger may read {@code record}, which its body receives: a body has the records a query of its
   * creator would have. Nothing is checked for a trigger with no creator recorded.
   */
  public void checkMayReceive(final Record record) {
    if (record == null || context == null || !isOfTrigger(context.getCurrentUser()))
      return;
    // A record not stored yet has no bucket: the permissions are given by type, so any bucket of its type answers
    final int bucketId;
    if (record.getIdentity() != null)
      bucketId = record.getIdentity().getBucketId();
    else if (record instanceof Document document)
      bucketId = document.getType().getBuckets(false).getFirst().getFileId();
    else
      return;
    ((DatabaseInternal) database).checkPermissionsOnFile(bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  /** Who runs the triggers fired by background work nobody asked for: reads the records of the database and does nothing else. */
  public static SecurityDatabaseUser nobody(final Database database) {
    return new NoCreator(database, null);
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

  /**
   * Who refreshes a view with no creator recorded when no user is bound to the thread, and who runs a trigger with no creator recorded
   * that any refresh made with no user fires: reads the records of the database, as the query
   * of the view may need any of them, writes the rows of that view and nothing else, and has no permission on the database itself.
   *
   * @param backingTypeName the type the refresh writes, null when there is no refresh: nothing is written then
   */
  private record NoCreator(Database database, String backingTypeName) implements SecurityDatabaseUser {
    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return false;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      if (access == ACCESS.READ_RECORD)
        return true;
      if (backingTypeName == null)
        return false;
      final DocumentType type = database.getSchema().getTypeByBucketId(fileId);
      return type != null && backingTypeName.equals(type.getName());
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return access == ACCESS.READ_RECORD || (backingTypeName != null && backingTypeName.equals(typeName));
    }

    @Override
    public String getName() {
      return backingTypeName != null ? "refresh of " + backingTypeName : "background task";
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

  /**
   * The creator, without the limits of its profile, and the user the thread ran as before any scope: null when none, {@link NoCreator}
   * inside a refresh made with none.
   *
   * @param trigger     whether it is the creator of a trigger or of a default value, not of a view
   * @param readTimeout the limit on the time of a query that applies in the scope, negative for none
   */
  private record Creator(SecurityDatabaseUser user, SecurityDatabaseUser caller, boolean trigger, long readTimeout)
      implements SecurityDatabaseUser {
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
    public boolean isNarrowed() {
      return user.isNarrowed();
    }

    @Override
    public Object getAccessState() {
      return user.getAccessState();
    }

    /**
     * What the body or the view reads through a database link is read with the grants the creator has there (issue #15819). A trigger of
     * that database with no creator recorded runs as the caller there too, who can have no access to it.
     */
    @Override
    public SecurityDatabaseUser onDatabase(final Database other) {
      final SecurityDatabaseUser there = user.onDatabase(other);
      if (there == null)
        return null;
      final SecurityDatabaseUser callerThere = caller != null ? caller.onDatabase(other) : null;
      return new Creator(there, caller != null && callerThere == null ? new Stranger(caller.getName()) : callerThere, trigger, readTimeout);
    }

    @Override
    public boolean canAccessDatabase(final String databaseName) {
      return user.canAccessDatabase(databaseName);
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
      return readTimeout;
    }
  }

  /** A user in a database it has no access to. */
  private record Stranger(String name) implements SecurityDatabaseUser {
    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return false;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return false;
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return false;
    }

    @Override
    public String getName() {
      return name;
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
