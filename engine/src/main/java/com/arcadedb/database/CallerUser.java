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

import com.arcadedb.schema.CreatorScope;
import com.arcadedb.security.SecurityDatabaseUser;

import java.util.concurrent.Callable;

/**
 * Runs a task on another thread as the user who handed it over.
 * <p>
 * The permission checks of a database read the user bound to the thread that runs them, so a task that is handed to a pool of
 * the engine's own (the user code of the script and java engines) is given that user. The pool threads outlive the command, so
 * the user is bound for the duration of the task only and the one the thread had before is put back when the task ends, however
 * it ends.
 * <p>
 * How deep the caller is inside functions and triggers ({@link UserCodeNesting}) is carried the same way: what a function hands to
 * another thread is still run by that function.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class CallerUser {
  private CallerUser() {
  }

  /** The user bound to the calling thread for {@code database}, null when none is. */
  public static SecurityDatabaseUser current(final DatabaseInternal database) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    return context != null ? context.getCurrentUser() : null;
  }

  /**
   * Runs {@code task} on the calling thread as {@code user}, null for no user, and puts back the user the thread had before, however
   * the task ends. For code handed over earlier by another thread, a callback for example.
   */
  public static void runAs(final DatabaseInternal database, final SecurityDatabaseUser user, final Runnable task) {
    DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    if (context == null) {
      if (user == null) {
        task.run();
        return;
      }
      context = DatabaseContext.INSTANCE.init(database);
    }

    final SecurityDatabaseUser previous = context.getCurrentUser();
    context.setCurrentUser(user);
    try {
      task.run();
    } finally {
      context.setCurrentUser(previous);
    }
  }

  /**
   * Wraps a background task of the engine so that the triggers its reads fire run as the user the CALLING thread has at the time of
   * this call, or, when it has none, as one who may read the records of the database and nothing else. The task itself keeps running
   * with no user: what it reads makes a structure every user shares, whoever happened to start it. A task handed over by the task is
   * given the same user. Nothing is wrapped without a security manager (embedded use).
   */
  public static Runnable bindTriggers(final DatabaseInternal database, final Runnable task) {
    return bindTriggers(database, triggerUser(database), task);
  }

  /** Who the triggers of a task handed over now by the calling thread run as, see {@link #bindTriggers}. Null without a security manager. */
  public static LinkedCommit.TriggerUser triggerUser(final DatabaseInternal database) {
    if (database.getSecurity() == null)
      return null;

    final DatabaseContext.DatabaseContextTL callerContext = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    SecurityDatabaseUser user = callerContext != null ? callerContext.getCurrentUser() : null;
    if (user == null && callerContext != null && callerContext.getTriggerUser() != null)
      user = callerContext.getTriggerUser().user();
    return new LinkedCommit.TriggerUser(user != null ? user : CreatorScope.nobody(database), true);
  }

  /** As {@link #bindTriggers(DatabaseInternal, Runnable)}, for work made necessary by who {@link #triggerUser} answered earlier. */
  public static Runnable bindTriggers(final DatabaseInternal database, final LinkedCommit.TriggerUser triggerUser, final Runnable task) {
    if (triggerUser == null)
      return task;

    return () -> {
      DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
      final boolean created = context == null;
      if (created)
        try {
          context = DatabaseContext.INSTANCE.init(database);
        } catch (final RuntimeException e) {
          // The first use of the database by the task fails the same way: it is the one that reports it and releases who waits for it
          task.run();
          return;
        }

      final LinkedCommit.TriggerUser previous = context.getTriggerUser();
      context.setTriggerUser(triggerUser);
      try {
        task.run();
      } finally {
        context.setTriggerUser(previous);
        if (created)
          DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
      }
    };
  }

  /**
   * Wraps {@code task} so that, wherever it runs, it runs as the user bound to the CALLING thread at the time of this call.
   * Called on the thread that owns the command, as the user is read from it here.
   *
   * @param database the database the task works on, as the caller holds it
   * @param task     the work to hand over
   *
   * @return the task to submit in place of {@code task}
   */
  public static <T> Callable<T> bind(final DatabaseInternal database, final Callable<T> task) {
    final String databasePath = database.getDatabasePath();
    final DatabaseContext.DatabaseContextTL callerContext = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    final SecurityDatabaseUser user = callerContext != null ? callerContext.getCurrentUser() : null;

    final int nesting = UserCodeNesting.current();

    final Callable<T> asUser = () -> {
      // A THREAD THAT ALREADY HAS ITS CONTEXT KEEPS IT, TRANSACTION INCLUDED: A POOL THAT RUNS THE TASK ON THE SUBMITTING THREAD
      // (SATURATED) ENDS HERE, WITH THE SAME USER BOUND AS BEFORE
      DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
      if (context == null) {
        if (user == null)
          // NOTHING BOUND ON THIS THREAD, NOTHING TO BIND
          return task.call();
        // A FIRST USE OF THE DATABASE ON THIS THREAD: THE CONTEXT STAYS WITH THE THREAD AFTER THE TASK, LIKE THE ONE ANY DATABASE
        // CALL MAKES, AND ONLY THE USER IS TAKEN OFF IT
        context = DatabaseContext.INSTANCE.init(database);
      }

      final SecurityDatabaseUser previous = context.getCurrentUser();
      context.setCurrentUser(user);
      try {
        return task.call();
      } finally {
        context.setCurrentUser(previous);
      }
    };

    return () -> {
      final int previousNesting = UserCodeNesting.resume(nesting);
      try {
        return asUser.call();
      } finally {
        UserCodeNesting.exit(previousNesting);
      }
    };
  }
}
