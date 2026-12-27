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

import com.arcadedb.security.SecurityDatabaseUser;

import java.util.function.Supplier;

/**
 * Reads records on behalf of an index that rebuilds itself or recounts its corpus. Such a read is not a read of a user: the READ
 * triggers of the type do not run for it, whatever thread it happens on. The read listeners registered through the Java API still
 * do, as one of them may be what makes the stored value readable (issue #12579).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class IndexMaintenanceReads {
  private IndexMaintenanceReads() {
  }

  /**
   * {@link Database#lookupByRID(RID, boolean)} without the READ triggers. The content is loaded here: a record that loads it at its
   * first property would do it after the end of this call, and run the triggers.
   */
  public static Record lookupByRID(final DatabaseInternal database, final RID rid) {
    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    final boolean previous = context.isIndexMaintenanceRead();
    context.setIndexMaintenanceRead(true);
    try {
      return database.lookupByRID(rid, true);
    } finally {
      context.setIndexMaintenanceRead(previous);
    }
  }

  /** Runs {@code body} on this thread: no read it makes fires a READ trigger. */
  public static void run(final DatabaseInternal database, final Runnable body) {
    call(database, () -> {
      body.run();
      return null;
    });
  }

  /** As {@link #run(DatabaseInternal, Runnable)}, for a body that answers something. */
  public static <T> T call(final DatabaseInternal database, final Supplier<T> body) {
    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    final boolean previous = context.isIndexMaintenanceRead();
    context.setIndexMaintenanceRead(true);
    try {
      return body.get();
    } finally {
      context.setIndexMaintenanceRead(previous);
    }
  }

  /**
   * As {@link #run(DatabaseInternal, Runnable)}, asking no permission either: for a body that reads what is already stored to keep an
   * index in step with it, and hands it to nobody. The values kept outside the record are read when they are asked for, so the body
   * is where they are decoded too.
   */
  public static void runWithoutPermissions(final DatabaseInternal database, final Runnable body) {
    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    final SecurityDatabaseUser user = context.getCurrentUser();
    context.setCurrentUser(null);
    try {
      run(database, body);
    } finally {
      context.setCurrentUser(user);
    }
  }

  /** Runs code of the application called by the index in the middle of its work: what it reads is a read of a user again. */
  public static void runApplicationCode(final DatabaseInternal database, final Runnable body) {
    final DatabaseContext.DatabaseContextTL context = contextOf(database);
    final boolean previous = context.isIndexMaintenanceRead();
    context.setIndexMaintenanceRead(false);
    try {
      body.run();
    } finally {
      context.setIndexMaintenanceRead(previous);
    }
  }

  /** Whether the read that is firing its events on this thread is one of an index. */
  public static boolean isRunning(final Database database) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    return context != null && context.isIndexMaintenanceRead();
  }

  private static DatabaseContext.DatabaseContextTL contextOf(final DatabaseInternal database) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    // The first use of the database on a thread of a build: the context any read would make
    return context != null ? context : DatabaseContext.INSTANCE.init(database);
  }
}
