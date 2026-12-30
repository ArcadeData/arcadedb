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

import com.arcadedb.engine.LocalBucket;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * The read events of the records a lookup loads, kept back while it loads them and fired once it has settled on what it returns.
 * <p>
 * A lookup that needs one committed state loads its records again when a commit was published meanwhile, and in the end loads them
 * with the publications held off ({@code ConsistentKeyLookup}). A listener or a READ trigger is code of the application, which
 * may write: run in the middle of that, it would be a commit the lookup has to start again for. Fired by {@link #fire} at the end, it
 * runs once for each record returned.
 * <p>
 * Between {@link #begin} and {@link #end} no read event fires on this thread for the database. Used by one thread.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class DeferredReadEvents {
  // For tests: called in the middle of a lookup, on its thread, each time it loads a record whose events are kept back
  private static volatile Runnable                recordLoadedObserver;

  private final DatabaseInternal                  database;
  private final DatabaseContext.DatabaseContextTL context;
  // The very instances whose events were kept back: a record of the transaction's cache, for which no event fires, is not one
  private       Set<Record>                       records;
  private       DeferredReadEvents                outer;

  public DeferredReadEvents(final DatabaseInternal database) {
    this.database = database;
    final DatabaseContext.DatabaseContextTL current = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
    this.context = current != null ? current : DatabaseContext.INSTANCE.init(database);
  }

  /** Starts keeping back. Every call must be paired with {@link #end()} in a {@code finally}. */
  public void begin() {
    outer = context.getDeferredReadEvents();
    context.setDeferredReadEvents(this);
  }

  public void end() {
    context.setDeferredReadEvents(outer);
    outer = null;
  }

  /** For tests only: null removes it. */
  public static void setRecordLoadedObserver(final Runnable observer) {
    recordLoadedObserver = observer;
  }

  void add(final Record record) {
    if (records == null)
      records = Collections.newSetFromMap(new IdentityHashMap<>());
    records.add(record);
    final Runnable observer = recordLoadedObserver;
    if (observer != null)
      observer.run();
  }

  /** Whether no event was kept back: there is nothing to fire. */
  public boolean isEmpty() {
    return records == null;
  }

  /**
   * Fires the events kept back for {@code record}, if any. Called after {@link #end()}.
   *
   * @return the record to serve, which a listener may have replaced, or null when a listener hides it
   */
  public Record fire(final Record record) {
    if (records == null || record == null || !records.remove(record))
      return record;
    final RID rid = record.getIdentity();
    final LocalBucket bucket = database.getSchema().getEmbedded().getBucketByIdIfExists(rid.getBucketId());
    if (bucket != null && !bucket.fireBeforeReadEvents(rid))
      return null;
    return database.invokeAfterReadEvents(record);
  }
}
