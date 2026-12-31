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
package com.arcadedb.query.sql.parser;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.query.literal.LiteralParameterizer;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExecutionPlan;
import com.arcadedb.query.sql.executor.InternalExecutionPlan;
import com.arcadedb.security.SecurityHelper;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * This class is an LRU cache for already prepared SQL execution plans. It stores itself in the storage as a resource. It also acts
 * an an entry point for the SQL executor.
 * <p>
 * Every accessor synchronizes on {@code this}, deliberately trading the finer-grained locking a previous version had
 * (a separate lock for the map versus {@link #invalidationEpoch}) for the atomicity {@link #put} needs to check-and-
 * insert without a race against a concurrent {@link #invalidate()} (issue #6671). {@link #get} - called on every
 * cached query execution - now contends with the much rarer {@link #put}/{@link #invalidate}, rather than with
 * nothing; deliberate, since correctness here outweighs the lock-contention cost on a path this infrequent relative
 * to query execution itself.
 *
 * @author Luigi Dell'Aquila (luigi.dellaquila-(at)-gmail.com)
 */
public class ExecutionPlanCache {
  private final DatabaseInternal                   db;
  private final Map<String, InternalExecutionPlan> map;
  private int                                      mapSize;
  // the characters of the keys of the map, bounded by LiteralParameterizer.MAX_CACHED_TEXT_TOTAL
  private long                                     textTotal;
  /**
   * How many times this cache has been invalidated. A counter rather than a timestamp (#8635): a plan built in the same
   * millisecond as the invalidation before it - routine right after a schema change - was refused by the
   * millisecond-granular comparison this replaces, although it was planned against the new schema.
   */
  private volatile long                               invalidationEpoch = 0;
  // how many plans were taken from the cache and how many were stored, so a test can tell a statement planned once from one
  // planned every time. Diagnostic only: updated under the lock get() and put() already hold, nothing reads them on a query path
  private long                                        hits;
  private long                                        puts;

  /**
   * @param size the size of the cache
   */
  public ExecutionPlanCache(final DatabaseInternal db, final int size) {
    this.db = db;
    this.mapSize = Math.max(0, size);
    this.map = new LinkedHashMap<>(mapSize);
  }

  /**
   * The invalidation epoch a planner reads BEFORE it starts planning, and hands back to {@link #put}.
   */
  public long getInvalidationEpoch() {
    return invalidationEpoch;
  }

  /**
   * @param statement an SQL statement
   *
   * @return true if the corresponding executor is present in the cache
   */
  public boolean contains(final String statement) {
    // THE KEY IS COMPUTED BEFORE THE MONITOR IS TAKEN: IT READS THE PERMISSIONS OF THE USER, WHICH MAY REBUILD THEM FROM THE LIVE SCHEMA
    // UNDER THE DATABASE LOCK A DDL HOLDS WHILE IT WAITS FOR THIS MONITOR IN invalidate()
    final String key = SecurityHelper.planCacheKey(db, statement);
    synchronized (this) {
      return map.containsKey(key);
    }
  }

  /**
   * @return how many plans the cache holds
   */
  public synchronized int size() {
    return map.size();
  }

  /**
   * returns an already prepared SQL execution plan, taking it from the cache if it exists or creating a new one if it doesn't
   *
   * @param statement the SQL statement
   * @param context
   *
   * @return a statement executor from the cache
   */
  public ExecutionPlan get(final String statement, final CommandContext context) {
    if (isBypassed())
      return null;

    final InternalExecutionPlan cached;
    InternalExecutionPlan result = null;
    // A PLAN DECIDES, AT PLANNING TIME, WHETHER A SHORTCUT THAT NEVER READS THE RECORDS IS TAKEN, WHICH A USER WITH A READ RULE MUST
    // NOT GET: THE PLANS OF SUCH A USER ARE CACHED APART
    final String key = SecurityHelper.planCacheKey(db, statement);
    synchronized (this) {
      //LRU
      cached = map.remove(key);
      if (cached != null) {
        map.put(key, cached);
        result = cached.copy(context);
        hits++;
      }
    }

    // Checked outside the lock: it can read the database, under the database's own lock, which a DDL can hold while it
    // invalidates this cache. A plan no longer valid is planned again by the caller (issue #14905): it is not a hit, and it
    // leaves the cache, unless another thread replaced it meanwhile, so no later execution copies and checks it again even
    // when the new plan cannot be cached
    if (result != null && !result.isStillValid(context)) {
      synchronized (this) {
        hits--;
        if (map.remove(key, cached))
          textTotal -= key.length();
      }
      return null;
    }
    return result;
  }

  /**
   * Stores {@code plan} in the cache, unless a DDL has invalidated the cache since {@code planningEpoch} - the epoch
   * read when the caller began building this plan. Checking {@code planningEpoch} against {@link #invalidationEpoch} and
   * inserting into the map happen under the same lock this class uses for {@link #invalidate()}, so a DDL that
   * invalidates the cache concurrently with this call is guaranteed to either be observed here (the put is skipped)
   * or to run after this put returns (and clear it right back out) - it can never land in the gap between the check
   * and the insert the way two separately-locked calls could (issue #6671).
   *
   * @param statement     the SQL statement, used as the cache key
   * @param plan          the execution plan to cache
   * @param planningEpoch the {@link #getInvalidationEpoch()} read before planning began; the plan is discarded instead
   *                      of cached if a concurrent DDL invalidated the cache since, as the plan may have been built
   *                      against stale schema/index state
   */
  public void put(final String statement, final ExecutionPlan plan, final long planningEpoch) {
    // asked outside the lock: it reads the schema, whose lock a DDL can hold while it invalidates this cache
    if (!isBypassed())
      // the key too, outside the monitor: see contains()
      store(statement, SecurityHelper.planCacheKey(db, statement), plan, planningEpoch);
  }

  private synchronized void store(final String statement, final String key, final ExecutionPlan plan, final long planningEpoch) {
    if (statement.length() > LiteralParameterizer.MAX_CACHED_TEXT_LENGTH
        || statement.length() > LiteralParameterizer.MAX_CACHED_TEXT_TOTAL)
      // a plan grows with its statement: one of a long statement is built for its execution only
      return;
    if (invalidationEpoch != planningEpoch)
      // a DDL invalidated the cache after planning started: the plan may reference a dropped/renamed bucket or
      // index (or be missing a new one), so it must not be cached
      return;
    InternalExecutionPlan internal = (InternalExecutionPlan) plan;
    internal = internal.copy(null);
    if (map.put(key, internal) == null)
      textTotal += key.length();
    puts++;

    while (map.size() > mapSize || textTotal > LiteralParameterizer.MAX_CACHED_TEXT_TOTAL) {
      final Iterator<String> eldest = map.keySet().iterator();
      textTotal -= eldest.next().length();
      eldest.remove();
    }
  }

  /**
   * Whether the transaction of the calling thread neither takes plans from the cache nor leaves any there: an index is hidden from it
   * (issue #14689), which the plans of the others can read and its own do not.
   */
  public boolean isBypassed() {
    final TransactionContext tx = db.getTransactionIfExists();
    return tx != null && tx.hidesAnyIndex();
  }

  /** How many times a plan was taken from the cache since it was created. */
  public synchronized long getHitCount() {
    return hits;
  }

  /** How many plans were stored in the cache since it was created: a statement planned once adds one, however often it runs. */
  public synchronized long getPutCount() {
    return puts;
  }

  public synchronized void invalidate() {
    map.clear();
    textTotal = 0;
    ++invalidationEpoch;
  }

  /**
   * Invalidates the cache, as {@link #invalidate()}, and bounds it to {@code size} plans from now on (issue #10155): a plan is
   * what a setting read at planning time is baked into, and the size itself is a database setting.
   */
  public synchronized void resize(final int size) {
    mapSize = Math.max(0, size);
    invalidate();
  }

  public static ExecutionPlanCache instance(final DatabaseInternal db) {
    if (db == null)
      throw new IllegalArgumentException("DB cannot be null");

    return db.getExecutionPlanCache();
  }

}
