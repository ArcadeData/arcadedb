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
package com.arcadedb.query.opencypher.query;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.query.literal.LiteralParameterizer;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.SimpleCypherStatement;
import com.arcadedb.query.opencypher.ast.UnionStatement;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.planner.KnownLabels;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.utility.MostUsedCache;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Frequency-based cache for OpenCypher execution plans. Caches optimized physical plans to avoid
 * expensive query optimization (statistics collection, cost estimation, plan selection) on every execution.
 * <p>
 * Uses {@link MostUsedCache} which keeps the 75% most frequently accessed plans when eviction occurs.
 * This is ideal for query plans since frequently-executed queries benefit most from caching, while
 * one-off queries naturally get evicted.
 * <p>
 * Caching plans provides dramatic performance improvements:
 * - Avoids statistics collection (100-200ms per query)
 * - Skips optimization rules and cost calculations (50-200ms per query)
 * - Eliminates plan building overhead (50-100ms per query)
 * <p>
 * Total savings: 200-500ms per cached query execution.
 * <p>
 * {@link #put} and {@link #invalidate()} synchronize on {@code this}, so the {@code invalidationEpoch} check and the
 * insert into {@code cache} happen atomically with respect to a concurrent invalidation (issue #6671). {@link #get}
 * does not need that lock - it never reads {@link #invalidationEpoch} - and instead relies on {@code cache} being a
 * {@link Collections#synchronizedMap} for its own thread safety, so the frequent read path stays uncontended by the
 * much rarer {@code put}/{@code invalidate}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CypherPlanCache {
  private final DatabaseInternal database;
  /**
   * Keyed by the query string, by {@link Variant} for a plan good for some executions of the query only, or by {@link Body} for the plan
   * of a subquery body.
   */
  private final MostUsedCache<Object, PhysicalPlan> plans;
  private final Map<Object, PhysicalPlan> cache;
  /**
   * How many times this cache has been invalidated. A counter rather than a timestamp (#8635): a plan built in the same
   * millisecond as the invalidation before it was refused by the millisecond-granular comparison this replaces.
   */
  private volatile long invalidationEpoch = 0;

  /**
   * The key of a plan of {@code query} that not every execution of it may run.
   *
   * @param withoutViews whether it is the plan a transaction holding uncommitted changes runs in a database with Graph Analytical Views
   *                     (issue #15852). It reads no view, while the one under the query string may, so neither can stand in for the other
   * @param labels       the dynamic labels it was made for, {@link KnownLabels#cacheId()} (#15593)
   */
  private record Variant(String query, boolean withoutViews, Object labels) {
  }

  private static Object keyOf(final String query, final boolean withoutViews, final KnownLabels labels) {
    return withoutViews || labels.cacheId() != null ? new Variant(query, withoutViews, labels.cacheId()) : query;
  }

  /**
   * The key of the plan of a subquery body (#15593): the body as parsed, which the statement cache hands to every execution of its
   * statement, the names of the row it starts from, and the dynamic labels the plan was made for, {@link KnownLabels#cacheId()}.
   * {@code fineGrained} keeps the plans of the users with a read rule apart, as {@link SecurityHelper#planCacheKey} does for a query.
   */
  private record Body(CypherStatement body, Set<String> seedNames, boolean seedsGlobal, boolean withoutViews, Object labels,
                      boolean fineGrained) {
    @Override
    public boolean equals(final Object other) {
      return other instanceof Body that && body == that.body // NOPMD: by identity, the plan is of this parsed body
          && seedsGlobal == that.seedsGlobal && withoutViews == that.withoutViews && fineGrained == that.fineGrained
          && seedNames.equals(that.seedNames)
          && Objects.equals(labels, that.labels);
    }

    @Override
    public int hashCode() {
      return System.identityHashCode(body);
    }
  }

  /**
   * Creates a new plan cache.
   *
   * @param database the database instance
   * @param size     maximum number of plans to cache (frequency-based eviction when exceeded)
   */
  public CypherPlanCache(final DatabaseInternal database, final int size) {
    this.database = database;
    // Use MostUsedCache wrapped in synchronizedMap for thread-safety
    // MostUsedCache is better than LRU for plans since frequently-used queries should stay cached
    this.plans = new MostUsedCache<>(size, LiteralParameterizer.MAX_CACHED_TEXT_TOTAL, CypherPlanCache::textLengthOf);
    this.cache = Collections.synchronizedMap(plans);
  }

  /**
   * Gets a cached physical plan for a query.
   *
   * @param query the OpenCypher query string (used as cache key)
   * @return the cached PhysicalPlan, or null if not in cache
   */
  public PhysicalPlan get(final String query) {
    return isBypassed() ? null : cache.get(SecurityHelper.planCacheKey(database, query));
  }

  /**
   * Gets the plan cached for the executions of a query that are given the same dynamic labels.
   *
   * @param query        the OpenCypher query string
   * @param withoutViews whether the execution is given no Graph Analytical View: its plans are kept apart
   * @param labels       the dynamic labels of the execution
   * @return the cached PhysicalPlan, or null if not in cache
   */
  public PhysicalPlan get(final String query, final boolean withoutViews, final KnownLabels labels) {
    return isBypassed() || !labels.isCacheable() ? null : cache.get(keyOf(SecurityHelper.planCacheKey(database, query), withoutViews, labels));
  }

  /**
   * Puts a physical plan into the cache, unless a DDL has invalidated the cache since {@code planningEpoch} - the
   * epoch read when the caller began building this plan. Without this guard a plan built against a schema that a concurrent
   * {@code DROP INDEX}/{@code ALTER TYPE}/create-index already made stale could be cached right after the
   * invalidation that was supposed to keep it out, leaving future executions running against a dropped/renamed
   * bucket or index (or missing a new one) until the next invalidation happens to clear it (issue #6671). The check
   * and the insert run under the same lock as {@link #invalidate()}, so a concurrent invalidation is guaranteed to
   * either be observed here (the put is skipped) or to run after this put returns (and clear it right back out).
   *
   * @param query         the OpenCypher query string (cache key)
   * @param plan          the optimized PhysicalPlan to cache
   * @param planningEpoch the {@link #getInvalidationEpoch()} read before planning began
   */
  public void put(final String query, final PhysicalPlan plan, final long planningEpoch) {
    put(query, false, KnownLabels.NONE, plan, planningEpoch);
  }

  /**
   * As {@link #put(String, PhysicalPlan, long)}, for a plan made while the Graph Analytical Views of the database were withheld from the
   * transaction, or for these dynamic labels: only {@link #get(String, boolean, KnownLabels)} with the same returns it. It counts
   * towards the size of the cache as any other plan.
   */
  public void put(final String query, final boolean withoutViews, final KnownLabels labels, final PhysicalPlan plan,
      final long planningEpoch) {
    if (labels.isCacheable() && query.length() <= LiteralParameterizer.MAX_CACHED_TEXT_LENGTH)
      putPlan(keyOf(SecurityHelper.planCacheKey(database, query), withoutViews, labels), plan, planningEpoch);
  }

  /** The plan cached for a subquery body started from a row of these names, with these dynamic labels, or null. */
  public PhysicalPlan getBody(final CypherStatement body, final Set<String> seedNames, final boolean seedsGlobal,
      final boolean withoutViews, final KnownLabels labels) {
    return isBypassed() || !labels.isCacheable() ? null :
        cache.get(new Body(body, seedNames, seedsGlobal, withoutViews, labels.cacheId(), SecurityHelper.hasFineGrainedReadRules(database)));
  }

  /** As {@link #put}, for the plan of a subquery body: only {@link #getBody} returns it. */
  public void putBody(final CypherStatement body, final Set<String> seedNames, final boolean seedsGlobal, final boolean withoutViews,
      final KnownLabels labels, final PhysicalPlan plan, final long planningEpoch) {
    if (labels.isCacheable())
      putPlan(new Body(body, Set.copyOf(seedNames), seedsGlobal, withoutViews, labels.cacheId(),
          SecurityHelper.hasFineGrainedReadRules(database)), plan, planningEpoch);
  }

  /**
   * Whether the transaction of the calling thread neither takes plans from the cache nor leaves any there: an index is hidden from it
   * (issue #14689), which the plans of the others can read and its own do not.
   */
  private boolean isBypassed() {
    final TransactionContext tx = database.getTransactionIfExists();
    return tx != null && tx.hidesAnyIndex();
  }

  /** The characters of the text a plan is of, by its key. */
  private static int textLengthOf(final Object key) {
    return switch (key) {
      case String query -> query.length();
      case Variant variant -> variant.query().length();
      case Body body -> textLengthOf(body.body());
      default -> 0;
    };
  }

  private static int textLengthOf(final CypherStatement body) {
    if (body instanceof SimpleCypherStatement simple)
      return simple.getTextLength();
    int length = 0;
    if (body instanceof UnionStatement union)
      for (final CypherStatement branch : union.getLeafQueries())
        length += textLengthOf(branch);
    return length;
  }

  private void putPlan(final Object key, final PhysicalPlan plan, final long planningEpoch) {
    // asked outside the lock: it reads the schema, whose lock a DDL can hold while it invalidates this cache
    if (isBypassed())
      return;
    synchronized (this) {
      if (invalidationEpoch != planningEpoch)
        return;
      cache.put(key, plan);
    }
  }

  /**
   * Checks if a plan is in the cache.
   *
   * @param query the query string
   * @return true if a plan for this query is cached
   */
  public boolean contains(final String query) {
    return cache.containsKey(SecurityHelper.planCacheKey(database, query));
  }

  /**
   * Invalidates all cached plans.
   * Should be called when schema changes make cached plans invalid (e.g., index additions/deletions,
   * type definitions changes).
   */
  public void invalidate() {
    synchronized (this) {
      cache.clear();
      ++invalidationEpoch;
    }
  }

  /**
   * Invalidates all cached plans, as {@link #invalidate()}, and bounds the cache to {@code size} plans from now on (issue #10155):
   * a plan is what a setting read at planning time is baked into, and the size itself is a database setting.
   *
   * @param size maximum number of plans to cache
   */
  public void resize(final int size) {
    synchronized (this) {
      // the lock Collections.synchronizedMap takes for every call on the map, so no get() meets the cache half resized
      synchronized (cache) {
        plans.resize(size);
      }
      ++invalidationEpoch;
    }
  }

  /**
   * The invalidation epoch a planner reads BEFORE it starts planning, and hands back to {@link #put}.
   *
   * @return how many times this cache has been invalidated
   */
  public long getInvalidationEpoch() {
    return invalidationEpoch;
  }

  /**
   * Returns the current cache size.
   *
   * @return number of cached plans
   */
  public int size() {
    return cache.size();
  }

  /**
   * Clears the cache (alias for invalidate).
   */
  public void clear() {
    invalidate();
  }
}
