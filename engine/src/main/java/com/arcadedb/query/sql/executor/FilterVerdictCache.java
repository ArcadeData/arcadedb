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
package com.arcadedb.query.sql.executor;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.FunctionCall;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.MethodCall;
import com.arcadedb.query.sql.parser.SimpleNode;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.query.sql.parser.SubQueryCollector;
import com.arcadedb.query.sql.parser.SuffixIdentifier;

import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;

/**
 * Remembers, for one execution of a statement, the verdict a collection filter's condition gave for each record it was
 * applied to: the {@code [deleted_at IS NULL AND status = :status]} of {@code out('OF_RECORD')[...]}. When many rows
 * reach the same few records through the traversal - 70 chunks of one document reaching that document - the
 * condition runs once per distinct record instead of once per row (issue #12344). The parenthesized condition of
 * {@code CONTAINS}, {@code CONTAINSVALUE}, {@code CONTAINSANY} and {@code CONTAINSALL} is applied to every item of a
 * collection the same way, and remembers its verdicts here too ({@link #matches}, issue #13963).
 * <p>
 * <b>Why that is sound.</b> A verdict is reused only for a condition that {@link #isCacheable(BooleanExpression)} admits: one
 * that reads nothing but the record it is applied to and the statement's parameters, with every call a built-in that
 * answers the same within one execution. Given that, the verdict is a function of the record's content, which
 * {@link DatabaseInternal#getModificationCount()} vouches for: the cache is dropped whenever the counter moves, so a
 * change made while the caller is still iterating is seen by the next row. The parameters are part of the premise too:
 * the cache remembers the parameter map it was filled under and starts over if a later evaluation runs under another.
 * <p>
 * <b>Threading.</b> Not thread-safe, by design: an instance belongs to one {@link CommandContext}, and is only handed
 * out for that context ({@link #of(CommandContext)}). A parallel-scan worker evaluates on its own copy of the context,
 * which finds the owner's cache up the hierarchy, does not own it, and so builds its own.
 */
public final class FilterVerdictCache {
  /** The key the cache is stored under in its context's {@link CommandContext#getCachedValue(String) cached values}. */
  public static final String CONTEXT_KEY = "$$filterVerdictCache$$";

  private final CommandContext                            owner;
  private final int                                       maxEntries;
  private final Map<BooleanExpression, Map<RID, Boolean>> verdicts = new IdentityHashMap<>();
  private       Map<String, Object>                       inputParameters;
  private       long                                      modificationCount;
  private       int                                       size;
  private       long                                      hits;
  private       long                                      misses;

  private FilterVerdictCache(final CommandContext owner, final int maxEntries, final long modificationCount) {
    this.owner = owner;
    this.maxEntries = maxEntries;
    this.modificationCount = modificationCount;
    this.inputParameters = owner.getInputParameters();
  }

  /**
   * The cache of {@code context}, created on first use, or {@code null} when verdicts cannot be remembered: the cache is
   * disabled by configuration, or the database does not track its modifications.
   */
  public static FilterVerdictCache of(final CommandContext context) {
    if (context == null)
      return null;

    final Object cached = context.getCachedValue(CONTEXT_KEY);
    if (cached instanceof FilterVerdictCache cache && cache.owner == context)
      return cache;

    final DatabaseInternal database = context.getDatabase();
    if (database == null)
      return null;
    final int maxEntries = database.getConfiguration().getValueAsInteger(GlobalConfiguration.SQL_FILTER_VERDICT_CACHE_SIZE);
    if (maxEntries <= 0)
      return null;
    final long modificationCount = database.getModificationCount();
    if (modificationCount < 0)
      return null;

    final FilterVerdictCache cache = new FilterVerdictCache(context, maxEntries, modificationCount);
    context.setCachedValue(CONTEXT_KEY, cache);
    return cache;
  }

  /**
   * The identity a verdict on {@code item} can be remembered under, or {@code null} when it cannot: the item is not a
   * record, is not stored yet, or carries changes not saved to the database (its verdict is then not the stored record's).
   */
  public static RID keyOf(final Object item) {
    if (!(item instanceof Identifiable identifiable))
      return null;
    if (item instanceof MutableDocument document && document.isDirty())
      return null;
    final RID rid = identifiable.getIdentity();
    return rid != null && rid.isValid() ? rid : null;
  }

  /**
   * The verdict remembered for {@code condition} applied to the record {@code rid}, or {@code null} on a miss (the caller
   * then evaluates the condition and hands the verdict to {@code store}, as {@link #matches} does).
   */
  public Boolean lookup(final BooleanExpression condition, final RID rid) {
    validate();
    final Map<RID, Boolean> byRecord = verdicts.get(condition);
    final Boolean verdict = byRecord == null ? null : byRecord.get(rid);
    if (verdict == null)
      ++misses;
    else
      ++hits;
    return verdict;
  }

  /**
   * Remembers {@code verdict} for {@code condition} applied to {@code rid}, unless the database changed since the
   * {@link #lookup} that missed, which left the cache at {@code modificationCountAtLookup}: the verdict may then describe
   * either state, so it is not a safe entry. Comparing against the counter of that lookup, not only the cache's current
   * one, matters when conditions nest: a nested lookup that ran after the change has already revalidated the cache.
   */
  private void store(final BooleanExpression condition, final RID rid, final boolean verdict, final long modificationCountAtLookup) {
    if (!isValid()) {
      validate();
      return;
    }
    if (modificationCount != modificationCountAtLookup)
      return;
    if (size >= maxEntries)
      return;
    if (verdicts.computeIfAbsent(condition, k -> new HashMap<>()).put(rid, verdict) == null)
      ++size;
  }

  /**
   * The verdict of {@code condition} on the record {@code item}: the one remembered in {@code verdicts} when there is one,
   * otherwise evaluated, and remembered when the item is a stored record. A {@code null} cache evaluates every time: the
   * caller passes one only for a condition {@link #isCacheable(BooleanExpression)} admits.
   */
  public static boolean matches(final BooleanExpression condition, final Identifiable item, final FilterVerdictCache verdicts,
      final CommandContext context) {
    final RID rid = verdicts != null ? keyOf(item) : null;
    if (rid == null)
      return Boolean.TRUE.equals(condition.evaluate(item, context));

    final Boolean cached = verdicts.lookup(condition, rid);
    if (cached != null)
      return cached;

    // THE LOOKUP LEFT THE CACHE VALID AT THIS COUNTER: A NESTED LOOKUP CAN MOVE IT DURING THE EVALUATION
    final long modificationCountAtLookup = verdicts.modificationCount;
    final boolean verdict = Boolean.TRUE.equals(condition.evaluate(item, context));
    verdicts.store(condition, rid, verdict, modificationCountAtLookup);
    return verdict;
  }

  public long getHits() {
    return hits;
  }

  public long getMisses() {
    return misses;
  }

  public int size() {
    return size;
  }

  private boolean isValid() {
    return owner.getDatabase().getModificationCount() == modificationCount && owner.getInputParameters() == inputParameters;
  }

  private void validate() {
    if (!isValid()) {
      verdicts.clear();
      size = 0;
      modificationCount = owner.getDatabase().getModificationCount();
      inputParameters = owner.getInputParameters();
    }
  }

  /**
   * Whether the verdict of {@code condition} on a record is a function of that record and the statement's parameters
   * alone, so that it can be remembered per record:
   * <ul>
   * <li>no context variable is read: no {@code $current}, {@code $parent}, LET variable, nor the variable a subquery
   * extracted from the condition is bound to (all of them can change from one row to the next);</li>
   * <li>no statement is nested in it, since a subquery can reach the outer row through {@code $parent};</li>
   * <li>every function and method is a built-in that answers the same within one execution, the rule the correlated
   * LET cache applies ({@link CorrelatedSubQueryCache#isNodeCacheable(SimpleNode)});</li>
   * <li>no method argument reads a record or calls anything: a method evaluates its arguments against
   * {@code $current}, the row the filter runs for, not against the record the condition is applied to.</li>
   * </ul>
   */
  public static boolean isCacheable(final BooleanExpression condition) {
    return condition != null && SqlAstInspector.allNodesMatch(condition, FilterVerdictCache::isNodeCacheable);
  }

  private static boolean isNodeCacheable(final SimpleNode node) {
    if (node instanceof Statement)
      return false;

    if (node instanceof Identifier identifier && isContextVariable(identifier.getStringValue()))
      return false;

    if (node instanceof MethodCall call) {
      if (!CorrelatedSubQueryCache.isNodeCacheable(call))
        return false;
      for (final Expression param : call.params)
        if (!SqlAstInspector.allNodesMatch(param, FilterVerdictCache::isRecordFree))
          return false;
      return true;
    }

    return CorrelatedSubQueryCache.isNodeCacheable(node);
  }

  private static boolean isRecordFree(final SimpleNode node) {
    return !(node instanceof SuffixIdentifier || node instanceof FunctionCall || node instanceof MethodCall || node instanceof Statement);
  }

  private static boolean isContextVariable(final String name) {
    return name != null && !name.isEmpty() && (name.charAt(0) == '$' || SubQueryCollector.isGeneratedAlias(name));
  }
}
