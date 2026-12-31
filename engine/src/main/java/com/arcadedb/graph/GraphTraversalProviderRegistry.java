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
package com.arcadedb.graph;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.WeakHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Predicate;
import java.util.logging.Level;

/**
 * Registry for {@link GraphTraversalProvider}s, keyed by {@link Database}.
 * <p>
 * The query planner queries this registry to find providers that can accelerate
 * graph traversals for a given database. Uses a {@link WeakHashMap} so that
 * entries for closed databases are eligible for GC after all providers are unregistered.
 * <p>
 * <b>Lifecycle note:</b> Registered providers (e.g. {@code GraphAnalyticalView}) typically
 * hold a strong reference back to the Database, which prevents the WeakHashMap key from being
 * GC-collected while any provider is registered. This is intentional — providers are explicitly
 * unregistered via {@link #unregister} during {@code drop()}/{@code shutdown()}, which removes
 * the strong reference chain and allows GC. The WeakHashMap acts as a safety net for any
 * leaked entries, not as the primary cleanup mechanism.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class GraphTraversalProviderRegistry {
  private static final WeakHashMap<Database, CopyOnWriteArrayList<GraphTraversalProvider>> REGISTRY = new WeakHashMap<>();

  /** How often {@link #awaitRestoring} looks again at the restore and runs the caller's abort check. */
  private static final long RESTORE_POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

  // Fast-path flag: when false, findProvider() returns null without acquiring the lock.
  // Updated under synchronized(REGISTRY) on every register/unregister/clearAll.
  // TOCTOU note: the volatile read in findProvider() can be transiently stale (e.g., a provider
  // was just registered but hasAnyProviders still reads false). This is acceptable because the
  // consequence is a missed optimization opportunity for a single query, not a correctness issue —
  // the next query will see the updated flag. The alternative (always locking) would add contention
  // on every query plan compilation across all databases, even when no providers exist.
  private static volatile boolean hasAnyProviders = false;

  // The recording open on this thread while a plan is built, null otherwise (issue #9587)
  private static final ThreadLocal<ViewsPassedOver> PASSED_OVER = new ThreadLocal<>();

  /**
   * The providers the lookups of one plan passed over: each could serve the request but was not ready (restoring, building, or
   * stale and not to be used stale). A plan built without a view picks it at no later point, so a cached plan keeps walking
   * the records after the view turns ready (issue #9587); whoever caches the plan keeps this list and plans again once one of
   * them is ready. Opened by {@link #recordViewsPassedOver()} and closed on the same thread; a recording opened inside
   * another one hands what it saw to the enclosing one when it is closed.
   */
  public static final class ViewsPassedOver implements AutoCloseable {
    private static final GraphTraversalProvider[] NONE = new GraphTraversalProvider[0];

    private final ViewsPassedOver          enclosing;
    private       GraphTraversalProvider[] views = NONE;

    private ViewsPassedOver(final ViewsPassedOver enclosing) {
      this.enclosing = enclosing;
    }

    private void add(final GraphTraversalProvider provider) {
      for (final GraphTraversalProvider view : views)
        if (view == provider)
          return;
      views = Arrays.copyOf(views, views.length + 1);
      views[views.length - 1] = provider;
    }

    /**
     * @return the providers passed over so far, empty when none was
     */
    public GraphTraversalProvider[] getViews() {
      return views;
    }

    @Override
    public void close() {
      if (enclosing == null) {
        PASSED_OVER.remove();
        return;
      }
      PASSED_OVER.set(enclosing);
      for (final GraphTraversalProvider view : views)
        enclosing.add(view);
    }
  }

  /**
   * Starts recording, on the calling thread, the providers that the lookups of this class pass over because they are not
   * ready. To be closed on the same thread, in a try-with-resources.
   */
  public static ViewsPassedOver recordViewsPassedOver() {
    final ViewsPassedOver recording = new ViewsPassedOver(PASSED_OVER.get());
    PASSED_OVER.set(recording);
    return recording;
  }

  private static void passedOver(final GraphTraversalProvider provider) {
    final ViewsPassedOver recording = PASSED_OVER.get();
    if (recording != null)
      recording.add(provider);
  }

  /**
   * Registers a traversal provider for a database, and drops the openCypher plans made without it: a cached plan never picks a
   * provider up by itself.
   */
  public static void register(final Database database, final GraphTraversalProvider provider) {
    final Database key = unwrap(database);
    synchronized (REGISTRY) {
      REGISTRY.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>()).add(provider);
      hasAnyProviders = true;
    }
    // After the provider can be found: a plan still being made without it is refused by the cache, as its epoch has moved
    if (key instanceof DatabaseInternal internal)
      internal.getCypherPlanCache().invalidate();
  }

  /**
   * Unregisters a traversal provider from a database.
   */
  public static void unregister(final Database database, final GraphTraversalProvider provider) {
    final Database key = unwrap(database);
    synchronized (REGISTRY) {
      final CopyOnWriteArrayList<GraphTraversalProvider> list = REGISTRY.get(key);
      if (list != null) {
        list.remove(provider);
        if (list.isEmpty())
          REGISTRY.remove(key);
      }
      hasAnyProviders = !REGISTRY.isEmpty();
    }
  }

  /**
   * Returns all registered providers for a database (unmodifiable snapshot).
   */
  public static List<GraphTraversalProvider> getProviders(final Database database) {
    if (!hasAnyProviders)
      return Collections.emptyList();
    final Database key = unwrap(database);
    synchronized (REGISTRY) {
      final CopyOnWriteArrayList<GraphTraversalProvider> list = REGISTRY.get(key);
      // CopyOnWriteArrayList's iterator already returns a snapshot — no need to copy into a new ArrayList
      return list != null ? Collections.unmodifiableList(list) : Collections.emptyList();
    }
  }

  /**
   * Returns true if any provider is registered for any database, without the lock/unwrap/WeakHashMap lookup
   * {@link #findProvider} needs once it establishes that. Lets a caller that would otherwise do non-trivial work
   * (e.g. building an edge-types array) just to pass it to {@link #findProvider} skip that work first in the
   * overwhelmingly common case where no provider is registered at all - the same single-volatile-read short
   * circuit {@link #findProvider} itself takes, exposed for callers that need it before they can call that method.
   */
  public static boolean hasAnyProviders() {
    return hasAnyProviders;
  }

  /**
   * Finds the first ready provider that covers all the given edge types <b>and every vertex type</b>.
   * <p>
   * A provider built over a subset of the vertex types maps only the vertices of those types, so the edges that leave
   * it are missing from its adjacency: a traversal handed such a provider answers the covered part of the graph (issue
   * #9301: 0 rows where the edges exist). Callers walking edges therefore get only a provider that can answer for
   * every vertex the walk can reach; a caller that handles an uncovered vertex type itself asks for
   * {@link #findProviderAllowingPartialVertexCoverage} instead.
   * <p>
   * A view whose deferred restore from disk is dispatched by this very call (the first lookup after a reopen), or is
   * already in flight, is waited for, up to {@link GlobalConfiguration#GAV_QUERY_RESTORE_AWAIT_TIMEOUT}: it is ready a fraction
   * of a second later, and the caller would otherwise read every record (issue #9240). Applies to the three lookups of this
   * class that select a view. A view that is only rebuilding after a commit is never waited for.
   * <p>
   * None is returned while the calling thread's transaction on {@code database} holds uncommitted changes: a
   * provider serves the committed graph only, so a query reading through it would not see its own transaction's
   * writes - a count push-down counted the committed edges and missed the one the transaction had just created
   * (found with issue #8335). Every caller already falls back to the records when no provider is found.
   * <p>
   * A provider is selected only for a user who may read every record it holds ({@link GraphTraversalProvider#isReadableBy}): it
   * answers without loading a record, so without the per-bucket read check the record path makes. Any other user gets the record
   * path, which applies that check. Applies to the three lookups of this class that select a view.
   *
   * @param database  the database
   * @param edgeTypes the edge types needed (null or empty = all types)
   * @return a matching ready provider, or null if none found
   */
  public static GraphTraversalProvider findProvider(final Database database, final String... edgeTypes) {
    return findReadyProvider(database, provider -> provider.coversVertexType(null), true, edgeTypes);
  }

  /**
   * {@link #findProvider(Database, String...)} for a read that runs now, on behalf of the statement {@code context} belongs to:
   * the provider as that statement reads it, pinned at one snapshot for the whole statement (issue #10415). Every caller that
   * reads through the provider it gets uses this form; the {@link Database} form is for the planner, whose plans are cached and
   * must hold the live view rather than a snapshot of it.
   */
  public static GraphTraversalProvider findProvider(final CommandContext context, final String... edgeTypes) {
    return GraphViewPins.pin(context, findProvider(context.getDatabase(), edgeTypes));
  }

  /** {@link #findProviderWithoutWaiting(Database, String...)}, pinned for the statement {@code context} belongs to (issue #10415). */
  public static GraphTraversalProvider findProviderWithoutWaiting(final CommandContext context, final String... edgeTypes) {
    return GraphViewPins.pin(context, findProviderWithoutWaiting(context.getDatabase(), edgeTypes));
  }

  /**
   * {@link #findProviderAllowingPartialVertexCoverage(Database, Predicate, String...)}, pinned for the statement {@code context}
   * belongs to (issue #10415).
   */
  public static GraphTraversalProvider findProviderAllowingPartialVertexCoverage(final CommandContext context,
      final Predicate<GraphTraversalProvider> coversWalk, final String... edgeTypes) {
    return GraphViewPins.pin(context, findProviderAllowingPartialVertexCoverage(context.getDatabase(), coversWalk, edgeTypes));
  }

  /**
   * Like {@link #findProvider}, but never waits for a view whose restore is in flight: it answers null for it, as the lookup did
   * before {@link GlobalConfiguration#GAV_QUERY_RESTORE_AWAIT_TIMEOUT} (issue #9240). For a caller that waits on its own, with an
   * abort check of its own, by {@link #awaitRestoring} and asks again.
   */
  public static GraphTraversalProvider findProviderWithoutWaiting(final Database database, final String... edgeTypes) {
    return findReadyProvider(database, provider -> provider.coversVertexType(null), false, edgeTypes);
  }

  /**
   * Like {@link #findProvider}, but the provider may cover only some of the vertex types. For a caller that checks the
   * vertex types it walks against {@link GraphTraversalProvider#coversVertexType(String)} (or reads the records of a
   * vertex the provider does not map) itself; every other caller must use {@link #findProvider}.
   */
  public static GraphTraversalProvider findProviderAllowingPartialVertexCoverage(final Database database,
      final String... edgeTypes) {
    return findReadyProvider(database, provider -> true, true, edgeTypes);
  }

  /**
   * Like {@link #findProviderAllowingPartialVertexCoverage(Database, String...)}, but only a provider accepted by
   * {@code coversWalk} is selected, so that with several views over the edge types one that cannot answer the walk
   * (it lacks an endpoint type) does not hide a later one that can. The predicate is a pure coverage check and runs
   * before {@link GraphTraversalProvider#isReady()}.
   */
  public static GraphTraversalProvider findProviderAllowingPartialVertexCoverage(final Database database,
      final Predicate<GraphTraversalProvider> coversWalk, final String... edgeTypes) {
    return findReadyProvider(database, coversWalk, true, edgeTypes);
  }

  private static GraphTraversalProvider findReadyProvider(final Database database,
      final Predicate<GraphTraversalProvider> coversVertexTypes, final boolean awaitRestore, final String[] edgeTypes) {
    // Fast path: single volatile read avoids lock, unwrap, and WeakHashMap lookup
    // when no providers are registered (the common case for most databases)
    if (!hasAnyProviders)
      return null;

    // Nothing is recorded as passed over here: a plan built in this state is cached only for executions in the same state (see
    // isAnyProviderWithheld()), which get no provider either. A caller that shares such plans with clean executions must record the
    // covering providers too (issue #9587)
    if (isUnseenByViews(database))
      return null;

    final CopyOnWriteArrayList<GraphTraversalProvider> list;
    synchronized (REGISTRY) {
      list = REGISTRY.get(unwrap(database));
    }
    if (list == null)
      return null;
    // CopyOnWriteArrayList iteration is safe outside the lock. Loop condition (not an explicit break/return
    // in the body) stops at the first match, so isReady() - which now dispatches a GraphAnalyticalView's
    // deferred restore-from-disk as a side effect, see #6641 - is never called on a provider past that point.
    GraphTraversalProvider found = null;
    // Shared by every provider this call waits for, set by the first wait (issue #9240)
    long deadlineNanos = 0;
    boolean deadlineSet = false;
    boolean mayWait = awaitRestore;
    // Resolved on the first provider that covers the request: most calls never get that far
    SecurityDatabaseUser user = null;
    boolean userResolved = false;
    final Iterator<GraphTraversalProvider> iterator = list.iterator();
    while (found == null && iterator.hasNext()) {
      final GraphTraversalProvider provider = iterator.next();
      // Type coverage first, readiness second: coversEdgeType() is a pure, side-effect-free config check,
      // while isReady()'s dispatch is not. Checking coverage first means isReady() - and its cost - only
      // ever runs on a provider that could actually be selected, not on every registered one #6632's
      // "a view a session never actually needs shouldn't cost anything" goal for a multi-view database.
      if (!coversEdgeTypes(provider, edgeTypes) || !coversVertexTypes.test(provider))
        continue;
      // A provider answers without loading a record, so without the read check of each bucket the record path makes: it serves
      // only a user who may read every record it holds, and any other user takes the record path, which checks
      if (!userResolved) {
        user = SecurityHelper.currentUser(database);
        userResolved = true;
      }
      if (user != null && !provider.isReadableBy(user))
        continue;
      if (provider.isReady())
        found = provider;
      else if (mayWait && provider.isRestoring()) {
        // isReady() just dispatched the deferred restore of this view, or found it already in flight: the view is ready a
        // fraction of a second later, which is cheaper to wait for than the record-by-record path the caller falls back to
        if (!deadlineSet) {
          final long awaitMs = database.getConfiguration().getValueAsLong(GlobalConfiguration.GAV_QUERY_RESTORE_AWAIT_TIMEOUT);
          if (awaitMs <= 0) {
            // not waiting: this view is skipped as before the setting existed, and a later ready view can still be selected
            mayWait = false;
            passedOver(provider);
            continue;
          }
          deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(awaitMs);
          deadlineSet = true;
        }
        parkWhileRestoring(List.of(provider), deadlineNanos, null);
        if (provider.isReady())
          found = provider;
        else {
          LogManager.instance().log(GraphTraversalProviderRegistry.class, Level.FINE,
              "GraphTraversalProvider '%s' is still restoring after the wait (arcadedb.gavQueryRestoreAwaitTimeout): the query takes the record path",
              provider.getName());
          passedOver(provider);
        }
      } else
        passedOver(provider);
    }
    if (found != null && found.isStale())
      LogManager.instance().log(GraphTraversalProviderRegistry.class, Level.FINE,
          "Using stale GraphTraversalProvider '%s' for query acceleration (data may not reflect latest commits)", found.getName());
    return found;
  }

  /**
   * Whether {@code provider} covers every requested edge type; {@code null} or empty asks for the provider's
   * whole-graph coverage. A pure configuration check with no side effects, unlike {@link GraphTraversalProvider#isReady()},
   * which can dispatch a deferred restore - which is why callers check coverage first.
   */
  static boolean coversEdgeTypes(final GraphTraversalProvider provider, final String[] edgeTypes) {
    if (edgeTypes == null || edgeTypes.length == 0)
      return provider.coversEdgeType(null);
    for (final String edgeType : edgeTypes)
      if (!provider.coversEdgeType(edgeType))
        return false;
    return true;
  }

  /**
   * Waits for the providers that could serve a request and are still {@link GraphTraversalProvider#isRestoring()
   * restoring}, so a caller whose first {@link #findProvider} came back empty only because it dispatched a deferred
   * restore can ask again once that restore has settled, instead of falling back to a record-by-record scan.
   * <p>
   * Only a provider that covers every requested edge type and every vertex type is considered: a view that cannot
   * serve the request is neither waited for nor, by this method, touched. The whole-graph fallback in
   * {@code AbstractAlgoProcedure#findReadyProvider} applies the same vertex-type rule, so a view this method skips is
   * never one that lookup would accept. A provider that is merely rebuilding after
   * a commit does not count as restoring. Every provider is waited for under one shared deadline, not one budget per
   * provider, and {@code abortCheck} runs at every poll so the caller's own command timeout and interrupt end the
   * wait (it is expected to throw to abort).
   * <p>
   * Does nothing while the calling thread has uncommitted changes, because {@link #findProvider} refuses to hand out
   * a provider in that case no matter how long it waits.
   *
   * @param edgeTypes  the edge types the request needs; {@code null} or empty for the whole graph
   * @param timeoutMs  the total time to wait, in milliseconds; zero or less does not wait
   * @param abortCheck called between polls; throws to abort the wait; may be null for a wait nothing can abort
   * except its own budget and a thread interrupt (which ends it and is left set for the caller)
   *
   * @return true if at least one covering provider was restoring when the call started; false if there was nothing to
   * wait for. Informational: a restore can end between the caller's first lookup and this call, so callers look
   * again either way
   */
  public static boolean awaitRestoring(final Database database, final String[] edgeTypes, final long timeoutMs,
      final Runnable abortCheck) {
    if (timeoutMs <= 0 || !hasAnyProviders || isUnseenByViews(database))
      return false;

    List<GraphTraversalProvider> restoring = null;
    final SecurityDatabaseUser user = SecurityHelper.currentUser(database);
    for (final GraphTraversalProvider provider : getProviders(database))
      if (coversEdgeTypes(provider, edgeTypes) && provider.coversVertexType(null) && (user == null || provider.isReadableBy(user))
          && provider.isRestoring()) {
        if (restoring == null)
          restoring = new ArrayList<>(2);
        restoring.add(provider);
      }
    if (restoring == null)
      return false;

    parkWhileRestoring(restoring, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs), abortCheck);
    return true;
  }

  /**
   * Parks the calling thread until none of {@code restoring} is restoring any more, the deadline passes, or the thread is
   * interrupted (the flag is left set). {@code abortCheck} runs at every poll and is expected to throw to abort.
   */
  private static void parkWhileRestoring(final List<GraphTraversalProvider> restoring, final long deadlineNanos,
      final Runnable abortCheck) {
    while (anyRestoring(restoring)) {
      if (abortCheck != null)
        abortCheck.run();
      final long remainingNanos = deadlineNanos - System.nanoTime();
      if (remainingNanos <= 0)
        break;
      LockSupport.parkNanos(Math.min(remainingNanos, RESTORE_POLL_NANOS));
      // parkNanos returns at once while the interrupt flag is set. A WorkGuard abort hook consumes the flag and throws,
      // so with it this line is never reached; a hook that leaves the flag alone (or none) would otherwise make the loop
      // spin until the deadline. The flag stays set: the caller sees the interrupt at its next check.
      if (Thread.currentThread().isInterrupted())
        break;
    }
  }

  private static boolean anyRestoring(final List<GraphTraversalProvider> providers) {
    for (int i = 0; i < providers.size(); i++)
      if (providers.get(i).isRestoring())
        return true;
    return false;
  }

  /**
   * Waits until all registered providers for a database are ready (or the timeout expires).
   * <p>
   * Use this after opening a database with persisted GAVs to ensure all CSR structures
   * are built before running performance-critical queries.
   * <pre>
   *   Database db = new DatabaseFactory(path).open();
   *   GraphTraversalProviderRegistry.awaitAll(db, 60, TimeUnit.SECONDS);
   *   // Now all GAVs are ready — queries will use CSR acceleration
   * </pre>
   *
   * @return true if all providers became ready within the timeout, false if some timed out
   */
  public static boolean awaitAll(final Database database, final long timeout, final TimeUnit unit) {
    if (!hasAnyProviders)
      return true;
    final CopyOnWriteArrayList<GraphTraversalProvider> list;
    synchronized (REGISTRY) {
      list = REGISTRY.get(unwrap(database));
    }
    if (list == null || list.isEmpty())
      return true;

    final long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
    for (final GraphTraversalProvider provider : list) {
      // A GraphAnalyticalView always goes through awaitReady(), regardless of isReady(): isReady() is
      // accurate (see #6641 - it reports not-ready while a deferred restore-from-disk, #6632, is still
      // unresolved rather than optimistically READY) but deliberately non-blocking, and this method's
      // whole point is to actually wait for the deferred read to resolve, not just to ask whether it
      // already has. awaitReady() is the one call that both triggers that read and blocks for it. It is
      // cheap/idempotent once nothing is pending (its own trigger call no-ops and the wait loop returns
      // immediately), so this costs nothing extra for an already-settled view.
      if (provider instanceof GraphAnalyticalView) {
        final long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0)
          return false;
        if (!((GraphAnalyticalView) provider).awaitReady(remainingNanos, TimeUnit.NANOSECONDS))
          return false;
        continue;
      }
      if (provider.isReady())
        continue;
    }
    return true;
  }

  /**
   * Removes all providers for a database.
   */
  public static void clearAll(final Database database) {
    synchronized (REGISTRY) {
      REGISTRY.remove(unwrap(database));
      hasAnyProviders = !REGISTRY.isEmpty();
    }
  }

  /**
   * True while {@link #findProvider} withholds every provider from the calling thread: some provider is registered, for this or
   * any other database of the JVM, and the thread's transaction on {@code database} holds uncommitted changes. Takes no lock, for
   * the callers that ask per vertex; {@link #isAnyProviderWithheld} tells whether this database has a provider to withhold.
   */
  public static boolean isWithheld(final Database database) {
    return hasAnyProviders && isUnseenByViews(database);
  }

  /**
   * {@link #isWithheld}, and {@code database} itself has a provider registered (issue #15852). A caller that caches plans built
   * around providers must keep the plans of this state apart: a plan cached by a clean execution would read the view past the
   * transaction's writes, and a plan built now, without a view, would keep the acceleration from clean executions.
   */
  public static boolean isAnyProviderWithheld(final Database database) {
    return isWithheld(database) && !getProviders(database).isEmpty();
  }

  /**
   * Whether the user bound to {@code database}'s context may read every record {@code provider} holds, the condition the lookups
   * of this class select a provider on (see {@link GraphTraversalProvider#isReadableBy}). For a caller that walks
   * {@link #getProviders} itself. No bound user (embedded use, an internal caller) may read everything.
   */
  public static boolean isReadableByCurrentUser(final Database database, final GraphTraversalProvider provider) {
    final SecurityDatabaseUser user = SecurityHelper.currentUser(database);
    return user == null || provider.isReadableBy(user);
  }

  /**
   * True when some provider registered for {@code database} is withheld from the user bound to its context, because that user may
   * not read every record it holds. A plan built for such a user leaves that provider out, and a plan built for another user may
   * hold it: a caller that caches plans built around providers must neither reuse nor cache a plan for this user. False with no
   * bound user, and with no provider registered (a single volatile read).
   */
  public static boolean isWithheldFromCurrentUser(final Database database) {
    if (!hasAnyProviders)
      return false;
    final SecurityDatabaseUser user = SecurityHelper.currentUser(database);
    if (user == null)
      return false;
    for (final GraphTraversalProvider provider : getProviders(database))
      if (!provider.isReadableBy(user))
        return true;
    return false;
  }

  private static boolean isUnseenByViews(final Database database) {
    if (DatabaseLinks.hasLinks(database))
      // A VIEW HOLDS THE VERTICES OF ITS OWN DATABASE, SO IT DROPS THE EDGES INTO A LINKED ONE (ISSUE #15819)
      return true;
    if (!(database instanceof DatabaseInternal internal))
      return false;
    final TransactionContext transaction = internal.getTransactionIfExists();
    return transaction != null && transaction.isActive() && transaction.hasChanges();
  }

  private static Database unwrap(final Database database) {
    return DatabaseInternal.unwrap(database);
  }
}
