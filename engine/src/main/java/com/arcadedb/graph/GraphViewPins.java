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

import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.security.SecurityHelper;

import java.util.concurrent.ConcurrentHashMap;

/**
 * The graph views one statement reads, each pinned at the snapshot it served when the statement first asked (issue #10415).
 * <p>
 * A view publishes a base numbered afresh on every rebuild, so a dense node id is only meaningful in the snapshot that handed it
 * out. A statement reads a view many times - an operator maps a vertex to its id, reads its neighbours, maps them back, and the
 * next operator of the plan takes those ids on - and a rebuild landing between two of those reads made the later ones read the
 * earlier ids as other vertices, without failing. Pinned here, every operator of the statement reads the same snapshot whatever
 * the view does meanwhile: the pin is taken when the statement first reads the view, never at plan time (plans are cached and
 * outlive any snapshot), and dropped with the statement.
 * <p>
 * Held by the context a statement executes with - opened by the SQL {@code SELECT} and {@code MATCH} statements and by every
 * top-level Cypher plan - and shared with the contexts derived from it: sub-queries, nested plans, parallel workers. A statement
 * of a script opens its own, so a statement that follows a {@code COMMIT} reads what was committed. Where no statement opened
 * one, {@link #pin(CommandContext, GraphTraversalProvider)} pins for the caller alone, which keeps that caller's reads together.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class GraphViewPins {
  private final ConcurrentHashMap<GraphTraversalProvider, GraphTraversalProvider> pins;
  private final boolean                                                           nodesWithheld;
  private final LastCommit                                                        lastCommit;

  /** The pins taken since the statement last committed, null until it does. One for all the scopes of a statement. */
  private static final class LastCommit {
    private volatile ConcurrentHashMap<GraphTraversalProvider, GraphTraversalProvider> pins;
  }

  public GraphViewPins() {
    this(new ConcurrentHashMap<>(4), false, new LastCommit());
  }

  private GraphViewPins(final ConcurrentHashMap<GraphTraversalProvider, GraphTraversalProvider> pins, final boolean nodesWithheld,
      final LastCommit lastCommit) {
    this.pins = pins;
    this.nodesWithheld = nodesWithheld;
    this.lastCommit = lastCommit;
  }

  /**
   * The scope of a part of this statement whose rows are read after another part has written, a branch of a UNION next to one that
   * writes (issue #15997): the same pins, under which {@link #withholdsNodes} answers true. A node of a view loads its record only
   * when a property the view does not hold is asked for, and would then show what the other part wrote.
   */
  public GraphViewPins withholdingNodes() {
    return nodesWithheld ? this : new GraphViewPins(pins, true, lastCommit);
  }

  /**
   * Called when this statement has committed and goes on, as {@code CALL { } IN TRANSACTIONS} does after each batch: what starts from
   * here on reads the views as they are now (issue #15593). What is running already keeps the pins it has.
   * Only the thread that runs the statement calls it, between two batches: never a worker that reads for the statement in parallel.
   */
  public void statementCommitted() {
    lastCommit.pins = new ConcurrentHashMap<>(4);
  }

  /**
   * The scope of a subquery body that starts now: this one, or after a commit of the statement one that reads the views as that commit
   * left them. The body reads the graph as it is, so it must not read a view as it was before (issue #15593).
   */
  public GraphViewPins forBody() {
    final ConcurrentHashMap<GraphTraversalProvider, GraphTraversalProvider> current = lastCommit.pins;
    return current == null || current == pins ? this : new GraphViewPins(current, nodesWithheld, lastCommit);
  }

  /**
   * Whether a step run on {@code context} must take the nodes it answers from the records and not from a view, see
   * {@link #withholdingNodes()}. A read that answers no node, such as a count, needs not ask.
   */
  public static boolean withholdsNodes(final CommandContext context) {
    final GraphViewPins pins = context != null ? context.getGraphViewPins() : null;
    return pins != null && pins.nodesWithheld;
  }

  /**
   * {@code provider} as this statement reads it: pinned on first use, the same pin on every later one.
   *
   * @return null for a null provider
   */
  public GraphTraversalProvider pin(final GraphTraversalProvider provider) {
    if (provider == null)
      return null;
    final GraphTraversalProvider pinned = pins.get(provider);
    if (pinned != null)
      return pinned;
    final GraphTraversalProvider fresh = pinnedOrLive(provider);
    if (fresh == provider)
      return provider;
    final GraphTraversalProvider raced = pins.putIfAbsent(provider, fresh);
    return raced != null ? raced : fresh;
  }

  /**
   * {@code provider} as the statement {@code context} belongs to reads it, or pinned for the caller alone when no statement
   * opened a scope.
   *
   * @return null for a null provider
   */
  public static GraphTraversalProvider pin(final CommandContext context, final GraphTraversalProvider provider) {
    if (provider == null)
      return null;
    final GraphViewPins pins = context != null ? context.getGraphViewPins() : null;
    if (pins == null)
      return pinAlone(provider);
    final GraphTraversalProvider pinned = pins.pins.get(provider);
    if (pinned != null)
      return pinned;
    // The first read of the view by this statement: a plan may hold a view it was built with for another user, which this one
    // may not read all of. The lookups never select such a view for this user, and the plans that hold one are not reused for
    // this user, so this only stops a plan that slipped past both
    final Database database = context.getDatabase();
    if (database != null && !GraphTraversalProviderRegistry.isReadableByCurrentUser(database, provider))
      throw new SecurityException(
          "User '" + SecurityHelper.currentUser(database).getName() + "' is not allowed to read every record of the graph view '"
              + provider.getName() + "'");
    return pins.pin(provider);
  }

  /**
   * {@code provider} pinned for a caller that reads it on its own, outside any statement scope: a count that walks the records
   * and asks the view per vertex, a function evaluated once. Every read of that caller then belongs to one snapshot.
   *
   * @return null for a null provider
   */
  public static GraphTraversalProvider pinAlone(final GraphTraversalProvider provider) {
    return provider != null ? pinnedOrLive(provider) : null;
  }

  /**
   * The provider pinned, or the provider itself when it has nothing to pin yet: a view that was never built has no snapshot,
   * and a read of it fails just as it did before this pin existed. That fallback is not kept in the scope, and needs not be:
   * a caller handed the live view of a view with no snapshot reads nothing from it, every read failing the same way, so a later
   * caller of the statement that pins the view once it is built cannot mix two snapshots. A view whose restore from disk is
   * deferred is not such a view: {@code pinned()} waits for the restore. The only {@link IllegalStateException} {@code pinned()}
   * raises is the one for a view with no snapshot.
   */
  private static GraphTraversalProvider pinnedOrLive(final GraphTraversalProvider provider) {
    try {
      return provider.pinned();
    } catch (final IllegalStateException e) {
      return provider;
    }
  }
}
