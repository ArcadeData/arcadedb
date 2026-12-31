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
package com.arcadedb.query.opencypher.optimizer.plan;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.query.opencypher.executor.operators.CartesianProduct;
import com.arcadedb.query.opencypher.executor.operators.GAVExpandAll;
import com.arcadedb.query.opencypher.executor.operators.GAVExpandInto;
import com.arcadedb.query.opencypher.executor.operators.GAVFusedChainOperator;
import com.arcadedb.query.opencypher.executor.operators.GAVVarLengthExpand;
import com.arcadedb.query.opencypher.executor.operators.NodeHashJoin;
import com.arcadedb.query.opencypher.executor.operators.PhysicalOperator;
import com.arcadedb.query.opencypher.executor.operators.ValueHashJoin;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;

import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Physical execution plan.
 * Represents "how" the query will be executed - the optimized operator tree.
 *
 * This is the output of the optimizer and input to the execution engine.
 * The plan is a tree of physical operators that will be converted to execution steps.
 */
public class PhysicalPlan {
  private static final GraphTraversalProvider[] NO_VIEWS = new GraphTraversalProvider[0];
  private static final String[]                 NO_TYPES = new String[0];

  private final LogicalPlan logicalPlan;
  private final AnchorSelection anchor;
  private final PhysicalOperator rootOperator;
  private final double totalEstimatedCost;
  private final long totalEstimatedCardinality;
  private final boolean indexOrdered;
  private final boolean firstWithIndexOrdered;
  /** The plans of the segments of the statement by their first clause (#15769), null for the plan of one operator tree. */
  private final Map<Integer, PhysicalPlan> segments;
  // The views the planner passed over because they were not ready, see passesOverAReadyView(). Set once, before the plan is put
  // in the plan cache; volatile so the threads reusing the plan see it whatever map the cache keeps plans in
  private volatile GraphTraversalProvider[] viewsPassedOver = NO_VIEWS;
  // What is asked of a user who reuses the plan, see getReadTypes() and isSharedWithCurrentUser(). Set once, as the views are
  private volatile String[] readTypes = NO_TYPES;
  private volatile boolean  estimatedForItsUser;
  // The last answer of isSharedWithCurrentUser(), as a statement run for each row of another one asks it every time
  private volatile Sharing  lastSharing;

  /** Whether the plan is shared with the users of an access state, see {@link SecurityDatabaseUser#getAccessState()}. */
  private record Sharing(Object access, boolean shared) {
  }

  public PhysicalPlan(final LogicalPlan logicalPlan, final AnchorSelection anchor,
                     final double totalEstimatedCost, final long totalEstimatedCardinality) {
    this(logicalPlan, anchor, null, totalEstimatedCost, totalEstimatedCardinality);
  }

  public PhysicalPlan(final LogicalPlan logicalPlan, final AnchorSelection anchor,
                     final PhysicalOperator rootOperator,
                     final double totalEstimatedCost, final long totalEstimatedCardinality) {
    this(logicalPlan, anchor, rootOperator, totalEstimatedCost, totalEstimatedCardinality, false, false);
  }

  public PhysicalPlan(final LogicalPlan logicalPlan, final AnchorSelection anchor,
                     final PhysicalOperator rootOperator,
                     final double totalEstimatedCost, final long totalEstimatedCardinality, final boolean indexOrdered,
                     final boolean firstWithIndexOrdered) {
    this.logicalPlan = logicalPlan;
    this.anchor = anchor;
    this.rootOperator = rootOperator;
    this.totalEstimatedCost = totalEstimatedCost;
    this.totalEstimatedCardinality = totalEstimatedCardinality;
    this.indexOrdered = indexOrdered;
    this.firstWithIndexOrdered = firstWithIndexOrdered;
    this.segments = null;
  }

  private PhysicalPlan(final Map<Integer, PhysicalPlan> segments) {
    this.logicalPlan = null;
    this.anchor = null;
    this.rootOperator = null;
    double cost = 0;
    long cardinality = 0;
    boolean estimatedForItsUser = false;
    for (final PhysicalPlan segment : segments.values()) {
      cost += segment.totalEstimatedCost;
      cardinality = Math.max(cardinality, segment.totalEstimatedCardinality);
      estimatedForItsUser |= segment.estimatedForItsUser;
    }
    this.totalEstimatedCost = cost;
    this.totalEstimatedCardinality = cardinality;
    this.indexOrdered = false;
    this.firstWithIndexOrdered = false;
    this.segments = segments;
    this.estimatedForItsUser = estimatedForItsUser;
  }

  /**
   * The plan of a statement whose segments of MATCH clauses are planned one by one (#15769): it has no operator tree of its own,
   * and holds the plan of each segment, keyed by the position of the segment's first clause in the statement. The checks a reused
   * plan makes (the types its user may read, the views it reads) are made on this one and cover every segment.
   */
  public static PhysicalPlan ofSegments(final Map<Integer, PhysicalPlan> segments) {
    return new PhysicalPlan(Map.copyOf(segments));
  }

  /** Whether this is the plan of the segments of a statement, which has no operator tree of its own (#15769). */
  public boolean hasSegments() {
    return segments != null;
  }

  /** The plan of the segment that starts at clause {@code firstClause}, null when no plan of segments holds one there. */
  public PhysicalPlan getSegment(final int firstClause) {
    return segments != null ? segments.get(firstClause) : null;
  }

  /**
   * Whether the operator tree produces its rows in the order the statement's ORDER BY asks for, read from an index, so
   * the plan needs no sort (issue #8422).
   */
  public boolean isIndexOrdered() {
    return indexOrdered;
  }

  /**
   * Whether the operator tree produces its rows in the order the ORDER BY of the statement's first WITH asks for, read from
   * an index, so that WITH needs no sort (issue #12141). The rows reach it straight from the MATCH clauses. Told by position
   * rather than by the clause, because a cached plan runs against the statement as parsed again.
   */
  public boolean isFirstWithIndexOrdered() {
    return firstWithIndexOrdered;
  }

  /**
   * Returns the logical plan this physical plan was derived from.
   */
  public LogicalPlan getLogicalPlan() {
    return logicalPlan;
  }

  /**
   * Returns the anchor selection (starting point) for execution.
   */
  public AnchorSelection getAnchor() {
    return anchor;
  }

  /**
   * Returns the root physical operator of the plan.
   */
  public PhysicalOperator getRootOperator() {
    return rootOperator;
  }

  /**
   * Returns the total estimated cost of this plan.
   */
  public double getTotalEstimatedCost() {
    return totalEstimatedCost;
  }

  /**
   * Returns the total estimated cardinality (final row count).
   */
  public long getTotalEstimatedCardinality() {
    return totalEstimatedCardinality;
  }

  /**
   * Generates an EXPLAIN output for this physical plan.
   * Shows the operator tree with costs and cardinalities.
   */
  /**
   * Whether an operator of this plan reads a Graph Analytical View that can no longer serve it: it went stale (and is
   * not to be used stale), was dropped, or is being rebuilt. A plan picks its view when it is planned, so a cached plan
   * would otherwise keep reading a view the planner would no longer choose; the caller plans again instead.
   */
  public boolean readsAnUnavailableView() {
    if (segments != null) {
      for (final PhysicalPlan segment : segments.values())
        if (segment.readsAnUnavailableView())
          return true;
      return false;
    }
    return readsAnUnavailableView(rootOperator);
  }

  private static boolean readsAnUnavailableView(final PhysicalOperator operator) {
    if (operator == null)
      return false;
    final GraphTraversalProvider provider;
    if (operator instanceof GAVExpandAll expand)
      provider = expand.getProvider();
    else if (operator instanceof GAVExpandInto expand)
      provider = expand.getProvider();
    else if (operator instanceof GAVFusedChainOperator chain)
      provider = chain.getProvider();
    else if (operator instanceof GAVVarLengthExpand expand)
      provider = expand.getProvider();
    else
      provider = null;
    if (provider != null && !provider.isReady())
      return true;
    if (operator instanceof NodeHashJoin join)
      return readsAnUnavailableView(join.getLeftChild()) || readsAnUnavailableView(join.getRightChild());
    if (operator instanceof CartesianProduct product && readsAnUnavailableView(product.getRight()))
      return true;
    if (operator instanceof ValueHashJoin join && readsAnUnavailableView(join.getRight()))
      return true;
    return readsAnUnavailableView(operator.getChild());
  }

  /** Records the types the patterns of the statement read, as {@code ReadPatternTypes} finds them. */
  public void setReadTypes(final String[] typeNames) {
    this.readTypes = typeNames;
  }

  /** The types a user has to be granted the read of to run this plan. The array is not to be modified. */
  public String[] getReadTypes() {
    return readTypes;
  }

  /** Records whether an estimate the plan was chosen by covers only the vertex types its user may read. */
  public void setEstimatedForItsUser(final boolean estimatedForItsUser) {
    this.estimatedForItsUser = estimatedForItsUser;
  }

  /**
   * Whether the plan is the one for the user bound to the database's context too: a pattern with no label is costed over the vertex
   * types its user may read, so such a plan is shared only among the users who may read them all.
   */
  public boolean isSharedWithCurrentUser(final DatabaseInternal database) {
    if (!estimatedForItsUser)
      return true;
    final SecurityDatabaseUser user = SecurityHelper.currentUser(database);
    if (user == null)
      return true;

    // Read before the types are asked for: a change in between leaves an answer no later state matches
    final Object access = user.getAccessState();
    final Sharing last = lastSharing;
    if (access != null && last != null && last.access == access)
      return last.shared;
    final boolean shared = SecurityHelper.canReadEveryVertexType(database);
    if (access != null)
      lastSharing = new Sharing(access, shared);
    return shared;
  }

  /**
   * Records the Graph Analytical Views the planner would have read but passed over because they were not ready, as recorded by
   * {@link com.arcadedb.graph.GraphTraversalProviderRegistry#recordViewsPassedOver()} while this plan was built.
   */
  public void setViewsPassedOver(final GraphTraversalProvider[] views) {
    this.viewsPassedOver = views != null ? views : NO_VIEWS;
  }

  /**
   * Whether a Graph Analytical View this plan passed over because it was not ready (restoring after a reopen, building, stale
   * and not to be used stale) can serve it now. The mirror of {@link #readsAnUnavailableView()}: a plan that walks the records
   * never picks the view up by itself, so a cached plan would keep running at the speed of no view at all while the view
   * reports READY (issue #9587); the caller plans again instead.
   * <p>
   * Asks {@link GraphTraversalProvider#isReady()} on purpose, not a side-effect-free status read: the planner's own lookup asks it
   * too, and for a view whose deferred restore is pending that call is what dispatches it. A view dropped since is no concern:
   * dropping one is a schema change, which empties the plan cache.
   */
  public boolean passesOverAReadyView() {
    for (final GraphTraversalProvider view : viewsPassedOver)
      if (view.isReady())
        return true;
    return false;
  }

  public String explain() {
    final StringBuilder sb = new StringBuilder();
    sb.append("Physical Plan:\n");
    sb.append("-------------\n");
    if (segments != null) {
      for (final Map.Entry<Integer, PhysicalPlan> segment : new TreeMap<>(segments).entrySet())
        sb.append("\nSegment at clause ").append(segment.getKey()).append(":\n").append(segment.getValue().explain());
      return sb.toString();
    }
    sb.append("Anchor: ").append(anchor).append("\n");

    if (rootOperator != null) {
      sb.append("\nOperator Tree:\n");
      sb.append(rootOperator.explain(0));
    }

    sb.append("\nEstimated Cost: ").append(String.format(Locale.ROOT, "%.2f", totalEstimatedCost)).append("\n");
    sb.append("Estimated Rows: ").append(totalEstimatedCardinality).append("\n");

    return sb.toString();
  }

  @Override
  public String toString() {
    if (segments != null)
      return "PhysicalPlan{segments=" + new TreeMap<>(segments) + '}';
    return "PhysicalPlan{" +
        "anchor=" + anchor +
        ", cost=" + String.format(Locale.ROOT, "%.2f", totalEstimatedCost) +
        ", cardinality=" + totalEstimatedCardinality +
        '}';
  }
}
