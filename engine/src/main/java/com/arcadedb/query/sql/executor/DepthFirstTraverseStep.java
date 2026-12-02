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

import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.graph.EdgeIdentitySet;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.query.sql.parser.PInteger;
import com.arcadedb.query.sql.parser.TraverseProjectionItem;
import com.arcadedb.query.sql.parser.WhereClause;

import java.util.*;

import static com.arcadedb.schema.Property.RID_PROPERTY;

/**
 * Created by luigidellaquila on 26/10/16.
 */
public class DepthFirstTraverseStep extends AbstractTraverseStep {

  // Relaxation state so TRAVERSE ... MAXDEPTH d returns the correct d-hop ball. A depth-first walk can reach a node through a long path before a short one; the
  // legacy code recorded only that first-arrival depth and gated subtree expansion on it, so when MAXDEPTH fell between the two path lengths a whole subtree was
  // wrongly pruned and the result became non-monotonic in d (issue #5159). We instead keep the smallest depth seen per node and re-expand it whenever a strictly
  // shorter path arrives, so every node reachable within d hops is expanded. Nodes are still emitted once. On single-path graphs no relaxation fires, so the walk
  // is byte-for-byte identical to before.
  // Keyed by LightEdgeRID.distinctKey() for a lightweight edge: twin lightweight edges (same type and endpoints) are RID.equals, and a plain RID key
  // refused the second twin as "not a better depth" (issue #14764).
  private final Map<Object, Integer> bestDepthByRid = new HashMap<>();
  // The relaxation only matters when the depth a node is reached at can decide whether it is expanded: under MAXDEPTH, under a WHILE (which can read
  // $depth, $path, $stack or the traversed*() functions), or with a projection that reads a variable or a traversed*() function. Without any of them, every node is emitted once, on its first visit, so re-expanding a subtree
  // re-visits nodes already emitted and changes no row: it only made the walk quadratic on graphs with many shortcuts (issue #14763). Each node is then
  // expanded once, gated on the visited set as the breadth-first step does.
  private final boolean            relax;
  // Same rationale as AbstractTraverseStep.traversed (issue #7480): a plain RidHashSet keys every lightweight edge
  // of a type to the same (bucket, placeholder position) pair, so this second dedup point needs the same fallback.
  private final EdgeIdentitySet   emitted        = new EdgeIdentitySet();

  public DepthFirstTraverseStep(final List<TraverseProjectionItem> projections, final WhereClause whileClause, final PInteger maxDepth,
      final CommandContext context) {
    this(projections, whileClause, null, maxDepth, context);
  }

  public DepthFirstTraverseStep(final List<TraverseProjectionItem> projections, final WhereClause whileClause, final WhereClause postFilter,
      final PInteger maxDepth, final CommandContext context) {
    super(projections, whileClause, postFilter, maxDepth, context);
    // A projection is evaluated on the same row as the WHILE: one that reads a variable or a traversed*() function may also depend on the depth
    final String projectionText = this.projections.toString().toLowerCase(Locale.ENGLISH);
    this.relax = maxDepth != null || whileClause != null || projectionText.indexOf('$') >= 0 || projectionText.contains("traversed");
  }

  @Override
  protected void fetchNextEntryPoints(final CommandContext context, final int nRecords) {
    final ResultSet nextN = getPrev().syncPull(context, nRecords);
    while (nextN.hasNext()) {
      final Result item = toTraverseResult(nextN.next());
      if (item == null)
        continue;

      ((ResultInternal) item).setMetadata("$depth", 0);

      final List stack = new ArrayList();
      item.getIdentity().ifPresent(x -> stack.add(x));
      ((ResultInternal) item).setMetadata("$stack", stack);

      final List<Identifiable> path = new ArrayList<>();
      if (item.getIdentity().isPresent()) {
        path.add(item.getIdentity().get());
      } else if (item.getProperty(RID_PROPERTY) != null) {
        path.add(item.getProperty(RID_PROPERTY));
      }
      ((ResultInternal) item).setMetadata("$path", path);

      if (item.isElement() && !traversed.contains(item.getElement().get().getIdentity())) {
        final RID rid = item.getElement().get().getIdentity();
        tryAddEntryPointAtTheEnd(item, context);
        markTraversed(rid);
        if (relax)
          bestDepthByRid.put(depthKey(rid), 0);
      } else if (item.getProperty(RID_PROPERTY) instanceof Identifiable) {
        final RID rid = ((Identifiable) item.getProperty(RID_PROPERTY)).getIdentity();
        tryAddEntryPointAtTheEnd(item, context);
        markTraversed(rid);
        if (relax)
          bestDepthByRid.put(depthKey(rid), 0);
      }
    }
  }

  @Override
  protected void fetchNextResults(final CommandContext context, final int nRecords) {
    if (!this.entryPoints.isEmpty()) {
      final TraverseResult item = (TraverseResult) this.entryPoints.removeFirst();
      final Integer depth = item.depth != null ? item.depth : (Integer) item.getMetadata("$depth");
      final RID rid = item.getIdentity().orElse(null);

      // A strictly shorter path to this node was found after this copy was queued: a better-depth copy is (or was) in the queue, so this one is stale. Skipping it
      // avoids both a duplicate emission and a redundant (deeper) expansion; the better copy carries the correct depth and re-expands the subtree.
      if (relax && rid != null) {
        final Integer best = bestDepthByRid.get(depthKey(rid));
        if (best != null && depth > best) {
          releaseFrontier(item);
          return;
        }
      }

      // Emit each node at most once (its first non-stale visit). Non-element results carry no RID and keep the historical emit-always behavior.
      // A row emitted stays charged until it is handed downstream; the others leave the frontier here.
      if ((rid == null || emitted.add(rid)) && (postFilter == null || postFilter.matchesFilters(item, context)))
        this.results.add(item);
      else
        releaseFrontier(item);

      // Test the depth first: the projection (an out() loads the vertex and its edge segment) must not run on vertices that can no longer expand
      if (this.maxDepth == null || this.maxDepth.getValue().intValue() > depth)
        for (final TraverseProjectionItem proj : projections) {
          final Object nextStep = proj.execute(item, context);
          addNextEntryPoints(nextStep, depth + 1, (List) item.getMetadata("$path"), (List) item.getMetadata("$stack"), context);
        }
    }
  }

  private void addNextEntryPoints(final Object nextStep, final int depth, final List<Identifiable> path, final List<Identifiable> stack,
      final CommandContext context) {
    if (nextStep instanceof Identifiable identifiable)
      addNextEntryPoint(identifiable, depth, path, stack, context);
    else if (nextStep instanceof Iterable iterable)
      addNextEntryPoints(iterable.iterator(), depth, path, stack, context);
    else if (nextStep instanceof Map map)
      addNextEntryPoints(map.values().iterator(), depth, path, stack, context);
    else if (nextStep instanceof Result result)
      addNextEntryPoint(result, depth, path, stack, context);
  }

  private void addNextEntryPoints(final Iterator nextStep, final int depth, final List<Identifiable> path, final List<Identifiable> stack,
      final CommandContext context) {
    while (nextStep.hasNext())
      addNextEntryPoints(nextStep.next(), depth, path, stack, context);
  }

  private void addNextEntryPoint(final Identifiable nextStep, final int depth, final List<Identifiable> path, final List<Identifiable> stack,
      final CommandContext context) {
    if (!improvesDepth(nextStep.getIdentity(), depth))
      return;

    final TraverseResult res = new TraverseResult((Document) nextStep.getRecord());
    res.depth = depth;
    res.setMetadata("$depth", depth);

    final List<Identifiable> newPath = new ArrayList<>(path);
    newPath.add(res.getIdentity().get());
    res.setMetadata("$path", newPath);

    final List newStack = new ArrayList();
    newStack.add(res.getIdentity().get());
    newStack.addAll(stack);
    //    for (int i = 0; i < newPath.size(); i++) {
    //      newStack.offerLast(newPath.get(i));
    //    }
    res.setMetadata("$stack", newStack);

    tryAddEntryPoint(res, context);
  }

  private void addNextEntryPoint(final Result nextStep, final int depth, final List<Identifiable> path, final List<Identifiable> stack,
      final CommandContext context) {
    if (!nextStep.isElement())
      return;

    if (!improvesDepth(nextStep.getElement().get().getIdentity(), depth))
      return;

    if (nextStep instanceof TraverseResult result) {
      result.depth = depth;
      result.setMetadata("$depth", depth);
      final List<Identifiable> newPath = new ArrayList<>(path);
      nextStep.getIdentity().ifPresent(x -> newPath.add(x.getIdentity()));
      result.setMetadata("$path", newPath);

      final List reverseStack = new ArrayList(newPath);
      Collections.reverse(reverseStack);
      final List newStack = new ArrayList(reverseStack);
      result.setMetadata("$stack", newStack);

      tryAddEntryPoint(nextStep, context);
    } else {
      final TraverseResult res = new TraverseResult(nextStep.getElement().get());
      res.depth = depth;
      res.setMetadata("$depth", depth);
      final List<Identifiable> newPath = new ArrayList<>(path);
      nextStep.getIdentity().ifPresent(x -> newPath.add(x.getIdentity()));
      res.setMetadata("$path", newPath);

      final List reverseStack = new ArrayList(newPath);
      Collections.reverse(reverseStack);
      final List newStack = new ArrayList(reverseStack);
      res.setMetadata("$stack", newStack);
      tryAddEntryPoint(res, context);
    }
  }

  /**
   * Records {@code depth} as the new best (smallest) depth for {@code rid} when it strictly improves on any previously seen depth, returning true so the caller
   * queues the node for (re-)expansion. Returns false when a path of equal or smaller depth was already recorded, leaving the queue untouched. This relaxation is
   * what keeps MAXDEPTH monotonic: a node first reached through a long path is re-queued (and its subtree re-expanded) once a shorter path arrives.
   * Without {@link #relax} it only asks whether the node was visited.
   */
  private boolean improvesDepth(final RID rid, final int depth) {
    if (!relax)
      return !traversed.contains(rid);
    final Object key = depthKey(rid);
    final Integer prev = bestDepthByRid.get(key);
    if (prev != null && prev <= depth)
      return false;
    bestDepthByRid.put(key, depth);
    return true;
  }

  private static Object depthKey(final RID rid) {
    return rid instanceof LightEdgeRID light ? light.distinctKey() : rid;
  }

  private void tryAddEntryPoint(final Result res, final CommandContext context) {
    if (whileClause == null || whileClause.matchesFilters(res, context)) {
      this.entryPoints.addFirst(res);
      chargeFrontier(res);
    }

    if (res.isElement())
      markTraversed(res.getElement().get().getIdentity());
    else if (res.getProperty(RID_PROPERTY) instanceof Identifiable)
      markTraversed(((Identifiable) res.getProperty(RID_PROPERTY)).getIdentity());
  }

  private void tryAddEntryPointAtTheEnd(final Result res, final CommandContext context) {
    if (whileClause == null || whileClause.matchesFilters(res, context)) {
      this.entryPoints.add(res);
      chargeFrontier(res);
    }

    if (res.isElement())
      markTraversed(res.getElement().get().getIdentity());
    else if (res.getProperty(RID_PROPERTY) instanceof Identifiable)
      markTraversed(((Identifiable) res.getProperty(RID_PROPERTY)).getIdentity());
  }

  /** A record visited also takes an entry of {@link #bestDepthByRid} (a hash entry, its RID, its depth) and one of {@link #emitted}. */
  @Override
  protected int visitedEntryBytes() {
    return 2 * VISITED_ENTRY_BYTES + HeapEstimator.HASH_ENTRY_BYTES + 3 * HeapEstimator.OBJECT_BYTES;
  }

  @Override
  public ExecutionStep copy(final CommandContext context) {
    return new DepthFirstTraverseStep(this.projections, this.whileClause == null ? null : this.whileClause.copy(),
        this.postFilter == null ? null : this.postFilter.copy(), this.maxDepth == null ? null : this.maxDepth.copy(), context);
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final StringBuilder result = new StringBuilder();
    result.append(spaces);
    result.append("+ DEPTH-FIRST TRAVERSE \n");
    result.append(spaces);
    result.append("  ").append(projections.toString());
    if (whileClause != null) {
      result.append("\n");
      result.append(spaces);
      result.append("WHILE ").append(whileClause);
    }
    return result.toString();
  }
}
