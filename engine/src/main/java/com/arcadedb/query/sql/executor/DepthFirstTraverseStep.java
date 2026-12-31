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
import com.arcadedb.query.sql.parser.PInteger;
import com.arcadedb.query.sql.parser.TraverseProjectionItem;
import com.arcadedb.query.sql.parser.WhereClause;

import java.util.*;

import static com.arcadedb.schema.Property.RID_PROPERTY;

/**
 * Created by luigidellaquila on 26/10/16.
 */
public class DepthFirstTraverseStep extends AbstractTraverseStep {

  // Relaxation so TRAVERSE ... MAXDEPTH d returns the correct d-hop ball. A depth-first walk can reach a node through a long path before a short one; the
  // legacy code recorded only that first-arrival depth and gated subtree expansion on it, so when MAXDEPTH fell between the two path lengths a whole subtree was
  // wrongly pruned and the result became non-monotonic in d (issue #5159). We instead keep the smallest depth seen per node (AbstractTraverseStep.improvesDepth)
  // and re-expand it whenever a strictly shorter path arrives, so every node reachable within d hops is expanded. Nodes are still emitted once. On single-path
  // graphs no relaxation fires, so the walk is byte-for-byte identical to before.
  // Only a depth-sensitive walk (AbstractTraverseStep.depthSensitive) relaxes. In any other one the first visit of a node expands everything it reaches, so a
  // shorter path would re-walk a subtree emitted already, quadratic on a chain with shortcuts (issue #14763): such a walk expands a node once and keeps no depth.
  // Its rows, their order, $depth and $path are the same, because the depths in the stack never decrease towards the top: a shorter path can only reach a node
  // that was emitted already, never one still queued.
  // The emitted set is kept in both: an entry point that is a projection row with a @rid column is queued even when its record was visited.
  // Same rationale as AbstractTraverseStep.traversed (issue #7480): a plain RidHashSet keys every lightweight edge
  // of a type to the same (bucket, placeholder position) pair, so this second dedup point needs the same fallback.
  private final EdgeIdentitySet emitted = new EdgeIdentitySet();

  public DepthFirstTraverseStep(final List<TraverseProjectionItem> projections, final WhereClause whileClause, final PInteger maxDepth,
      final CommandContext context) {
    this(projections, whileClause, null, maxDepth, context);
  }

  public DepthFirstTraverseStep(final List<TraverseProjectionItem> projections, final WhereClause whileClause, final WhereClause postFilter,
      final PInteger maxDepth, final CommandContext context) {
    super(projections, whileClause, postFilter, maxDepth, context);
  }

  @Override
  protected void fetchNextEntryPoints(final CommandContext context, final int nRecords) {
    final ResultSet nextN = getPrev().syncPull(context, nRecords);
    while (nextN.hasNext()) {
      final Result item = toTraverseResult(nextN.next());
      if (item == null)
        continue;

      ((ResultInternal) item).setMetadata("$depth", 0);

      TraverseHops stack = TraverseHops.emptyStack();
      if (item.getIdentity().isPresent())
        stack = stack.with(item.getIdentity().get());
      ((ResultInternal) item).setMetadata("$stack", stack);

      TraverseHops path = TraverseHops.emptyPath();
      if (item.getIdentity().isPresent()) {
        path = path.with(item.getIdentity().get());
      } else if (item.getProperty(RID_PROPERTY) != null) {
        path = path.with(item.getProperty(RID_PROPERTY));
      }
      ((ResultInternal) item).setMetadata("$path", path);

      // A record an earlier block reached through a path of d hops is still an entry point of the block it belongs to, where a depth-sensitive walk starts it at
      // depth 0 (issue #15109, see startsAWalk); emitted keeps its first emission only
      if (item.isElement() && startsAWalk(item.getElement().get().getIdentity())) {
        final RID rid = item.getElement().get().getIdentity();
        tryAddEntryPointAtTheEnd(item, context);
        markTraversed(rid);
      } else if (item.getProperty(RID_PROPERTY) instanceof Identifiable) {
        final RID rid = ((Identifiable) item.getProperty(RID_PROPERTY)).getIdentity();
        tryAddEntryPointAtTheEnd(item, context);
        markTraversed(rid);
        if (depthSensitive)
          setBestDepth(rid, 0);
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
      if (depthSensitive && rid != null) {
        final Integer best = bestDepth(rid);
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
          addNextEntryPoints(nextStep, depth + 1, (TraverseHops) item.getMetadata("$path"), (TraverseHops) item.getMetadata("$stack"), context);
        }
    }
  }

  private void addNextEntryPoints(final Object nextStep, final int depth, final TraverseHops path, final TraverseHops stack,
      final CommandContext context) {
    if (nextStep instanceof Identifiable identifiable)
      addNextEntryPoint(identifiable, depth, path, stack, context);
    else if (nextStep instanceof Iterable iterable)
      addNextEntryPoints(iterable.iterator(), depth, path, stack, context);
    else if (nextStep instanceof Map map)
      addNextEntryPoints(map.values().iterator(), depth, path, stack, context);
    else if (nextStep instanceof Result result)
      addNextEntryPoint(result, depth, path, context);
  }

  private void addNextEntryPoints(final Iterator nextStep, final int depth, final TraverseHops path, final TraverseHops stack,
      final CommandContext context) {
    while (nextStep.hasNext())
      addNextEntryPoints(nextStep.next(), depth, path, stack, context);
  }

  private void addNextEntryPoint(final Identifiable nextStep, final int depth, final TraverseHops path, final TraverseHops stack,
      final CommandContext context) {
    if (!startsAHop(nextStep.getIdentity(), depth))
      return;

    final TraverseResult res = new TraverseResult((Document) nextStep.getRecord());
    res.depth = depth;
    res.setMetadata("$depth", depth);

    res.setMetadata("$path", path.with(res.getIdentity().get()));
    res.setMetadata("$stack", stack.with(res.getIdentity().get()));

    tryAddEntryPoint(res, context);
  }

  private void addNextEntryPoint(final Result nextStep, final int depth, final TraverseHops path,
      final CommandContext context) {
    if (!nextStep.isElement())
      return;

    if (!startsAHop(nextStep.getElement().get().getIdentity(), depth))
      return;

    if (nextStep instanceof TraverseResult result) {
      result.depth = depth;
      result.setMetadata("$depth", depth);
      final TraverseHops newPath = nextStep.getIdentity().isPresent() ? path.with(nextStep.getIdentity().get().getIdentity()) : path;
      result.setMetadata("$path", newPath);
      result.setMetadata("$stack", newPath.reversed());

      tryAddEntryPoint(nextStep, context);
    } else {
      final TraverseResult res = new TraverseResult(nextStep.getElement().get());
      res.depth = depth;
      res.setMetadata("$depth", depth);
      final TraverseHops newPath = nextStep.getIdentity().isPresent() ? path.with(nextStep.getIdentity().get().getIdentity()) : path;
      res.setMetadata("$path", newPath);
      res.setMetadata("$stack", newPath.reversed());
      tryAddEntryPoint(res, context);
    }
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

  /** A record visited also takes one entry of {@link #emitted} and, in a depth-sensitive walk, one of the best-depth map. */
  @Override
  protected int visitedEntryBytes() {
    return depthSensitive ? DEPTH_TRACKED_ENTRY_BYTES : 2 * VISITED_ENTRY_BYTES;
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
