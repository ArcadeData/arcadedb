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
public class BreadthFirstTraverseStep extends AbstractTraverseStep {

  // The entry points come from the previous step in blocks, one walk per block, and what a block visited is not walked again by the next. With a bound on the
  // walk (MAXDEPTH, or a WHILE that may read $depth) that loses records: an entry point a block reached through a path of d hops is skipped by the block it
  // belongs to, where it starts at depth 0, so what lies within the bound of it but beyond the bound of the first path is never reached. A bounded walk keeps the
  // smallest depth it reached each record at and walks a record again, and only walks it, when a block reaches it nearer; a record is emitted once, as ever. An
  // unbounded walk has expanded everything a record reaches the first time and keeps the cheap path.
  private final boolean           bounded;
  private final Map<RID, Integer> bestDepthByRid = new HashMap<>();
  private final EdgeIdentitySet   emitted        = new EdgeIdentitySet();

  public BreadthFirstTraverseStep(final List<TraverseProjectionItem> projections, final WhereClause whileClause, final PInteger maxDepth,
      final CommandContext context) {
    this(projections, whileClause, null, maxDepth, context);
  }

  public BreadthFirstTraverseStep(final List<TraverseProjectionItem> projections, final WhereClause whileClause, final WhereClause postFilter,
      final PInteger maxDepth, final CommandContext context) {
    super(projections, whileClause, postFilter, maxDepth, context);
    this.bounded = maxDepth != null || whileClause != null;
  }

  @Override
  protected void fetchNextEntryPoints(final CommandContext context, final int nRecords) {
    final ResultSet nextN = getPrev().syncPull(context, nRecords);
    while (nextN.hasNext()) {
      final Result item = toTraverseResult(nextN.next());
      if (item == null) {
        continue;
      }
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

      if (item.isElement() && (bounded ?
          improvesDepth(item.getElement().get().getIdentity(), 0) :
          !traversed.contains(item.getElement().get().getIdentity()))) {
        tryAddEntryPointAtTheEnd(item, context);
        markTraversed(item.getElement().get().getIdentity());
      } else if (item.getProperty(RID_PROPERTY) instanceof Identifiable) {
        tryAddEntryPointAtTheEnd(item, context);
        markTraversed(((Identifiable) item.getProperty(RID_PROPERTY)).getIdentity());
      }
    }
  }

  @Override
  protected void fetchNextResults(final CommandContext context, final int nRecords) {
    if (!this.entryPoints.isEmpty()) {
      final TraverseResult item = (TraverseResult) this.entryPoints.removeFirst();
      // A row emitted stays charged until it is handed downstream; one filtered out leaves the frontier here. A record walked again because a later block reached it
      // nearer was emitted the first time (see bounded)
      final RID rid = bounded ? item.getIdentity().orElse(null) : null;
      if ((postFilter == null || postFilter.matchesFilters(item, context)) && (rid == null || emitted.add(rid)))
        this.results.add(item);
      else
        releaseFrontier(item);
      // Test the depth first: the projection (an out() loads the vertex and its edge segment) must not run on vertices that can no longer expand
      final Integer depth = item.depth != null ? item.depth : (Integer) item.getMetadata("$depth");
      if (this.maxDepth == null || this.maxDepth.getValue().intValue() > depth)
        for (final TraverseProjectionItem proj : projections) {
          final Object nextStep = proj.execute(item, context);
          addNextEntryPoints(nextStep, depth + 1, (TraverseHops) item.getMetadata("$path"), (TraverseHops) item.getMetadata("$stack"), context);
        }
    }
  }

  private void addNextEntryPoints(final Object nextStep, final int depth, final TraverseHops path, final TraverseHops stack,
      final CommandContext context) {
    if (nextStep instanceof Identifiable identifiable) {
      addNextEntryPoint(identifiable, depth, path, stack, context);
    } else if (nextStep instanceof Iterable iterable) {
      addNextEntryPoints(iterable.iterator(), depth, path, stack, context);
    } else if (nextStep instanceof Map map) {
      addNextEntryPoints(map.values().iterator(), depth, path, stack, context);
    } else if (nextStep instanceof Result result) {
      addNextEntryPoint(result, depth, path, context);
    }
  }

  private void addNextEntryPoints(final Iterator nextStep, final int depth, final TraverseHops path, final TraverseHops stack,
      final CommandContext context) {
    while (nextStep.hasNext()) {
      addNextEntryPoints(nextStep.next(), depth, path, stack, context);
    }
  }

  private void addNextEntryPoint(final Identifiable nextStep, final int depth, final TraverseHops path, final TraverseHops stack,
      final CommandContext context) {
    if (bounded ? !improvesDepth(nextStep.getIdentity(), depth) : this.traversed.contains(nextStep.getIdentity()))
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

    if (bounded ?
        !improvesDepth(nextStep.getElement().get().getIdentity(), depth) :
        this.traversed.contains(nextStep.getElement().get().getIdentity()))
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

  /**
   * Records {@code depth} as the smallest depth {@code rid} was reached at and returns true when it improves on any depth recorded before, so the caller queues the
   * record to be walked (again).
   */
  private boolean improvesDepth(final RID rid, final int depth) {
    final Integer previous = bestDepthByRid.get(rid);
    if (previous != null && previous <= depth)
      return false;
    bestDepthByRid.put(rid, depth);
    return true;
  }

  /** A bounded walk keeps, for each record visited, an entry of {@link #bestDepthByRid} and one of {@link #emitted} besides the visited set. */
  @Override
  protected int visitedEntryBytes() {
    return bounded ? 2 * VISITED_ENTRY_BYTES + HeapEstimator.HASH_ENTRY_BYTES + 3 * HeapEstimator.OBJECT_BYTES : VISITED_ENTRY_BYTES;
  }

  private void tryAddEntryPoint(final Result res, final CommandContext context) {
    if (whileClause == null || whileClause.matchesFilters(res, context)) {
      this.entryPoints.addLast(res);
      chargeFrontier(res);
    }

    if (res.isElement()) {
      markTraversed(res.getElement().get().getIdentity());
    } else if (res.getProperty(RID_PROPERTY) instanceof Identifiable) {
      markTraversed(((Identifiable) res.getProperty(RID_PROPERTY)).getIdentity());
    }
  }

  private void tryAddEntryPointAtTheEnd(final Result res, final CommandContext context) {
    if (whileClause == null || whileClause.matchesFilters(res, context)) {
      this.entryPoints.add(res);
      chargeFrontier(res);
    }

    if (res.isElement()) {
      markTraversed(res.getElement().get().getIdentity());
    } else if (res.getProperty(RID_PROPERTY) instanceof Identifiable) {
      markTraversed(((Identifiable) res.getProperty(RID_PROPERTY)).getIdentity());
    }
  }

  @Override
  public ExecutionStep copy(final CommandContext context) {
    return new BreadthFirstTraverseStep(this.projections, this.whileClause == null ? null : this.whileClause.copy(),
        this.postFilter == null ? null : this.postFilter.copy(), this.maxDepth == null ? null : this.maxDepth.copy(), context);
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final StringBuilder result = new StringBuilder();
    result.append(spaces);
    result.append("+ BREADTH-FIRST TRAVERSE \n");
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
