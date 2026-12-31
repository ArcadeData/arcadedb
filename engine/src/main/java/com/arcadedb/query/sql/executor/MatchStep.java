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

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.parser.FieldMatchPathItem;
import com.arcadedb.query.sql.parser.MultiMatchPathItem;

import java.util.NoSuchElementException;

/**
 * @author Luigi Dell'Aquila
 */
public class MatchStep extends AbstractExecutionStep {
  protected final EdgeTraversal      edge;
  private         ResultSet          upstream;
  private         Result             lastUpstreamRecord;
  private         MatchEdgeTraverser traverser;
  private         Result             nextResult;
  /**
   * The previous step answered an empty batch: it has no more rows. Without it every probe of this step's end re-probed the
   * previous step twice (the drained batch, then a fresh one), so the end of an n-hop chain cost 2^n (issue #14853).
   */
  private         boolean            upstreamDrained;

  public MatchStep(final CommandContext context, final EdgeTraversal edge) {
    super(context);
    this.edge = edge;
  }

  @Override
  public void reset() {
    closeTraverser();
    this.upstream = null;
    this.lastUpstreamRecord = null;
    this.nextResult = null;
    this.upstreamDrained = false;
  }

  @Override
  public void close() {
    closeTraverser();
    super.close();
  }

  /** A traverser stopped before its end still holds the heap of its walk (issue #11501). */
  private void closeTraverser() {
    if (traverser != null) {
      traverser.close();
      traverser = null;
    }
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    // Built once per batch like the sibling steps, not once per row: fetchNext() runs for every row emitted,
    // and with a deadline configured forCommandDeadline() allocates.
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    return new ResultSet() {
      int localCount = 0;

      @Override
      public boolean hasNext() {
        if (localCount >= nRecords) {
          return false;
        }
        if (nextResult == null) {
          fetchNext(context, nRecords, guard);
        }
        return nextResult != null;
      }

      @Override
      public Result next() {
        if (localCount >= nRecords) {
          throw new NoSuchElementException();
        }
        if (nextResult == null) {
          fetchNext(context, nRecords, guard);
        }
        if (nextResult == null) {
          throw new NoSuchElementException();
        }
        final Result result = nextResult;
        fetchNext(context, nRecords, guard);
        localCount++;
        return result;
      }

    };
  }

  /**
   * @param guard a pattern edge that matches nothing walks the whole upstream inside a single call, so the
   *              command deadline is tested per candidate rather than per emitted row (issue #6266)
   */
  private void fetchNext(final CommandContext context, final int nRecords, final WorkGuard guard) {
    nextResult = null;
    if (upstreamDrained)
      return;
    while (true) {
      guard.check();
      if (traverser != null && traverser.hasNext(context)) {
        nextResult = traverser.next(context);
        // null: a candidate whose end point disagrees with the alias an earlier hop bound (a hop that closes a cycle). It is skipped, as the
        // loop below skips it, not taken for the end of the stream
        if (nextResult != null)
          break;
        continue;
      }

      if (upstream == null || !upstream.hasNext()) {
        upstream = getPrev().syncPull(context, nRecords);
      }
      if (!upstream.hasNext()) {
        upstreamDrained = true;
        return;
      }

      lastUpstreamRecord = upstream.next();

      traverser = createTraverser(lastUpstreamRecord);

      boolean found = false;
      while (traverser.hasNext(context)) {
        guard.check();
        nextResult = traverser.next(context);
        if (nextResult != null) {
          found = true;
          break;
        }
      }
      if (found) {
        break;
      }
    }
  }

  protected MatchEdgeTraverser createTraverser(final Result lastUpstreamRecord) {
    return traverserFor(lastUpstreamRecord, edge);
  }

  static MatchEdgeTraverser traverserFor(final Result lastUpstreamRecord, final EdgeTraversal edge) {
    if (edge.edge.item instanceof MultiMatchPathItem) {
      return new MatchMultiEdgeTraverser(lastUpstreamRecord, edge);
    } else if (edge.edge.item instanceof FieldMatchPathItem) {
      return new MatchFieldTraverser(lastUpstreamRecord, edge);
    } else if (edge.out) {
      return new MatchEdgeTraverser(lastUpstreamRecord, edge);
    } else {
      return new MatchReverseEdgeTraverser(lastUpstreamRecord, edge);
    }
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final StringBuilder result = new StringBuilder();
    result.append(spaces);
    result.append("+ MATCH ");
    if (edge.out) {
      result.append("     ---->\n");
    } else {
      result.append("     <----\n");
    }
    result.append(spaces);
    result.append("  ");
    result.append("{").append(edge.edge.out.alias).append("}");
    edge.edge.item.traversalToString(null, result);
    result.append("{").append(edge.edge.in.alias).append("}");
    return result.toString();
  }
}
