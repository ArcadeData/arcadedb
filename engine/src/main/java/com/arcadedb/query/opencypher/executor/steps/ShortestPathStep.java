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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ShortestPathPattern;
import com.arcadedb.query.opencypher.traversal.ShortestPathSearch;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * Execution step for shortestPath() and allShortestPaths() patterns in MATCH clauses.
 * <p>
 * Handles patterns like:
 * - MATCH p = shortestPath((a)-[:KNOWS*]-(b))
 * - MATCH p = allShortestPaths((a)-[:KNOWS*]-(b))
 * <p>
 * The paths are those of {@link ShortestPathSearch}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class ShortestPathStep extends AbstractExecutionStep {
  private final String             sourceVariable;
  private final String             targetVariable;
  private final ShortestPathSearch search;

  /**
   * Creates a shortest path step.
   *
   * @param sourceVariable variable name for source vertex
   * @param targetVariable variable name for target vertex
   * @param pathVariable   variable name for the path result (can be null)
   * @param pattern        the shortest path pattern
   * @param context        command context
   */
  public ShortestPathStep(final String sourceVariable, final String targetVariable, final String pathVariable,
      final ShortestPathPattern pattern, final CommandContext context) {
    this(sourceVariable, targetVariable, pathVariable, pattern, null, context);
  }

  /**
   * Creates a shortest path step whose search is restricted by a predicate on the path (issue #13574).
   *
   * @param pathPredicate the MATCH WHERE conjuncts that read the path variable, or {@code null}: the step then answers the
   *                      shortest path(s) satisfying it, as Neo4j does, instead of the shortest path(s) of the graph alone.
   *                      Ignored when the pattern binds no path variable
   */
  public ShortestPathStep(final String sourceVariable, final String targetVariable, final String pathVariable,
      final ShortestPathPattern pattern, final BooleanExpression pathPredicate, final CommandContext context) {
    super(context);
    this.sourceVariable = sourceVariable;
    this.targetVariable = targetVariable;
    this.search = new ShortestPathSearch(pattern, pathVariable, pathPredicate);
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("ShortestPathStep requires a previous step");
    // The command deadline is tested per input row: a per-layer check alone leaves the whole BFS of one row
    // unbounded (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    return new ResultSet() {
      private ResultSet prevResults = null;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean finished = false;
      private Iterator<List<Object>> currentPaths = null;
      private Result currentInput = null;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size()) {
          return true;
        }

        if (finished) {
          return false;
        }

        // Fetch more results
        fetchMore(nRecords);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        return buffer.get(bufferIndex++);
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        while (buffer.size() < n) {
          guard.check();

          if (currentPaths != null) {
            // The paths of one input row are pulled a batch at a time, so a LIMIT or any consumer that stops reading
            // also stops the enumeration instead of waiting for every path to be built (issue #9123).
            final long begin = context.isProfiling() ? System.nanoTime() : 0;
            try {
              if (currentPaths.hasNext()) {
                final List<Object> path = currentPaths.next();
                if (path != null && !path.isEmpty())
                  buffer.add(toRow(currentInput, path));
                continue;
              }
              currentPaths = null;
              currentInput = null;
            } finally {
              if (context.isProfiling())
                cost += System.nanoTime() - begin;
            }
          }

          if (prevResults == null) {
            prevResults = prev.syncPull(context, nRecords);
          }

          if (!prevResults.hasNext()) {
            finished = true;
            break;
          }

          final Result inputResult = prevResults.next();
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (context.isProfiling())
              rowCount++;

            // Get source and target vertices from bound variables
            final Object sourceObj = inputResult.getProperty(sourceVariable);
            final Object targetObj = inputResult.getProperty(targetVariable);

            if (!(sourceObj instanceof Vertex) || !(targetObj instanceof Vertex)) {
              // If source or target is not a vertex, skip this result
              continue;
            }

            final Vertex sourceVertex = (Vertex) sourceObj;
            final Vertex targetVertex = (Vertex) targetObj;

            currentPaths = search.paths(sourceVertex, targetVertex, inputResult, context);
            currentInput = inputResult;
            // If no path found, skip this result (similar to a failed MATCH)
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
      }

      private Result toRow(final Result inputResult, final List<Object> path) {
        final ResultInternal result = new ResultInternal();

        // Copy all properties from previous result
        for (final String prop : inputResult.getPropertyNames()) {
          result.setProperty(prop, inputResult.getProperty(prop));
        }

        search.bind(result, path);
        return result;
      }

      @Override
      public void close() {
        currentPaths = null;
        currentInput = null;
        ShortestPathStep.this.close();
      }
    };
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    builder.append("  ".repeat(Math.max(0, depth * indent)));
    builder.append("+ SHORTEST PATH ").append(search.describe(sourceVariable, targetVariable));
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }
    return builder.toString();
  }
}
