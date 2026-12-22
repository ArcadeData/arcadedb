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

import com.arcadedb.database.RID;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.HashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Drops a row whose path repeats a vertex: path mode {@code ACYCLIC} over the whole path of a pattern made of several segments, a
 * quantified group or a fixed hop (issue #14826). A variable-length hop keeps its own walk acyclic, but nothing else sees the
 * vertices the other parts of the pattern bound, so the check runs once on the path the pattern's steps assembled. Rows that pass
 * are handed on as they are.
 */
public class AcyclicPathCheckStep extends AbstractExecutionStep {
  // Up to this many vertices a pairwise scan is cheaper than filling a set
  private static final int SCAN_LIMIT = 16;

  private final String pathVariable;

  public AcyclicPathCheckStep(final String pathVariable, final CommandContext context) {
    super(context);
    this.pathVariable = pathVariable;
  }

  /**
   * Chains the check after {@code current} when {@code pattern} needs it, the one place both match builders plan it. The parser
   * names every such pattern ({@code CypherASTBuilder.visitPattern}), so a missing path variable is a planner defect, refused
   * here rather than letting every row through.
   *
   * @return the step to continue the chain from: the check, or {@code current} when the pattern needs none
   */
  public static AbstractExecutionStep appendIfNeeded(final PathPattern pattern, final String pathVariable,
      final AbstractExecutionStep current, final CommandContext context) {
    if (current == null || !pattern.needsAcyclicPathCheck())
      return current;
    if (pathVariable == null)
      throw new IllegalStateException("ACYCLIC pattern planned without a path variable: " + pattern);
    final AcyclicPathCheckStep check = new AcyclicPathCheckStep(pathVariable, context);
    check.setPrevious(current);
    return check;
  }

  /** Whether {@code path} visits a vertex twice. */
  public static boolean repeatsAVertex(final TraversalPath path) {
    final List<Vertex> vertices = path.getVertices();
    final int size = vertices.size();
    if (size <= SCAN_LIMIT) {
      for (int i = 1; i < size; i++) {
        final RID rid = vertices.get(i).getIdentity();
        for (int j = 0; j < i; j++)
          if (vertices.get(j).getIdentity().equals(rid))
            return true;
      }
      return false;
    }
    final Set<RID> seen = new HashSet<>(size * 2);
    for (int i = 0; i < size; i++)
      if (!seen.add(vertices.get(i).getIdentity()))
        return true;
    return false;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("AcyclicPathCheckStep requires a previous step");

    final ResultSet prevResults = prev.syncPull(context, nRecords);

    return new ResultSet() {
      private Result nextResult = null;

      @Override
      public boolean hasNext() {
        while (nextResult == null && prevResults.hasNext()) {
          final Result candidate = prevResults.next();
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (context.isProfiling())
              rowCount++;
            // Every hop step of the pattern binds the path, so a row without one would pass unchecked: refuse it instead
            if (!(candidate.getProperty(pathVariable) instanceof TraversalPath path))
              throw new IllegalStateException("ACYCLIC path check found no path bound to '" + pathVariable.trim() + "'");
            if (!repeatsAVertex(path))
              nextResult = candidate;
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
        return nextResult != null;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result result = nextResult;
        nextResult = null;
        return result;
      }

      @Override
      public void close() {
        prevResults.close();
      }
    };
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder result = new StringBuilder();
    result.append("  ".repeat(Math.max(0, depth * indent))).append("+ CHECK ACYCLIC PATH (").append(pathVariable.trim()).append(")");
    if (context.isProfiling())
      result.append(" (").append(getCostFormatted()).append(")");
    return result.toString();
  }
}
