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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.traversal.ShortestPathSearch;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;

/**
 * Joins each row with the shortest path, or every one of the shortest paths, between two nodes it holds (#15593): a row with none has no
 * match. The paths of a row are searched for as they are asked for.
 */
public class ShortestPathJoin extends AbstractPhysicalOperator {
  private final String             sourceVariable;
  private final String             targetVariable;
  private final ShortestPathSearch search;

  public ShortestPathJoin(final PhysicalOperator child, final String sourceVariable, final String targetVariable,
      final ShortestPathSearch search, final double estimatedCost, final long estimatedCardinality) {
    super(child, estimatedCost, estimatedCardinality);
    this.sourceVariable = sourceVariable;
    this.targetVariable = targetVariable;
    this.search = search;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    final ResultSet input = child.execute(context, nRecords);
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    return new ResultSet() {
      private Result                 row;
      private Iterator<List<Object>> paths = Collections.emptyIterator();

      @Override
      public boolean hasNext() {
        while (!paths.hasNext()) {
          guard.check();
          if (!input.hasNext())
            return false;
          row = input.next();
          paths = row.getProperty(sourceVariable) instanceof Vertex source && row.getProperty(targetVariable) instanceof Vertex target ?
              search.paths(source, target, row, context) : Collections.emptyIterator();
        }
        return true;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        // Two nodes can have any number of shortest paths between them
        guard.check();
        final ResultInternal result = ResultInternal.copyBindings(row, 2);
        search.bind(result, paths.next());
        return result;
      }

      @Override
      public void close() {
        input.close();
      }
    };
  }

  @Override
  public String getOperatorType() {
    return "ShortestPathJoin";
  }

  @Override
  public String explain(final int depth) {
    return getIndent(depth) + "+ ShortestPathJoin " + search.describe(sourceVariable.trim(), targetVariable.trim())
        + " [cost=" + String.format(Locale.US, "%.2f", estimatedCost) + ", rows=" + estimatedCardinality + "]\n" + child.explain(depth + 1);
  }
}
