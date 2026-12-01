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
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Hands the rows a {@code WITH} of a subquery body projects the names the body was seeded with and the projection did not list.
 * <p>
 * The variables a {@code CALL (x) { }} scope clause imports, and the outer variables an {@code EXISTS { }}, {@code COUNT { }} or
 * {@code COLLECT { }} body reads, are <i>global</i> to the scope of the body: a {@code WITH} in it that does not list them leaves
 * them readable, as the Neo4j manual says ("variables imported to a subquery are considered global to its inner scope"). A
 * projection builds its rows from its own items, so they would be gone, and a later {@code MATCH (x)-->(y)} would match {@code x}
 * over the whole graph instead of at the value the outer row bound (issue #14315). The step runs straight after the projection,
 * before its WHERE, ORDER BY, SKIP and LIMIT, and after an aggregation too, so a global aggregation over no rows still reads them.
 * <p>
 * Only a name the row lacks is filled in: a projection that binds the name itself keeps its own value.
 */
public class SeededBindingsStep extends AbstractExecutionStep {
  private final Supplier<Result> seed;
  private final String[]         names;

  /**
   * @param seed  the outer row the body is running for, read for every row since a chain is run again for the next outer row
   * @param names the seeded names the body keeps across a projection
   */
  public SeededBindingsStep(final Supplier<Result> seed, final Set<String> names, final CommandContext context) {
    super(context);
    this.seed = seed;
    this.names = names.toArray(new String[0]);
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("SeededBindingsStep requires a previous step");
    final ResultSet prevResults = prev.syncPull(context, nRecords);
    return new ResultSet() {
      @Override
      public boolean hasNext() {
        return prevResults.hasNext();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final long begin = context.isProfiling() ? System.nanoTime() : 0;
        try {
          return withSeededNames(prevResults.next());
        } finally {
          if (context.isProfiling())
            cost += System.nanoTime() - begin;
        }
      }

      @Override
      public void close() {
        prevResults.close();
        SeededBindingsStep.this.close();
      }
    };
  }

  private Result withSeededNames(final Result row) {
    final Result outer = seed.get();
    if (outer == null)
      return row;
    ResultInternal filled = null;
    for (final String name : names) {
      if (row.hasProperty(name) || !outer.hasProperty(name))
        continue;
      if (filled == null) {
        filled = new ResultInternal();
        for (final String property : row.getPropertyNames())
          filled.setProperty(property, row.getProperty(property));
      }
      filled.setProperty(name, outer.getProperty(name));
    }
    return filled != null ? filled : row;
  }

  @Override
  public String getName() {
    return "SeededBindingsStep";
  }

  @Override
  public String getType() {
    return getName();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    return "  ".repeat(Math.max(0, depth * indent)) + "+ SEEDED BINDINGS " + String.join(", ", names);
  }
}
