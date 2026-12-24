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

import com.arcadedb.database.Document;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.opencypher.InternalVariables;
import com.arcadedb.query.opencypher.ast.ReturnClause;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Final projection step that filters results to only include the requested RETURN properties.
 * This step runs AFTER ORDER BY/SKIP/LIMIT to ensure those steps have access to all variables,
 * but before returning results to the user.
 * <p>
 * Example: RETURN ID(n) AS id should only return the "id" property, not "n" or other intermediate variables.
 */
public class FinalProjectionStep extends AbstractExecutionStep {
  private final Set<String> requestedProperties;
  private final boolean returnAll;
  // A star left among other items (RETURN *, expr AS alias over a scope only known at run time, issue #11556): the row's own
  // variables, then the items
  private final boolean starWithItems;

  public FinalProjectionStep(final ReturnClause returnClause, final CommandContext context) {
    super(context);
    this.requestedProperties = new LinkedHashSet<>();
    this.returnAll = returnClause != null && returnClause.isReturnAll();
    this.starWithItems = !returnAll && returnClause != null && returnClause.hasStar();

    // Collect the output names from the RETURN clause
    if (!returnAll && returnClause != null && returnClause.getReturnItems() != null) {
      for (final ReturnClause.ReturnItem item : returnClause.getReturnItems()) {
        if (!item.isStar())
          requestedProperties.add(item.getOutputName());
      }
    }
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("FinalProjectionStep requires a previous step");

    return new ResultSet() {
      private ResultSet prevResults = null;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean finished = false;
      // The failure of an input row met after others were projected into the buffer: raised once those are consumed (issue #13683)
      private RuntimeException pendingFailure;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size()) {
          return true;
        }

        if (pendingFailure != null) {
          final RuntimeException failure = pendingFailure;
          pendingFailure = null;
          finished = true;
          throw failure;
        }

        if (finished) {
          return false;
        }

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

        if (prevResults == null) {
          prevResults = prev.syncPull(context, nRecords);
        }

        try {
          fillBuffer(n);
        } catch (final RuntimeException e) {
          // The rows already projected are the consumer's first: the failure is raised when it reaches it, as a streaming executor does
          // (issue #13683). A failure on the first row of the batch has nothing to hold back
          if (buffer.isEmpty())
            throw e;
          pendingFailure = e;
          return;
        }

        // A full buffer leaves the input unasked: asking it would read its next batch ahead of any demand (issue #11082)
        if (buffer.size() < n)
          finished = true;
      }

      /** Trims up to {@code n} rows of the previous step to the returned columns, into the buffer. */
      private void fillBuffer(final int n) {
        while (buffer.size() < n && prevResults.hasNext()) {
          final Result inputResult = prevResults.next();
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (context.isProfiling())
              rowCount++;

            final ResultInternal filteredResult = filterResult(inputResult);
            buffer.add(filteredResult);
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
      }

      @Override
      public void close() {
        FinalProjectionStep.this.close();
      }
    };
  }

  /**
   * Metadata key for storing the projection name when unwrapping single-element results.
   * This allows wire protocols (like Bolt) to correctly format responses with field names.
   */
  public static final String PROJECTION_NAME_METADATA = "_projectionName";

  /**
   * Filters the result to only include the requested properties.
   * When the result contains a single property that is a Document (vertex/edge),
   * returns it as an element result directly, matching the behavior of the
   * Gremlin-based Cypher engine. The original projection name is stored in metadata
   * for wire protocols that need field names.
   */
  private ResultInternal filterResult(final Result inputResult) {
    final ResultInternal result = new ResultInternal();

    if (returnAll || starWithItems) {
      // RETURN * - pass through the query's own variables. Bindings the executor generated for
      // anonymous pattern elements are execution state, not variables the caller asked for, so they
      // stay out of the row (issue #5444). The variables are sorted by name, as Neo4j answers them and as
      // ReturnScope declares them: the order the plan bound them in is not one a caller can rely on (issue #11557).
      // The items written after a star whose scope is only known now follow them, in their written order.
      final Set<String> inputNames = inputResult.getPropertyNames();
      final String[] variables = new String[inputNames.size()];
      int variableCount = 0;
      for (final String prop : inputNames)
        if (!InternalVariables.isInternal(prop) && !requestedProperties.contains(prop))
          variables[variableCount++] = prop;
      Arrays.sort(variables, 0, variableCount);

      Document singleDocument = null;
      int documentCount = 0;
      int projectedCount = 0;
      for (int i = 0; i < variableCount; i++) {
        final Object value = inputResult.getProperty(variables[i]);
        result.setProperty(variables[i], value);
        projectedCount++;
        if (value instanceof Document doc) {
          result.setMetadata(PROJECTION_NAME_METADATA, variables[i]);
          singleDocument = doc;
          documentCount++;
        }
      }
      for (final String prop : requestedProperties) {
        if (!inputResult.hasProperty(prop))
          continue;
        final Object value = inputResult.getProperty(prop);
        result.setProperty(prop, value);
        projectedCount++;
        if (value instanceof Document doc) {
          result.setMetadata(PROJECTION_NAME_METADATA, prop);
          singleDocument = doc;
          documentCount++;
        }
      }
      if (documentCount == 1 && projectedCount == 1)
        result.setElement(singleDocument);
      return result;
    }

    // Only include properties that were explicitly requested in the RETURN clause
    Document singleDocument = null;
    int documentCount = 0;
    for (final String prop : requestedProperties) {
      if (inputResult.hasProperty(prop)) {
        final Object value = inputResult.getProperty(prop);
        result.setProperty(prop, value);
        if (value instanceof Document doc) {
          result.setMetadata(PROJECTION_NAME_METADATA, prop);
          singleDocument = doc;
          documentCount++;
        }
      }
    }

    // When returning a single document element, also set it as the element
    // so that toElement() and isElement() work for backward compatibility
    if (documentCount == 1 && requestedProperties.size() == 1)
      result.setElement(singleDocument);

    return result;
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = getIndent(depth, indent);
    builder.append(ind);
    builder.append("+ FINAL PROJECTION [");
    builder.append(String.join(", ", requestedProperties));
    builder.append("]");
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }
    return builder.toString();
  }

  private static String getIndent(final int depth, final int indent) {
    return "  ".repeat(Math.max(0, depth * indent));
  }
}
