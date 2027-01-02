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
import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.IteratorResultSet;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;

/**
 * The leaf of the plan of a run of MATCH clauses that starts from the nodes the clause before it bound, such as the second MATCH of
 * {@code MATCH (a:A) WITH a MATCH (a)-[:R]->(b)} (#15769). It hands each row of that clause on as it is, every value of it included,
 * when each node the MATCH reads from the row is a node, of one of the labels the MATCH writes on it. A row whose node is null, is a
 * value of another kind (a relationship, a map, a number) or a node without the label matches nothing and is dropped, as the steps
 * drop it: the expansions above cast the bound value to a vertex. A run whose pattern holds no node of the row checks nothing and
 * hands every row on (#15778).
 * <p>
 * The plan is cached and shared by every execution of the statement, so the operator holds no row: the step that runs the plan leaves
 * the rows of one execution in its context with {@link #feed}, keyed by the clause the run of MATCH clauses starts at, and
 * {@link #execute} takes them from there.
 */
public class InputRows extends AbstractPhysicalOperator {
  /**
   * The name an input row of an {@code OPTIONAL MATCH} holds its place in the input under, so that the rows made of it tell which one
   * they are a match of (#15593). It starts with blanks, as every name the planner makes up does, and never leaves the clause.
   */
  public static final String ROW_NUMBER = "  __input_row";

  private static final String KEY_PREFIX = "cypher.inputRows.";
  /**
   * The rows a segment whose pattern holds no node of the input is costed for (#15778): nothing before it has an estimate to hand on,
   * and no label bounds the rows. It only weighs a hash join against a product and orders the parts joined onto the input: a key the
   * row gives to an index is sought whatever the estimate.
   */
  public static final long ROWS_WITHOUT_ESTIMATE = 100;

  private final int            segment;
  private final String         key;
  private final String[]       nodes;
  private final TargetLabels[] labels;
  private final boolean        startsTheStatement;

  /**
   * @param segment       the position of the first MATCH clause of the run in the statement, which keys its input rows
   * @param nodes         the node variables of the pattern the input rows bind
   * @param labels        for each of {@code nodes}, the labels the node must carry one of, or null for any node
   * @param estimatedRows the number of input rows the plan was costed for
   */
  public InputRows(final int segment, final String[] nodes, final TargetLabels[] labels, final double estimatedRows) {
    this(segment, nodes, labels, estimatedRows, false);
  }

  private InputRows(final int segment, final String[] nodes, final TargetLabels[] labels, final double estimatedRows,
      final boolean startsTheStatement) {
    super(estimatedRows, (long) Math.max(1, estimatedRows));
    this.startsTheStatement = startsTheStatement;
    if (nodes.length != labels.length)
      throw new IllegalArgumentException("One label test per node: " + nodes.length + " nodes, " + labels.length + " tests");
    this.segment = segment;
    this.key = keyOf(segment);
    this.nodes = nodes;
    this.labels = labels;
  }

  /** The one empty row a statement starts from, for a run of MATCH clauses with no clause before it (#16375). */
  public static InputRows ofTheStart(final int segment) {
    return new InputRows(segment, new String[0], new TargetLabels[0], 1, true);
  }

  /** Leaves the input rows of one execution of the run of MATCH clauses starting at {@code segment} in its context. */
  public static void feed(final CommandContext context, final int segment, final ResultSet rows) {
    context.setCachedValue(keyOf(segment), rows);
  }

  /** Forgets the input rows {@link #feed} left in the context, once the run of MATCH clauses no longer reads them. */
  public static void release(final CommandContext context, final int segment) {
    context.setCachedValue(keyOf(segment), null);
  }

  private static String keyOf(final int segment) {
    return KEY_PREFIX + segment;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    if (startsTheStatement)
      return new IteratorResultSet(List.<Result>of(new ResultInternal()).iterator());
    final ResultSet source = context.getCachedValue(key) instanceof ResultSet rows ? rows : null;
    if (source == null)
      return new IteratorResultSet(Collections.emptyIterator());

    return new ResultSet() {
      private Result next = null;

      @Override
      public boolean hasNext() {
        while (next == null && source.hasNext()) {
          final Result row = source.next();
          if (matches(row))
            next = row;
        }
        return next != null;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result row = next;
        next = null;
        return row;
      }

      @Override
      public void close() {
        source.close();
      }
    };
  }

  /** Whether every node the MATCH reads from the row is a vertex carrying one of the labels it asks for. */
  private boolean matches(final Result row) {
    for (int i = 0; i < nodes.length; i++) {
      if (!(row.getProperty(nodes[i]) instanceof Vertex vertex))
        return false;
      if (labels[i] != null && !labels[i].matches(vertex))
        return false;
    }
    return true;
  }

  /** The node variables the input rows bind, in the order of {@link #getLabels()}. The array is not to be modified. */
  public String[] getNodes() {
    return nodes;
  }

  /** The label test of each of {@link #getNodes()}, null for any node. The array is not to be modified. */
  public TargetLabels[] getLabels() {
    return labels;
  }

  public int getSegment() {
    return segment;
  }

  @Override
  public String getOperatorType() {
    return "InputRows";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ InputRows(");
    for (int i = 0; i < nodes.length; i++) {
      if (i > 0)
        sb.append(", ");
      sb.append(nodes[i]);
      if (labels[i] != null)
        sb.append(':').append(labels[i]);
    }
    sb.append(") [cost=").append(String.format(Locale.US, "%.2f", estimatedCost)).append(", rows=").append(estimatedCardinality)
        .append("]\n");
    return sb.toString();
  }
}
