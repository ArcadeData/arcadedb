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

import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.executor.RowIndependentPredicates;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.IteratorResultSet;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;

/**
 * A chain of hops over anonymous relationships, answered for a statement that reads only the distinct vertices its named nodes
 * are bound to: {@code MATCH (p)-[:K]-()-[:K]-()-[:K]-(x) RETURN count(DISTINCT x)}, {@code MATCH (a)-[*2]-(b) RETURN DISTINCT a, b},
 * {@code MATCH (a)--(b)--()--(c) RETURN DISTINCT a, b, c}.
 * <p>
 * The chain of {@link ExpandAll} it replaces produces one row per path, and on a well-connected graph the paths are orders of
 * magnitude more than the vertices they end on. Here the hops are taken one after the other, not the paths: the distinct vertices
 * a hop reaches are found from the distinct vertices the hop before reached, so the relationships of a vertex are read once per hop
 * however many paths go through it. A named node is where a row is bound, and the hops after it start again from it, once
 * for each vertex.
 * <p>
 * What a set of vertices alone would lose is relationship uniqueness, as a path must not use a relationship twice. Each vertex carries
 * the few paths that are needed to answer for all of those that reach it: see {@link DistinctEndsLayer}. The answer is exact.
 * <p>
 * The rows differ from the chain's only in how many times each one comes: the planner substitutes this operator only for a statement
 * that cannot tell (see {@code DistinctEndsRewrite}). Each hop keeps the checks of the operator it replaces: the label of its far
 * end, a far end bound already, its relationships against the ones bound before it in its clause, a ghost entry skipped and reported,
 * the incoming side of a unidirectional type looked up. The filters between the hops are part of it too, so one that reads a single
 * vertex is evaluated once per vertex, and the vertices it refuses are not walked from.
 * <p>
 * Memory: what is held grows with the vertices an input row reaches, not with the paths, and is charged to the query's heap budget; the
 * edge lists read are kept from one row to the next within {@link DistinctEndsGraph#MAX_BYTES}.
 */
public class ExpandToDistinctEnds extends AbstractPhysicalOperator {
  /**
   * One hop of the chain.
   *
   * @param source           the node it starts from: the target of the hop before, or a named node bound earlier
   * @param target           the node it binds
   * @param targetNamed      whether the statement names the target, so that the rows bind it
   * @param types            the types of its relationship, or null for any
   * @param labels           the labels the target must carry one of, or null for any
   * @param trackingVariable the name its relationship is known by in {@code preceding}, or null when no other one can be the same
   * @param preceding        the names of the relationships it must not use again
   * @param endPredicates    the predicates to satisfy that read the target and nothing else
   * @param rowPredicates    the other predicates to satisfy once the target is bound
   */
  public record Hop(String source, String target, boolean targetNamed, Direction direction, String[] types, TargetLabels labels,
      String trackingVariable, Set<String> preceding, List<BooleanExpression> endPredicates, List<BooleanExpression> rowPredicates) {

    /** Whether the relationships this hop can take from a vertex are the ones {@code other} can take from it. */
    boolean readsWhatIsReadBy(final Hop other) {
      return direction == other.direction && Arrays.equals(types, other.types) && endPredicates.isEmpty() && other.endPredicates.isEmpty()
          && Objects.equals(labels == null ? null : labels.toString(), other.labels == null ? null : other.labels.toString());
    }
  }

  private final Hop[]       hops;
  // checkedAgainst[i][j]: hop i must not use the relationship hop j took (j < i)
  private final boolean[][] checkedAgainst;
  // The relationship variables bound below the chain that hop i must not use, or null
  private final String[][]  externalVariables;
  // Per hop, the hops up to it whose relationship a later one must not use: what a path is remembered by
  private final int[][]     remembered;
  // Per hop, where each of its remembered relationships is among those of the hop before, -1 for its own
  private final int[][]     rememberedFrom;
  // Per hop, the later hops that must not use one of the remembered relationships
  private final int[]       checksLeft;
  // Per hop, whether only the next one can repeat a remembered relationship and it leaves from the target: it can then only repeat
  // one that touches the target
  private final boolean[]   onlyTouching;
  // Per hop, whether something asks which relationship it takes
  private final boolean[]   identified;
  // The hops that bind a named node, in order: the last one is the last hop
  private final int[]       bindingHops;
  private final int         maxParallel;

  /**
   * @param child the operator whose rows the chain starts from
   * @param hops  the hops of the chain, from the one that starts from the input row to the one that binds the last named node
   */
  public ExpandToDistinctEnds(final PhysicalOperator child, final List<Hop> hops, final double estimatedCost,
      final long estimatedCardinality) {
    super(child, estimatedCost, estimatedCardinality);
    this.hops = hops.toArray(new Hop[0]);

    final int count = this.hops.length;
    checkedAgainst = new boolean[count][count];
    externalVariables = new String[count][];
    final int[] lastCheck = new int[count];
    boolean external = false;
    for (int i = 0; i < count; i++) {
      if (this.hops[i].preceding() == null)
        continue;
      final List<String> outside = new ArrayList<>();
      for (final String variable : this.hops[i].preceding()) {
        boolean inside = false;
        for (int j = 0; j < i; j++)
          if (variable.equals(this.hops[j].trackingVariable())) {
            checkedAgainst[i][j] = true;
            lastCheck[j] = i;
            inside = true;
          }
        if (!inside)
          outside.add(variable);
      }
      if (!outside.isEmpty()) {
        externalVariables[i] = outside.toArray(new String[0]);
        external = true;
      }
    }

    remembered = new int[count][];
    rememberedFrom = new int[count][];
    checksLeft = new int[count];
    onlyTouching = new boolean[count];
    identified = new boolean[count];
    int hopsWithIdentity = 0;
    for (int i = 0; i < count; i++) {
      final int[] kept = new int[i + 1];
      final int[] from = new int[i + 1];
      int size = 0;
      for (int j = 0; j <= i; j++)
        if (lastCheck[j] > i) {
          kept[size] = j;
          from[size++] = j == i ? -1 : indexOf(remembered[i - 1], j);
        }
      remembered[i] = Arrays.copyOf(kept, size);
      rememberedFrom[i] = Arrays.copyOf(from, size);
      boolean checkedByNext = false;
      for (int later = i + 1; later < count; later++)
        for (final int j : remembered[i])
          if (checkedAgainst[later][j]) {
            ++checksLeft[i];
            checkedByNext |= later == i + 1;
            break;
          }
      onlyTouching[i] = checkedByNext && checksLeft[i] == 1 && this.hops[i + 1].source().equals(this.hops[i].target());
      identified[i] = lastCheck[i] > i || externalVariables[i] != null;
      for (int j = 0; j < i; j++)
        identified[i] |= checkedAgainst[i][j];
      if (identified[i])
        ++hopsWithIdentity;
    }
    maxParallel = external ? Integer.MAX_VALUE : Math.max(1, hopsWithIdentity);

    final int[] binding = new int[count];
    int bindings = 0;
    for (int i = 0; i < count; i++)
      if (this.hops[i].targetNamed())
        binding[bindings++] = i;
    bindingHops = Arrays.copyOf(binding, bindings);
  }

  private static int indexOf(final int[] values, final int value) {
    for (int i = 0; i < values.length; i++)
      if (values[i] == value)
        return i;
    throw new IllegalStateException("Hop " + value + " is not remembered by the hop after it");
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    // A predicate that reads no row is decided before the input is read, as a Filter does
    for (final Hop hop : hops)
      for (final BooleanExpression predicate : hop.rowPredicates())
        if (RowIndependentPredicates.isRowIndependent(predicate)
            && RowIndependentPredicates.verdict(predicate, context) == RowIndependentPredicates.Verdict.NEVER_HOLDS)
          return new IteratorResultSet(Collections.emptyIterator());

    return new Walk(context, child.execute(context, nRecords));
  }

  /** One execution. */
  private final class Walk implements ResultSet {
    private final CommandContext      context;
    private final ResultSet           inputResults;
    private final OperationHeapLimit  limit;
    private final WorkGuard           guard;
    private final DistinctEndsGraph   graph;
    private final DistinctEndsLayer[] layers = new DistinctEndsLayer[hops.length];
    // Per hop, the path being extended, as the layer of the hop keeps it
    private final long[][]            paths  = new long[hops.length][];
    // Per hop, the relationships bound outside of the chain that it must not use, as (bucket, position), or null
    private final long[][]            external = new long[hops.length][];
    // Per hop, the vertex its target is bound to already, or -1
    private final int[]               boundTargets = new int[hops.length];
    // Per named node, the row that binds it and the next vertex to bind it to
    private final Result[]            rows    = new Result[bindingHops.length];
    private final int[]               cursors = new int[bindingHops.length];
    private       Result              input;
    // The named node being bound, -1 when the next input row is to be read
    private       int                 level = -1;
    private       Result              next;
    private       int                 steps;

    private Walk(final CommandContext context, final ResultSet inputResults) {
      this.context = context;
      this.inputResults = inputResults;
      this.limit = OperationHeapLimit.of(context, "distinct far ends of " + getOperatorType());
      this.guard = WorkGuard.forCommandDeadline(context);
      this.graph = new DistinctEndsGraph(hops, identified, maxParallel, context, limit, guard);
      for (int i = 0; i < hops.length; i++) {
        layers[i] = new DistinctEndsLayer(remembered[i].length, checksLeft[i], limit, guard);
        paths[i] = new long[layers[i].width()];
      }
    }

    @Override
    public boolean hasNext() {
      if (next == null)
        next = advance();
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

    private Result advance() {
      while (true) {
        guard.checkPeriodically(++steps);
        if (level < 0) {
          if (!inputResults.hasNext()) {
            release();
            return null;
          }
          if (startRow(inputResults.next()))
            level = 0;
          continue;
        }

        final int hop = bindingHops[level];
        final DistinctEndsLayer layer = layers[hop];
        if (cursors[level] == layer.size()) {
          --level;
          continue;
        }

        final int slot = cursors[level]++;
        final int id = layer.vertexId(slot);
        final ResultInternal row = ResultInternal.copyBindings(level == 0 ? input : rows[level - 1], 1);
        row.setProperty(hops[hop].target(), graph.vertex(id));
        if (!satisfies(row, hops[hop].rowPredicates()))
          continue;
        if (level == bindingHops.length - 1)
          return row;

        rows[level] = row;
        if (walkFrom(hop + 1, row, layer.count(slot), layer.paths(slot)))
          ++level;
      }
    }

    private boolean satisfies(final Result row, final List<BooleanExpression> predicates) {
      for (final BooleanExpression predicate : predicates)
        if (!Boolean.TRUE.equals(predicate.evaluateTernary(row, context)))
          return false;
      return true;
    }

    private boolean startRow(final Result row) {
      // The vertices handed out for the row before had their content read, if at all, by whoever got them
      final DistinctEndsLayer handedOut = layers[hops.length - 1];
      for (int i = 0; i < handedOut.size(); i++)
        graph.weigh(handedOut.vertexId(i));
      for (final DistinctEndsLayer layer : layers)
        layer.clear();
      graph.startRow();

      input = row;
      for (int i = 0; i < hops.length; i++) {
        external[i] = externalVariables[i] == null ? null : relationshipsOf(row, externalVariables[i]);
        boundTargets[i] = -1;
      }
      return walkFrom(0, row, DistinctEndsLayer.FREE, null);
    }

    /** The relationships the variables are bound to: one each, a list of them or a path. */
    private long[] relationshipsOf(final Result row, final String[] variables) {
      final List<RID> identities = new ArrayList<>();
      for (final String variable : variables)
        RelationshipBindings.forEachEdge(row.getProperty(variable), (final Edge edge) -> identities.add(edge.getIdentity()));
      if (identities.isEmpty())
        return null;
      final long[] result = new long[identities.size() * 2];
      for (int i = 0; i < identities.size(); i++) {
        result[i * 2] = identities.get(i).getBucketId();
        result[i * 2 + 1] = graph.positionOf(identities.get(i));
      }
      return result;
    }

    /**
     * Takes the hops from {@code first} to the next one that binds a named node, whose layer is then the vertices to bind it to.
     *
     * @param pathCount the paths that lead to where the hop starts, as {@link DistinctEndsLayer} keeps them, with {@code reached}
     *
     * @return false when there is nothing to start from: OPTIONAL MATCH leaves the source unbound
     */
    private boolean walkFrom(final int first, final Result row, final int pathCount, final long[] reached) {
      if (!(row.getProperty(hops[first].source()) instanceof Vertex source))
        return false;

      layers[first].clear();
      bindTarget(first, row);
      expand(first, graph.idOf(source), pathCount, reached);

      int hop = first;
      while (!hops[hop].targetNamed()) {
        final DistinctEndsLayer from = layers[hop++];
        layers[hop].clear();
        bindTarget(hop, row);
        for (int slot = 0; slot < from.size(); slot++)
          expand(hop, from.vertexId(slot), from.count(slot), from.paths(slot));
      }

      int level = 0;
      while (bindingHops[level] != hop)
        ++level;
      cursors[level] = 0;
      return true;
    }

    /** A target the row binds already is the only vertex the hop may reach: {@code (p)-[*2]-(p)}. */
    private void bindTarget(final int hop, final Result row) {
      boundTargets[hop] = hops[hop].targetNamed() && row.getProperty(hops[hop].target()) instanceof Vertex bound ? graph.idOf(bound) : -1;
    }

    /** Adds to the layer of {@code hop} what it reaches from one vertex and the paths that lead there. */
    private void expand(final int hop, final int vertexId, final int pathCount, final long[] reached) {
      final DistinctEndsGraph.Adjacency adjacency = graph.adjacency(hop, vertexId);
      final DistinctEndsLayer layer = layers[hop];
      final int[] targets = adjacency.targets;
      final int bound = boundTargets[hop];
      final long[] outside = external[hop];
      final int reachedWidth = hop == 0 ? 0 : layers[hop - 1].width();

      for (int i = 0; i < targets.length; i++) {
        guard.checkPeriodically(++steps);
        final int target = targets[i];
        if ((bound >= 0 && target != bound) || layer.isSettled(target))
          continue;

        final long bucket = adjacency.buckets == null ? DistinctEndsLayer.NO_EDGE : adjacency.buckets[i];
        final long position = adjacency.buckets == null ? 0 : adjacency.positions[i];
        if (outside != null && isOneOf(outside, bucket, position))
          continue;

        if (pathCount == DistinctEndsLayer.FREE)
          extend(hop, layer, null, 0, vertexId, target, bucket, position);
        else
          for (int p = 0; p < pathCount; p++)
            if (!isUsed(hop, reached, p * reachedWidth, bucket, position))
              extend(hop, layer, reached, p * reachedWidth, vertexId, target, bucket, position);
      }
    }

    /** Whether the path that starts at {@code from} took the relationship on a hop that {@code hop} must not repeat. */
    private boolean isUsed(final int hop, final long[] reached, final int from, final long bucket, final long position) {
      final int[] before = remembered[hop - 1];
      for (int i = 0; i < before.length; i++) {
        final int at = from + i * DistinctEndsLayer.EDGE_LONGS;
        if (reached[at + 1] == position && reached[at] == bucket && checkedAgainst[hop][before[i]])
          return true;
      }
      return false;
    }

    /** Hands the layer the path at {@code from}, or a free one when {@code reached} is null, with the relationship of the hop added. */
    private void extend(final int hop, final DistinctEndsLayer layer, final long[] reached, final int from, final int source,
        final int target, final long bucket, final long position) {
      final long[] path = paths[hop];
      final int[] origins = rememberedFrom[hop];
      for (int i = 0; i < origins.length; i++) {
        final int at = i * DistinctEndsLayer.EDGE_LONGS;
        if (origins[i] < 0) {
          path[at] = bucket;
          path[at + 1] = position;
          path[at + 2] = (long) source << 32 | target;
          continue;
        }
        path[at] = DistinctEndsLayer.NO_EDGE;
        if (reached == null)
          continue;
        final int origin = from + origins[i] * DistinctEndsLayer.EDGE_LONGS;
        final long ends = reached[origin + 2];
        if (onlyTouching[hop] && (int) (ends >> 32) != target && (int) ends != target)
          continue;
        path[at] = reached[origin];
        path[at + 1] = reached[origin + 1];
        path[at + 2] = ends;
      }
      layer.add(target, path);
    }

    private static boolean isOneOf(final long[] relationships, final long bucket, final long position) {
      for (int i = 0; i < relationships.length; i += 2)
        if (relationships[i + 1] == position && relationships[i] == bucket)
          return true;
      return false;
    }

    @Override
    public void close() {
      level = -1;
      next = null;
      release();
      inputResults.close();
    }

    private void release() {
      for (final DistinctEndsLayer layer : layers)
        layer.clear();
      graph.release();
    }
  }

  @Override
  public String getOperatorType() {
    return "ExpandToDistinctEnds";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ ExpandToDistinctEnds(").append(hops[0].source()).append(")");
    for (int i = 0; i < hops.length; i++) {
      final Hop hop = hops[i];
      if (i > 0 && !hop.source().equals(hops[i - 1].target()))
        sb.append(", (").append(hop.source()).append(")");
      sb.append(hop.direction() == Direction.IN ? "<-[" : "-[");
      if (hop.types() != null && hop.types().length > 0)
        sb.append(":").append(String.join("|", hop.types()));
      sb.append(hop.direction() == Direction.OUT ? "]->(" : "]-(");
      if (hop.targetNamed())
        sb.append(hop.target());
      if (hop.labels() != null)
        sb.append(":").append(hop.labels());
      sb.append(")");
    }
    sb.append(" [distinct ends");
    String separator = ", filter: ";
    for (final Hop hop : hops)
      for (final List<BooleanExpression> predicates : List.of(hop.endPredicates(), hop.rowPredicates()))
        for (final BooleanExpression predicate : predicates) {
          sb.append(separator).append(predicate.getText());
          separator = " AND ";
        }
    sb.append(", cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality).append("]\n");
    if (child != null)
      sb.append(child.explain(depth + 1));
    return sb.toString();
  }
}
