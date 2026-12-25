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
import com.arcadedb.database.RID;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeIdentityMultiset;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathMode;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.SelfLoops;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.IntSupplier;
import java.util.function.Predicate;

/**
 * Executes a GQL Quantified Path Pattern whose inner pattern cannot be lowered onto the
 * variable-length-relationship engine (issue #4531, "Phase B"):
 *
 * <pre>
 *   MATCH (a) ( (x)-[r1:R1]-&gt;(y)-[r2:R2]-&gt;(z) WHERE r1.w &gt; 5 ){1,3} (b)
 * </pre>
 *
 * <p>For every input row the step depth-first-searches the repetitions of the inner pattern, starting
 * at the vertex bound to the left boundary variable. Repetition {@code i+1} starts where repetition
 * {@code i} ended, the inner {@code WHERE} is evaluated once per repetition against that repetition's
 * own bindings, and a row is emitted for every reachable end vertex whose repetition count lies inside
 * the quantifier's bounds. The search is resumable, so the rows of one input row are built as they are pulled
 * and not all before the first of them is returned.
 *
 * <p>Variables written inside the group are <b>group variables</b>: each binds outside the group to a
 * list with one element per repetition ({@code LIST<NODE>} for a node variable,
 * {@code LIST<RELATIONSHIP>} for a relationship variable), in repetition order. Zero repetitions -
 * legal for a {@code {0,n}} or {@code *} quantifier - bind them to empty lists and leave both
 * boundaries on the same vertex.
 *
 * <p>Relationship isomorphism is enforced across the whole group and against the relationships the
 * incoming row already binds within the same MATCH clause: no relationship is traversed twice, which
 * is also what terminates an open-ended quantifier on a cyclic graph.
 */
public class QuantifiedPathStep extends AbstractExecutionStep {
  /** The most rows one pull builds, whatever batch the consumer asked for: the rows a search yields are built as they are pulled. */
  private static final int MAX_BATCH_ROWS = 1024;
  /** What one stacked level of a search holds, estimated: its repetition and its cursor, whose arrays grow with the hops of the group. */
  private static final int LEVEL_BYTES          = 256;
  private static final int LEVEL_BYTES_PER_HOP  = 64;

  private final String                sourceVariable;
  private final String                targetVariable;
  private final String                pathVariable;
  private final QuantifiedPathPattern group;
  private final NodePattern           targetNodePattern;
  private final Set<String>           clauseVariables; // see MatchRelationshipStep's fields of the same names
  private final Set<String>           clauseRelationshipVariables;
  /**
   * The hidden names the edges of the inner relationships written without a variable are bound under, one entry per inner
   * relationship (null for a named one), or null when none is bound. See {@link #anonymousRelationshipVariables}.
   */
  private final String[]              anonymousRelationshipVariables;
  /**
   * Whether the path the group belongs to is {@code ACYCLIC}. The whole path is checked by {@link AcyclicPathCheckStep}; the search
   * leaves a branch as soon as it repeats a vertex, instead of enumerating every trail of it first, whose number explodes on a
   * cyclic graph (issue #14826).
   */
  private final boolean               acyclic;
  private final List<NodePattern>     innerNodes;
  private final List<RelationshipPattern> innerRelationships;
  /**
   * Created only when a boundary node pattern carries Cypher 25 dynamic {@code $(expression)} labels:
   * every other pattern shape resolves its labels statically and must not pay for it.
   */
  private final ExpressionEvaluator  dynamicLabelEvaluator;
  /**
   * Whether the group's inner {@code WHERE} reads the variable of the right boundary, as in
   * {@code MATCH (a) ((x)-[:R]->(y) WHERE y.id <= b.id){1,3} (b)}. The vertex it names is the one the whole group ends on, which
   * no repetition but the last one knows: the predicate is judged for every repetition when a row is about to be emitted, instead
   * of when each repetition is matched (issue #10559).
   */
  private final boolean              innerWhereReadsTarget;
  /** The search a pull stopped in the middle of, if any: what {@link #close()} has to give back. */
  private volatile RowSearch         activeSearch;

  /**
   * @param sourceVariable        variable holding the group's left boundary vertex
   * @param targetVariable         variable the group's right boundary vertex binds to
   * @param pathVariable           enclosing named path variable, or null. It binds one PATH running through every
   *                               repetition, whether or not the group is the only thing the path spans (issue #9940).
   *                               A path variable declared before a path pattern binds that pattern's one path, in GQL as
   *                               in Neo4j Cypher 25; only variables declared INSIDE a quantified group are group (list)
   *                               variables. A LIST of per-repetition paths is what a subpath variable declared inside the
   *                               group, {@code ((q = (a)-[r]->(b)))+}, would bind - a form this engine refuses
   * @param group                  the quantified path pattern to repeat
   * @param targetNodePattern      right boundary node pattern, for label/property filtering; may be null
   * @param clauseVariables        the owning MATCH clause's own variables - half the isomorphism scope
   * @param clauseRelationshipVariables every relationship variable the clause writes - the other half
   * @param anonymousRelationshipVariables the hidden names of the inner relationships written without a variable, from
   *                               {@link #anonymousRelationshipVariables}; null when none is bound
   * @param pathMode               the mode of the path the group belongs to
   */
  public QuantifiedPathStep(final String sourceVariable, final String targetVariable, final String pathVariable,
      final QuantifiedPathPattern group, final NodePattern targetNodePattern,
      final Set<String> clauseVariables, final Set<String> clauseRelationshipVariables,
      final String[] anonymousRelationshipVariables, final PathMode pathMode, final CommandContext context) {
    super(context);
    this.sourceVariable = sourceVariable;
    this.targetVariable = targetVariable;
    this.pathVariable = pathVariable != null && !pathVariable.isEmpty() ? pathVariable : null;
    this.group = group;
    this.targetNodePattern = targetNodePattern;
    this.clauseVariables = clauseVariables;
    this.clauseRelationshipVariables = clauseRelationshipVariables;
    this.anonymousRelationshipVariables = anonymousRelationshipVariables;
    this.acyclic = pathMode == PathMode.ACYCLIC;
    this.innerNodes = group.getInnerPattern().getNodes();
    this.innerRelationships = group.getInnerPattern().getRelationships();
    this.dynamicLabelEvaluator = targetNodePattern != null && targetNodePattern.hasDynamicLabels() ?
        new ExpressionEvaluator(new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance())) : null;
    // a predicate whose names are not all known reads the target as far as this can tell: judged late, which is only slower
    this.innerWhereReadsTarget = group.getInnerWhere() != null && targetVariable != null
        && CypherReferencedVariables.of(group.getInnerWhere()).referencesAny(List.of(targetVariable));
  }

  /**
   * The hidden names under which a group binds the edges of its inner relationships written without a variable, one entry per
   * inner relationship (null for a named one), or null when it binds none. The steps that run after the group in the same MATCH
   * clause keep relationship uniqueness by reading the clause's variables off the row, so the edges of an anonymous inner
   * relationship, bound nowhere, could be walked again by a later group or hop (issue #14097). Bound only when another hop of the
   * clause could be the same edge ({@code hopMayShareAnEdge}), so a group alone in its clause pays nothing.
   *
   * @param group             the group being planned
   * @param hopMayShareAnEdge whether another hop of the MATCH clause could bind one of the group's edges
   * @param nextId            the planner's source of numbers for the names it makes up
   */
  public static String[] anonymousRelationshipVariables(final QuantifiedPathPattern group, final boolean hopMayShareAnEdge,
      final IntSupplier nextId) {
    if (!hopMayShareAnEdge)
      return null;
    final List<RelationshipPattern> relationships = group.getInnerPattern().getRelationships();
    String[] names = null;
    for (int i = 0; i < relationships.size(); i++) {
      final String variable = relationships.get(i).getVariable();
      if (variable == null || variable.isEmpty()) {
        if (names == null)
          names = new String[relationships.size()];
        names[i] = "  rel" + nextId.getAsInt();
      }
    }
    return names;
  }

  /** One matched repetition: the vertices and relationships the inner pattern bound this time round. */
  private record Repetition(Vertex[] nodes, Edge[] edges) {
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("QuantifiedPathStep requires a previous step");

    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    return new ResultSet() {
      private ResultSet     prevResults = null;
      // The search of the input row being expanded: it is resumed by the next pull when the batch filled up before it ended
      private RowSearch     search      = null;
      private List<Result>  buffer      = new ArrayList<>();
      private int           bufferIndex = 0;
      private boolean       finished    = false;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size())
          return true;
        if (finished)
          return false;
        fetchMore(nRecords);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        return buffer.get(bufferIndex++);
      }

      private void fetchMore(final int n) {
        buffer = new ArrayList<>();
        bufferIndex = 0;

        // A batch is a hint, not a promise: a pull of "everything" is answered in batches too, and hasNext() asks for the next one
        final int batch = Math.min(n, MAX_BATCH_ROWS);
        while (buffer.size() < batch) {
          guard.check();
          if (search == null) {
            if (prevResults == null)
              prevResults = prev.syncPull(context, n);
            if (!prevResults.hasNext()) {
              finished = true;
              break;
            }

            search = openSearch(prevResults.next(), guard);
            activeSearch = search;
            if (search == null)
              continue;
          }

          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (search.advance(buffer, batch)) {
              search = null;
              activeSearch = null;
            }
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
        if (context.isProfiling())
          rowCount += buffer.size();
      }

      @Override
      public void close() {
        search = null;
        QuantifiedPathStep.this.close();
      }
    };
  }

  /**
   * Gives back what a search stopped before its end still holds, as a {@code LIMIT} that is satisfied leaves it. The plan is closed
   * through its steps, not through the result set each of them returned, so the release is the step's.
   */
  @Override
  public void close() {
    final RowSearch open = activeSearch;
    if (open != null) {
      activeSearch = null;
      open.release();
    }
    super.close();
  }

  /**
   * Prepares the depth-first search of every legal repetition count from the row's left boundary vertex, which answers one output
   * row per accepted end vertex as it is advanced.
   *
   * @return the search, or null when the row binds no vertex to the left boundary or binds the right boundary to null or to a
   * value that is not a node
   */
  private RowSearch openSearch(final Result input, final WorkGuard guard) {
    if (!(input.getProperty(sourceVariable) instanceof Vertex start))
      return null;

    final Object targetValue = input.getProperty(targetVariable);
    // A target an earlier clause bound to null (an OPTIONAL MATCH that found nothing, #12728) or to a value that is not a node (a
    // link or a string a WITH projected, #13534) is bound, and no vertex can be reached as it
    if (BoundNodeCheckStep.isUnmatchableNodeBinding(input, targetVariable, targetValue))
      return null;
    final Vertex boundTarget = targetValue instanceof Vertex vertex ? vertex : null;

    return new RowSearch(input, boundTarget, start, guard);
  }

  /**
   * One input row's search. Everything the inner pattern needs that depends on the row and not on the
   * candidate - resolved inline property maps, inline relationship predicates, the resolved boundary
   * labels - is computed once here rather than per candidate relationship, which is where a group over a
   * dense vertex spends its time.
   * <p>
   * The search is resumable: {@link #advance} runs it until the caller's batch is full and keeps where it stopped, so the rows of
   * one input row are built as they are pulled and not all before the first of them is returned.
   */
  private final class RowSearch {
    private final Result                          input;
    private final Vertex                          boundTarget;
    private final Vertex                          start;
    private final WorkGuard                       guard;
    // NOT A Set<RID>: PARALLEL LIGHTWEIGHT TWINS SHARE THEIR RID AND ARE STILL TWO RELATIONSHIPS (ISSUE #9983)
    private final EdgeIdentityMultiset            usedEdges;
    // The vertices of the path up to the last repetition taken, null unless it is ACYCLIC
    private final Set<RID>                        pathVertices;
    private final List<Repetition>                repetitions = new ArrayList<>();
    // One iterator per visited level, see #advance
    private final Deque<Iterator<Repetition>>     pending     = new ArrayDeque<>();
    private final Map<String, Object>[]           relationshipProperties;
    private final Predicate<Edge>[]               relationshipPredicates;
    private final String[][]                      relationshipTypes;
    private final Map<String, Object>[]           nodeProperties;
    private final List<String>                    targetLabels;
    // What the levels of the search hold: charged to the element cap and the query's heap budget while they are stacked
    private final OperationHeapLimit              heapLimit;
    private final int                             levelBytes;
    private       boolean                         started     = false;

    @SuppressWarnings("unchecked")
    private RowSearch(final Result input, final Vertex boundTarget, final Vertex start, final WorkGuard guard) {
      this.input = input;
      this.boundTarget = boundTarget;
      this.start = start;
      this.guard = guard;
      this.heapLimit = OperationHeapLimit.of(context, "repetitions", "quantified path pattern");
      this.levelBytes = LEVEL_BYTES + LEVEL_BYTES_PER_HOP * innerRelationships.size() * (acyclic ? 2 : 1);
      this.pathVertices = acyclic ? collectPathVertices(input, start) : null;
      // Seeding the used-relationship set with the ones the row already binds makes isomorphism a single
      // check inside the search instead of a whole-match rejection at the end, so a conflicting branch is
      // pruned as soon as it appears.
      this.usedEdges = collectBoundRelationships(input);

      final int hops = innerRelationships.size();
      this.relationshipProperties = new Map[hops];
      this.relationshipPredicates = new Predicate[hops];
      this.relationshipTypes = new String[hops][];
      for (int i = 0; i < hops; i++) {
        final RelationshipPattern relationship = innerRelationships.get(i);
        if (relationship.hasProperties())
          relationshipProperties[i] = InlineProperties.resolveAll(relationship.getProperties(), input, context);
        // Built through the pattern's own factory so the inline-WHERE evaluation scope has one definition
        // shared with every other traversal evaluator, per RelationshipPattern#buildInlineWherePredicate.
        relationshipPredicates[i] = relationship.buildInlineWherePredicate(input, context);
        if (relationship.hasTypes())
          relationshipTypes[i] = relationship.getTypes().toArray(new String[0]);
      }

      this.nodeProperties = new Map[innerNodes.size()];
      for (int i = 0; i < innerNodes.size(); i++) {
        final NodePattern node = innerNodes.get(i);
        if (node.hasProperties())
          nodeProperties[i] = InlineProperties.resolveAll(node.getProperties(), input, context);
      }

      this.targetLabels = targetNodePattern != null ? resolveLabels(targetNodePattern, input) : null;
    }

    /**
     * Depth-first search over the repetitions, driven by an explicit stack rather than by recursion.
     * <p>
     * The number of repetitions is bounded only by the quantifier and by relationship isomorphism, so on
     * a long chain it reaches the thousands - and a Java frame per repetition overflowed the stack at
     * around five thousand, which a graph of that size reaches trivially. Only this level is iterative:
     * {@link RepetitionCursor} walks the hops the user wrote inside the group the same way, so a level
     * costs a few arrays however many relationships the vertex has.
     * <p>
     * Resumable: everything the search holds - {@code pending}, {@code repetitions}, {@code usedEdges} - is a field, so the search
     * stops as soon as {@code out} holds {@code limit} rows and the next call goes on from there. The rows one input row yields
     * are therefore built as they are pulled, in the order a run to the end gives them.
     * <p>
     * Invariant: {@code pending} always holds exactly one iterator per visited level, so its size is
     * {@code repetitions.size() + 1}. Popping a level therefore undoes exactly the repetition that
     * entered it, releasing that repetition's relationships back to the isomorphism set.
     *
     * @param out   receives the rows
     * @param limit the size of {@code out} at which the search stops
     *
     * @return true when the search is over, false when it stopped because {@code out} is full
     */
    private boolean advance(final List<Result> out, final int limit) {
      if (!started) {
        started = true;
        visit(start, out);
      }

      while (!pending.isEmpty() && out.size() < limit) {
        guard.check();
        final Iterator<Repetition> candidates = pending.peek();
        if (candidates.hasNext()) {
          final Repetition next = candidates.next();
          for (final Edge edge : next.edges())
            usedEdges.add(edge.getIdentity());
          if (acyclic)
            for (int i = 1; i < next.nodes().length; i++)
              pathVertices.add(next.nodes()[i].getIdentity());
          repetitions.add(next);
          visit(next.nodes()[next.nodes().length - 1], out);
        } else {
          pending.pop();
          heapLimit.release(levelBytes);
          if (!repetitions.isEmpty()) {
            final Repetition undone = repetitions.remove(repetitions.size() - 1);
            for (final Edge edge : undone.edges())
              usedEdges.remove(edge.getIdentity());
            if (acyclic)
              for (int i = 1; i < undone.nodes().length; i++)
                pathVertices.remove(undone.nodes()[i].getIdentity());
          }
        }
      }
      if (pending.isEmpty()) {
        release();
        return true;
      }
      return false;
    }

    /** Emits {@code current} when the repetition count is in range, then stacks the ways to go deeper. */
    private void visit(final Vertex current, final List<Result> out) {
      final int done = repetitions.size();
      if (done >= group.getMinRepetitions() && acceptsEndpoint(current) && (!innerWhereReadsTarget || innerWhereHolds(current)))
        out.add(buildRow(input, current, repetitions));

      pending.push(done < group.getMaxRepetitions() ? new RepetitionCursor(current) : Collections.emptyIterator());
      // A level is a few arrays however many relationships its vertex has, but a chain of them is as long as the trail
      if (heapLimit.isExceededBy(pending.size())) {
        release();
        heapLimit.check(pending.size());
      }
      heapLimit.charge(levelBytes);
    }

    /** Gives back what the stacked levels hold: when the search ends, or is dropped before it does. */
    private void release() {
      heapLimit.release();
    }

    /**
     * Judges the inner {@code WHERE} of every repetition made so far with {@code end}, the vertex the group ends on, bound to the
     * variable of the right boundary. Only for a predicate that reads that variable ({@link #innerWhereReadsTarget}); any other is
     * judged while the repetition is matched, which prunes the search early.
     */
    private boolean innerWhereHolds(final Vertex end) {
      for (final Repetition repetition : repetitions) {
        final ResultInternal scope = repetitionScope(input, repetition.nodes(), repetition.edges(), repetition.nodes().length - 1);
        scope.setProperty(targetVariable, end);
        if (!group.getInnerWhere().evaluate(scope, context))
          return false;
      }
      return true;
    }

    /**
     * Every way the inner pattern matches once starting at one vertex, in written hop order, found one at a time as they are asked
     * for: a vertex with many relationships, or an inner pattern of several hops, is not matched in full before the first
     * repetition is taken.
     * <p>
     * The hops are walked depth first with one open iterator per hop, so the state is a few arrays and not a call stack, and
     * stopping between two repetitions costs nothing. Relationships taken by the branch in progress are held in
     * {@code usedEdges} until the branch is left; the ones of a repetition that was handed out are re-taken by {@link #advance}
     * when it descends into that repetition (the set counts, so holding one twice is fine).
     */
    private final class RepetitionCursor implements Iterator<Repetition> {
      private final Vertex[]         nodes;
      private final Edge[]           edges;
      private final RID[]            held;       // the identity each hop added to usedEdges, to give back the very same one
      private final Iterator<Edge>[] candidates; // the relationships of each hop not tried yet, while the hop is open
      private       int              hop;        // the hop being extended, -1 when nothing is left to try
      private       Repetition       ready;      // found by hasNext() and not handed out yet

      @SuppressWarnings("unchecked")
      private RepetitionCursor(final Vertex current) {
        nodes = new Vertex[innerNodes.size()];
        edges = new Edge[innerRelationships.size()];
        held = new RID[edges.length];
        candidates = new Iterator[edges.length];
        nodes[0] = current;

        // The inner start node's own constraints hold for every repetition, not only the first: the outer
        // boundary node can only carry them for the vertex it binds.
        if (matchesInnerNode(nodes, edges, 0))
          open(0);
        else
          hop = -1;
      }

      @Override
      public boolean hasNext() {
        if (ready == null && hop >= 0)
          ready = findNext();
        return ready != null;
      }

      @Override
      public Repetition next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Repetition found = ready;
        ready = null;
        return found;
      }

      /** Starts walking the relationships of {@code hopIndex} from the vertex the hops before it reached. */
      private void open(final int hopIndex) {
        final Direction direction = innerRelationships.get(hopIndex).getDirection();
        // The incoming side of a unidirectional edge type comes from the query's lookup (issue #8625)
        final Iterator<Edge> lookup = IncomingEdgeLookup.getEdges(context, nodes[hopIndex], direction.toArcadeDirection(),
            relationshipTypes[hopIndex]);
        // An undirected hop reaches a self-loop from both lists of its vertex: it is one relationship, and the plain and the
        // variable-length patterns match it once (issue #10559)
        candidates[hopIndex] = direction == Direction.BOTH ? SelfLoops.deduplicatingEdges(lookup) : lookup;
        hop = hopIndex;
      }

      /** Whether the path already visits the vertex at {@code index}, in an earlier part of it or earlier in this repetition. */
      private boolean repeatsAVertex(final int index) {
        final RID identity = nodes[index].getIdentity();
        if (pathVertices.contains(identity))
          return true;
        for (int i = 1; i < index; i++)
          if (nodes[i].getIdentity().equals(identity))
            return true;
        return false;
      }

      /** Goes on from where the last repetition was found, to the next complete assignment or to the end of the search. */
      private Repetition findNext() {
        final int lastHop = edges.length - 1;
        while (hop >= 0) {
          final Direction direction = innerRelationships.get(hop).getDirection();
          final Iterator<Edge> hopCandidates = candidates[hop];
          boolean deeper = false;

          while (!deeper && hopCandidates.hasNext()) {
            guard.check();
            final Edge edge = hopCandidates.next();
            final RID edgeId = edge.getIdentity();
            if (usedEdges.contains(edgeId))
              continue;
            if (relationshipProperties[hop] != null && !matchesResolved(edge, relationshipProperties[hop]))
              continue;
            if (relationshipPredicates[hop] != null && !relationshipPredicates[hop].test(edge))
              continue;

            // Written into the arrays before the check so the node's own inline WHERE is evaluated in the
            // scope the repetition has built so far - the relationship that reached it included.
            edges[hop] = edge;
            nodes[hop + 1] = otherEnd(edge, nodes[hop], direction);
            if (acyclic && repeatsAVertex(hop + 1))
              continue;
            if (!matchesInnerNode(nodes, edges, hop + 1))
              continue;

            if (hop == lastHop) {
              if (group.getInnerWhere() == null || innerWhereReadsTarget
                  || group.getInnerWhere().evaluate(repetitionScope(input, nodes, edges, nodes.length - 1), context))
                return new Repetition(nodes.clone(), edges.clone());
              continue;
            }

            // The rest of this hop waits until the hops after it are done: opening the next one ends this loop
            usedEdges.add(edgeId);
            held[hop] = edgeId;
            open(hop + 1);
            deeper = true;
          }

          if (!deeper) {
            // Every relationship of this hop was tried: back to the hop before it, giving back the one it was extended with
            candidates[hop] = null;
            hop--;
            if (hop >= 0)
              usedEdges.remove(held[hop]);
          }
        }
        return null;
      }
    }

    /**
     * Applies inner node {@code index}'s labels, resolved inline properties and inline {@code WHERE}.
     * <p>
     * The inline {@code WHERE} is evaluated in the same scope the group-level {@code WHERE} gets, truncated
     * to what this repetition has bound so far, so {@code ((x)-[r]->(y WHERE y.w > x.w))} reads a real
     * {@code x}. Truncation is not cosmetic: the arrays are reused across sibling candidates, so entries
     * past {@code index} still hold the previous branch's vertices and relationships.
     */
    private boolean matchesInnerNode(final Vertex[] nodes, final Edge[] edges, final int index) {
      final Vertex vertex = nodes[index];
      final NodePattern pattern = innerNodes.get(index);
      if (pattern.hasLabels() && !Labels.matches(vertex, pattern.getLabels(), pattern.isLabelDisjunction()))
        return false;
      if (nodeProperties[index] != null && !matchesResolved(vertex, nodeProperties[index]))
        return false;
      return !pattern.hasWhereExpression()
          || pattern.getWhereExpression().evaluate(repetitionScope(input, nodes, edges, index), context);
    }

    /** Checks the right boundary: the pinned target if the row already bound one, then its own constraints. */
    private boolean acceptsEndpoint(final Vertex candidate) {
      if (boundTarget != null && !candidate.getIdentity().equals(boundTarget.getIdentity()))
        return false;
      if (targetNodePattern == null)
        return true;
      if ((targetNodePattern.hasLabels() || targetNodePattern.hasDynamicLabels())
          && !Labels.matches(candidate, targetLabels, targetNodePattern.isLabelDisjunction()))
        return false;
      if (targetNodePattern.hasProperties()
          && !InlineProperties.matches(candidate, targetNodePattern.getProperties(), input, context))
        return false;
      return !targetNodePattern.hasWhereExpression() || matchesBoundaryWhere(candidate);
    }

    /**
     * Evaluates the right boundary node's own inline {@code WHERE}. The boundary sits outside the group,
     * so its scope is the incoming row plus its own binding - never the group's per-repetition bindings,
     * which have no single value at that point.
     */
    private boolean matchesBoundaryWhere(final Vertex candidate) {
      final ResultInternal scope = new ResultInternal();
      for (final String property : input.getPropertyNames())
        scope.setProperty(property, input.getProperty(property));
      final String variable = targetNodePattern.getVariable();
      if (variable != null && !variable.isEmpty())
        scope.setProperty(variable, candidate);
      return targetNodePattern.getWhereExpression().evaluate(scope, context);
    }
  }

  private static boolean matchesResolved(final Document record, final Map<String, Object> resolved) {
    for (final Map.Entry<String, Object> entry : resolved.entrySet())
      if (!InlineProperties.matchesProperty(record, entry.getKey(), entry.getValue()))
        return false;
    return true;
  }

  /**
   * Builds the scope one repetition's predicates are evaluated in: the incoming row's bindings plus this
   * repetition's own single-valued bindings, up to and including inner node {@code boundThrough}.
   * Single-valued, not the group lists - an inner {@code WHERE} constrains the repetition it is written
   * inside, so {@code WHERE r.weight > 5} reads one relationship.
   *
   * @param boundThrough index of the last inner node bound so far; nodes and relationships past it are
   *                     left out, because the arrays are reused across sibling candidates and still carry
   *                     the previous branch's values there
   */
  private ResultInternal repetitionScope(final Result input, final Vertex[] nodes, final Edge[] edges,
      final int boundThrough) {
    final ResultInternal scope = new ResultInternal();
    for (final String property : input.getPropertyNames())
      scope.setProperty(property, input.getProperty(property));
    for (int i = 0; i <= boundThrough; i++) {
      final String variable = innerNodes.get(i).getVariable();
      if (variable != null && !variable.isEmpty())
        scope.setProperty(variable, nodes[i]);
      if (i > 0) {
        final String relVariable = innerRelationships.get(i - 1).getVariable();
        if (relVariable != null && !relVariable.isEmpty())
          scope.setProperty(relVariable, edges[i - 1]);
      }
    }
    return scope;
  }

  /**
   * The labels a node pattern requires, with any Cypher 25 dynamic {@code $(expression)} label resolved
   * against the current row. Only the boundary node patterns can carry one - a dynamic label inside the
   * group is refused at parse time, since it would resolve per row rather than per repetition.
   */
  private List<String> resolveLabels(final NodePattern pattern, final Result input) {
    if (!pattern.hasDynamicLabels())
      return pattern.getLabels();
    return DynamicNodeLabels.resolveForMatch(pattern, input, dynamicLabelEvaluator, context);
  }

  private Result buildRow(final Result input, final Vertex end, final List<Repetition> repetitions) {
    final ResultInternal row = new ResultInternal();
    for (final String property : input.getPropertyNames())
      row.setProperty(property, input.getProperty(property));

    for (int i = 0; i < innerNodes.size(); i++) {
      final String variable = innerNodes.get(i).getVariable();
      if (variable != null && !variable.isEmpty()) {
        final List<Vertex> values = new ArrayList<>(repetitions.size());
        for (final Repetition repetition : repetitions)
          values.add(repetition.nodes()[i]);
        row.setProperty(variable, values);
      }
    }
    for (int i = 0; i < innerRelationships.size(); i++) {
      final String declared = innerRelationships.get(i).getVariable();
      // an anonymous inner relationship goes on the row under its hidden name, if it has one, for the later hops of the clause
      final String variable = declared != null && !declared.isEmpty() ? declared :
          anonymousRelationshipVariables != null ? anonymousRelationshipVariables[i] : null;
      if (variable != null) {
        final List<Edge> values = new ArrayList<>(repetitions.size());
        for (final Repetition repetition : repetitions)
          values.add(repetition.edges()[i]);
        row.setProperty(variable, values);
      }
    }

    row.setProperty(targetVariable, end);

    if (pathVariable != null) {
      // A path variable binds a PATH, also when the group is all the path spans: it used to bind a LIST<PATH> there, one
      // path per repetition, so length(p) and nodes(p) read a list instead of the path (issue #9940)
      TraversalPath concatenated = input.getProperty(pathVariable) instanceof TraversalPath existing ? existing : null;
      for (final Repetition repetition : repetitions) {
        final TraversalPath segment = toPath(repetition);
        concatenated = concatenated == null ? segment : new TraversalPath(concatenated, segment);
      }
      if (concatenated == null)
        concatenated = new TraversalPath(end);
      row.setProperty(pathVariable, concatenated);
    }
    return row;
  }

  /** The vertices the segments before the group already visit, the group's left boundary included. */
  private Set<RID> collectPathVertices(final Result input, final Vertex start) {
    final Set<RID> visited = new HashSet<>();
    visited.add(start.getIdentity());
    if (pathVariable != null && input.getProperty(pathVariable) instanceof TraversalPath path)
      for (final Vertex vertex : path.getVertices())
        visited.add(vertex.getIdentity());
    return visited;
  }

  private static TraversalPath toPath(final Repetition repetition) {
    TraversalPath path = new TraversalPath(repetition.nodes()[0]);
    for (int i = 0; i < repetition.edges().length; i++)
      path = new TraversalPath(path, repetition.edges()[i], repetition.nodes()[i + 1]);
    return path;
  }

  /**
   * Collects the relationships the incoming row already binds within this MATCH clause, so the group
   * cannot reuse one. Only the clause's own variables are examined: Cypher scopes relationship isomorphism
   * to a single MATCH clause.
   */
  private EdgeIdentityMultiset collectBoundRelationships(final Result input) {
    final EdgeIdentityMultiset used = new EdgeIdentityMultiset();
    collectBoundRelationships(input, clauseVariables, used);
    collectBoundRelationships(input, clauseRelationshipVariables, used);
    return used;
  }

  private void collectBoundRelationships(final Result input, final Set<String> scope, final EdgeIdentityMultiset used) {
    final List<String> groupVariables = group.getGroupVariables();
    for (final String property : scope) {
      if (property.equals(targetVariable) || property.equals(pathVariable) || groupVariables.contains(property))
        continue;
      collectRelationships(input.getProperty(property), used);
    }
  }

  private static void collectRelationships(final Object value, final EdgeIdentityMultiset used) {
    if (value instanceof Edge edge)
      used.add(edge.getIdentity());
    else if (value instanceof TraversalPath path) {
      for (final Edge edge : path.getEdges())
        used.add(edge.getIdentity());
    } else if (value instanceof Iterable<?> items) {
      for (final Object item : items)
        collectRelationships(item, used);
    }
  }

  private static Vertex otherEnd(final Edge edge, final Vertex from, final Direction direction) {
    if (direction == Direction.OUT)
      return edge.getInVertex();
    if (direction == Direction.IN)
      return edge.getOutVertex();
    final Vertex out = edge.getOutVertex();
    return out.getIdentity().equals(from.getIdentity()) ? edge.getInVertex() : out;
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder("  ".repeat(Math.max(0, depth * indent)));
    builder.append("+ QUANTIFIED PATH (").append(sourceVariable).append(")").append(group)
        .append("(").append(targetVariable).append(")");
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }
    return builder.toString();
  }
}
