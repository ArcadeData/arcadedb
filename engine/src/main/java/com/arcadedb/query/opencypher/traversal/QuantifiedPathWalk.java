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
package com.arcadedb.query.opencypher.traversal;

import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeIdentityMultiset;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathMode;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.executor.SelfLoops;
import com.arcadedb.query.opencypher.executor.steps.BoundNodeCheckStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Function;
import java.util.function.IntSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The search of a quantified group (GQL quantified path pattern, issue #4531), {@code (a)((x)-[r:R]->(y) WHERE r.w > 5){1,3}(b)}, for the
 * operator of the optimizer and the step alike (#15593).
 * <p>
 * For every input row it searches the repetitions of the inner pattern depth first from the node the row binds to one end of the group.
 * A repetition starts where the one before it ended, and a row is made for every node reached with a number of repetitions the quantifier
 * allows. The search is resumable, so the rows of one input row are built as they are pulled and not all before the first is returned.
 * <p>
 * From the right end of the group ({@code backwards}) the inner pattern is walked from its last node to its first, each relationship the
 * other way, and the lists and the path are turned round on the row: the answer is the one of the walk from the left end.
 * <p>
 * A variable written inside the group binds a list on the row with one element per repetition; with none, legal for {@code {0,n}} and
 * {@code *}, it is empty and both ends are one node. No relationship is walked twice, across the whole group and against the ones the
 * row binds in the same {@code MATCH}, which is also what ends a quantifier with no upper bound on a graph with cycles.
 * <p>
 * Immutable: the state of a search is in the {@link Rows} of one execution.
 */
public final class QuantifiedPathWalk {
  /** The most rows one pull builds, whatever batch the consumer asked for. */
  private static final int MAX_BATCH_ROWS      = 1024;
  /** What one stacked level of a search holds, estimated: its repetition and its cursor, whose arrays grow with the hops of the group. */
  private static final int LEVEL_BYTES         = 256;
  private static final int LEVEL_BYTES_PER_HOP = 64;

  /** The names on the rows. {@code path} is null when nothing asks for the path of the group. */
  public record Names(String start, String end, String path) {
  }

  /**
   * The names the lists of the group have on the row, one per node and per relationship of the inner pattern in written order, null for
   * one that is not put there.
   */
  public record Lists(String[] nodes, String[] relationships) {
    /** The names the query wrote, and {@code anonymousRelationships}, from {@link #anonymousRelationshipVariables}, when it is not null. */
    public static Lists of(final QuantifiedPathPattern group, final String[] anonymousRelationships) {
      final List<NodePattern> innerNodes = group.getInnerPattern().getNodes();
      final String[] nodes = new String[innerNodes.size()];
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = nameOrNull(innerNodes.get(i).getVariable());
      final String[] relationships = new String[nodes.length - 1];
      for (int i = 0; i < relationships.length; i++) {
        relationships[i] = nameOrNull(group.getInnerPattern().getRelationship(i).getVariable());
        if (relationships[i] == null && anonymousRelationships != null)
          relationships[i] = anonymousRelationships[i];
      }
      return new Lists(nodes, relationships);
    }

    /** Every name a list is bound under. */
    public Set<String> names() {
      final Set<String> names = new HashSet<>(Arrays.asList(nodes));
      names.addAll(Arrays.asList(relationships));
      names.remove(null);
      return names;
    }

    /** The same names without those that are not among {@code kept}, for the variables another group binds on the row. */
    public Lists only(final Collection<String> kept) {
      return new Lists(among(nodes, kept), among(relationships, kept));
    }

    private static String[] among(final String[] names, final Collection<String> kept) {
      final String[] all = names.clone();
      for (int i = 0; i < all.length; i++)
        if (all[i] != null && !kept.contains(all[i]))
          all[i] = null;
      return all;
    }

    /** The same names, with one that {@code namer} makes up for each relationship that has none. */
    public Lists relationshipsNamed(final Supplier<String> namer) {
      return new Lists(nodes, named(relationships, namer));
    }

    /** The same names, with one that {@code namer} makes up for each list that has none. */
    public Lists allNamed(final Supplier<String> namer) {
      return new Lists(named(nodes, namer), named(relationships, namer));
    }

    private static String[] named(final String[] names, final Supplier<String> namer) {
      final String[] all = names.clone();
      for (int i = 0; i < all.length; i++)
        if (all[i] == null)
          all[i] = namer.get();
      return all;
    }

    private static String nameOrNull(final String variable) {
      return variable != null && !variable.isEmpty() ? variable : null;
    }
  }

  private final Names                                names;
  private final QuantifiedPathPattern                group;
  private final Lists                                lists;
  private final boolean                              backwards;
  private final QuantifiedPathConditions             conditions;
  private final Function<Result, Predicate<Vertex>>  endTest;
  private final Function<Result, Predicate<Vertex>>  lastTest;
  private final Set<String>                          relationshipsBoundBefore;
  /** The path is ACYCLIC: the search leaves a branch as soon as it repeats a vertex, instead of walking every trail of it (#14826). */
  private final boolean                              acyclic;
  // The inner pattern in the order it is walked
  private final List<NodePattern>                    innerNodes;
  private final RelationshipPattern[]                innerRelationships;
  private final Direction[]                          directions;
  private final String[][]                           types;

  /**
   * @param names                    the variables of the end the walk starts from, of the one it goes to and of the path
   * @param backwards                whether the walk starts from the right end of the group
   * @param conditions               the conditions of the group, for a walk from the same end
   * @param endTest                  what the pattern asks of the node the walk goes to, made once per input row; null for nothing
   * @param lastTest                 what the clause asks of that node once the group accepts the walk, made like {@code endTest}: one that
   *                                 can fail is not asked of a node the group refuses; null for nothing
   * @param relationshipsBoundBefore the names on the row that may bind a relationship of the same {@code MATCH} clause, or a list or a
   *                                 path of them
   * @param pathMode                 the mode of the path the group belongs to
   */
  public QuantifiedPathWalk(final Names names, final QuantifiedPathPattern group, final Lists lists, final boolean backwards,
      final QuantifiedPathConditions conditions, final Function<Result, Predicate<Vertex>> endTest,
      final Function<Result, Predicate<Vertex>> lastTest, final Collection<String> relationshipsBoundBefore, final PathMode pathMode) {
    this.names = names;
    this.group = group;
    this.lists = lists;
    this.backwards = backwards;
    this.conditions = conditions;
    this.endTest = endTest;
    this.lastTest = lastTest;
    this.acyclic = pathMode == PathMode.ACYCLIC;

    final Set<String> before = new HashSet<>(relationshipsBoundBefore);
    before.remove(names.end());
    before.remove(names.path());
    // A name of the group this walk does not bind is the list of another group of the clause, whose relationships are taken
    before.removeAll(lists.names());
    this.relationshipsBoundBefore = before;

    final List<NodePattern> nodes = group.getInnerPattern().getNodes();
    this.innerNodes = backwards ? nodes.reversed() : nodes;
    final int hops = nodes.size() - 1;
    this.innerRelationships = new RelationshipPattern[hops];
    this.directions = new Direction[hops];
    this.types = new String[hops][];
    for (int i = 0; i < hops; i++) {
      final RelationshipPattern relationship = group.getInnerPattern().getRelationship(written(i, hops));
      innerRelationships[i] = relationship;
      directions[i] = backwards ? relationship.getDirection().reverse() : relationship.getDirection();
      types[i] = relationship.hasTypes() ? relationship.getTypes().toArray(new String[0]) : null;
    }
  }

  /**
   * The hidden names under which a group binds the edges of its inner relationships written without a variable, one entry per
   * inner relationship (null for a named one), or null when it binds none. What runs after the group in the same MATCH clause keeps
   * relationship uniqueness by reading the clause's variables off the row, so the edges of an anonymous inner relationship, bound
   * nowhere, could be walked again by a later group or hop (issue #14097). Bound only when another hop of the clause could be the
   * same edge ({@code hopMayShareAnEdge}), so a group alone in its clause pays nothing.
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

  /** The index in the written pattern of the {@code index}-th of {@code count} elements walked, and the other way round. */
  private int written(final int index, final int count) {
    return backwards ? count - 1 - index : index;
  }

  /** One matched repetition: the vertices and relationships the inner pattern bound this time round, in the order of the walk. */
  private record Repetition(Vertex[] nodes, Edge[] edges) {
  }

  /** The rows of one execution. {@code input} is asked for the rows to start from when the first one is needed. */
  public class Rows implements ResultSet {
    private final CommandContext      context;
    private final int                 batch;
    private final Supplier<ResultSet> input;
    private final WorkGuard           guard;
    private       ResultSet           inputRows;
    // The search of the input row being expanded: resumed by the next pull when the batch filled up before it ended. Volatile: a query
    // is closed by another thread than the one that runs it too
    private volatile RowSearch        search;
    private       List<Result>        buffer      = new ArrayList<>();
    private       int                 bufferIndex = 0;
    private       boolean             finished    = false;

    public Rows(final Supplier<ResultSet> input, final int batch, final CommandContext context) {
      this.input = input;
      // A batch is a hint, not a promise: a pull of "everything" is answered in batches too, and hasNext() asks for the next one
      this.batch = Math.min(batch, MAX_BATCH_ROWS);
      this.context = context;
      this.guard = WorkGuard.forCommandDeadline(context);
    }

    @Override
    public boolean hasNext() {
      if (bufferIndex < buffer.size())
        return true;
      if (finished)
        return false;
      fetchMore();
      return bufferIndex < buffer.size();
    }

    @Override
    public Result next() {
      if (!hasNext())
        throw new NoSuchElementException();
      return buffer.get(bufferIndex++);
    }

    private void fetchMore() {
      buffer = new ArrayList<>();
      bufferIndex = 0;

      long time = 0;
      while (buffer.size() < batch) {
        guard.check();
        if (search == null) {
          if (inputRows == null)
            inputRows = input.get();
          if (!inputRows.hasNext()) {
            finished = true;
            break;
          }

          search = openSearch(inputRows.next(), context, guard);
          if (search == null)
            continue;
        }

        final long begin = context.isProfiling() ? System.nanoTime() : 0;
        try {
          if (search.advance(buffer, batch))
            search = null;
        } finally {
          if (context.isProfiling())
            time += System.nanoTime() - begin;
        }
      }
      if (context.isProfiling())
        profiled(buffer.size(), time);
    }

    /** Told after each pull of a profiled statement what the searches built and how long they took, the input left out. */
    protected void profiled(final int rows, final long nanos) {
    }

    /** Gives back what a search stopped before its end still holds, as a {@code LIMIT} that is satisfied leaves it. */
    public void release() {
      finished = true;
      final RowSearch open = search;
      if (open != null) {
        search = null;
        open.release();
      }
    }

    @Override
    public void close() {
      release();
      if (inputRows != null)
        inputRows.close();
    }
  }

  /**
   * @return the search, or null when the row binds no vertex to the end the walk starts from, or binds the one it goes to to null or to
   * a value that is not a node
   */
  private RowSearch openSearch(final Result input, final CommandContext context, final WorkGuard guard) {
    if (!(input.getProperty(names.start()) instanceof Vertex start))
      return null;

    final Object endValue = input.getProperty(names.end());
    // An end an earlier clause bound to null (an OPTIONAL MATCH that found nothing, #12728) or to a value that is not a node (a
    // link or a string a WITH projected, #13534) is bound, and no vertex can be reached as it
    if (BoundNodeCheckStep.isUnmatchableNodeBinding(input, names.end(), endValue))
      return null;
    return new RowSearch(input, endValue instanceof Vertex vertex ? vertex : null, start, context, guard);
  }

  /**
   * One input row's search. Everything the inner pattern needs that depends on the row and not on the candidate is computed once here
   * rather than per candidate relationship, which is where a group over a dense vertex spends its time.
   */
  private final class RowSearch {
    private final Result                          input;
    private final Vertex                          boundEnd;
    private final Vertex                          start;
    private final CommandContext                  context;
    private final WorkGuard                       guard;
    private final Predicate<Vertex>               endHolds;
    private final Predicate<Vertex>               lastHolds;
    // NOT A Set<RID>: PARALLEL LIGHTWEIGHT TWINS SHARE THEIR RID AND ARE STILL TWO RELATIONSHIPS (ISSUE #9983)
    private final EdgeIdentityMultiset            usedEdges;
    // The vertices of the path up to the last repetition taken, null unless it is ACYCLIC
    private final Set<RID>                        pathVertices;
    private final List<Repetition>                repetitions = new ArrayList<>();
    // One iterator per visited level, see #advance
    private final Deque<Iterator<Repetition>>     pending     = new ArrayDeque<>();
    private final QuantifiedPathConditions.ForRow rowConditions;
    private final Predicate<Edge>[]               relationshipPredicates;
    // What the levels of the search hold: charged to the element cap and the query's heap budget while they are stacked
    private final OperationHeapLimit              heapLimit;
    private final int                             levelBytes;
    private       boolean                         started     = false;

    @SuppressWarnings("unchecked")
    private RowSearch(final Result input, final Vertex boundEnd, final Vertex start, final CommandContext context, final WorkGuard guard) {
      this.input = input;
      this.boundEnd = boundEnd;
      this.start = start;
      this.context = context;
      this.guard = guard;
      this.heapLimit = OperationHeapLimit.of(context, "repetitions", "quantified path pattern");
      this.levelBytes = LEVEL_BYTES + LEVEL_BYTES_PER_HOP * innerRelationships.length * (acyclic ? 2 : 1);
      this.pathVertices = acyclic ? collectPathVertices() : null;
      // Seeding the used-relationship set with the ones the row already binds makes isomorphism a single
      // check inside the search instead of a whole-match rejection at the end, so a conflicting branch is
      // pruned as soon as it appears.
      this.usedEdges = new EdgeIdentityMultiset();
      for (final String name : relationshipsBoundBefore)
        collectRelationships(input.getProperty(name), usedEdges);

      this.rowConditions = conditions.new ForRow(input, boundEnd != null, context);
      this.relationshipPredicates = new Predicate[innerRelationships.length];
      for (int i = 0; i < relationshipPredicates.length; i++)
        // Built through the pattern's own factory so the inline-WHERE evaluation scope has one definition
        // shared with every other traversal evaluator, per RelationshipPattern#buildInlineWherePredicate.
        if (conditions.isJudgedAlone(i))
          relationshipPredicates[i] = innerRelationships[i].buildInlineWherePredicate(input, context);
      this.endHolds = endTest != null ? endTest.apply(input) : null;
      this.lastHolds = lastTest != null ? lastTest.apply(input) : null;
    }

    /** The vertices the segments before the group already visit, the end the walk starts from included. */
    private Set<RID> collectPathVertices() {
      final Set<RID> visited = new HashSet<>();
      visited.add(start.getIdentity());
      if (names.path() != null && input.getProperty(names.path()) instanceof TraversalPath path)
        for (final Vertex vertex : path.getVertices())
          visited.add(vertex.getIdentity());
      return visited;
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
      if (done >= group.getMinRepetitions() && isTheEnd(current))
        out.add(buildRow(input, current, repetitions));

      pending.push(done < group.getMaxRepetitions() ? new RepetitionCursor(current) : Collections.emptyIterator());
      // A level is a few arrays however many relationships its vertex has, but a chain of them is as long as the trail
      if (heapLimit.isExceededBy(pending.size())) {
        release();
        heapLimit.check(pending.size());
      }
      heapLimit.charge(levelBytes);
    }

    /** Whether the walk may end here: the node the row binds already, or one the pattern accepts, with every repetition judged by it. */
    private boolean isTheEnd(final Vertex candidate) {
      if (boundEnd != null && !candidate.getIdentity().equals(boundEnd.getIdentity()))
        return false;
      if (endHolds != null && !endHolds.test(candidate))
        return false;
      if (rowConditions.waitForTheEnd())
        for (final Repetition repetition : repetitions)
          if (!rowConditions.holdAtTheEnd(candidate, repetition.nodes(), repetition.edges()))
            return false;
      return lastHolds == null || lastHolds.test(candidate);
    }

    /** Gives back what the stacked levels hold: when the search ends, or is dropped before it does. */
    private void release() {
      heapLimit.release();
    }

    /**
     * Every way the inner pattern matches once starting at one vertex, in the order of its hops, found one at a time as they are asked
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
        edges = new Edge[innerRelationships.length];
        held = new RID[edges.length];
        candidates = new Iterator[edges.length];
        nodes[0] = current;

        // The constraints of the inner node a repetition starts from hold for every repetition, not only the first: the outer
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
        final Direction direction = directions[hopIndex];
        // The incoming side of a unidirectional edge type comes from the query's lookup (issue #8625)
        final Iterator<Edge> lookup = IncomingEdgeLookup.getEdges(context, nodes[hopIndex], direction.toArcadeDirection(),
            types[hopIndex]);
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
          final Iterator<Edge> hopCandidates = candidates[hop];
          boolean deeper = false;

          while (!deeper && hopCandidates.hasNext()) {
            guard.check();
            final Edge edge = hopCandidates.next();
            final RID edgeId = edge.getIdentity();
            if (usedEdges.contains(edgeId))
              continue;
            if (!rowConditions.relationshipHolds(hop, edge))
              continue;
            if (relationshipPredicates[hop] != null && !relationshipPredicates[hop].test(edge))
              continue;

            edges[hop] = edge;
            nodes[hop + 1] = otherEnd(edge, nodes[hop], directions[hop]);
            if (acyclic && repeatsAVertex(hop + 1))
              continue;
            if (!matchesInnerNode(nodes, edges, hop + 1))
              continue;

            if (hop == lastHop)
              return new Repetition(nodes.clone(), edges.clone());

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

    /** The labels and the property map of inner node {@code index}, then every condition of the group that can be told from there on. */
    private boolean matchesInnerNode(final Vertex[] nodes, final Edge[] edges, final int index) {
      final NodePattern pattern = innerNodes.get(index);
      return (!pattern.hasLabels() || Labels.matches(nodes[index], pattern.getLabels(), pattern.isLabelDisjunction()))
          && rowConditions.nodeHolds(index, nodes) && rowConditions.holdAt(index, nodes, edges);
    }
  }

  private Result buildRow(final Result input, final Vertex end, final List<Repetition> walked) {
    final List<Repetition> repetitions = backwards ? walked.reversed() : walked;
    final ResultInternal row = new ResultInternal();
    for (final String property : input.getPropertyNames())
      row.setProperty(property, input.getProperty(property));

    for (int i = 0; i < lists.nodes().length; i++)
      if (lists.nodes()[i] != null) {
        final int index = written(i, lists.nodes().length);
        final List<Vertex> values = new ArrayList<>(repetitions.size());
        for (final Repetition repetition : repetitions)
          values.add(repetition.nodes()[index]);
        row.setProperty(lists.nodes()[i], values);
      }
    for (int i = 0; i < lists.relationships().length; i++)
      if (lists.relationships()[i] != null) {
        final int index = written(i, lists.relationships().length);
        final List<Edge> values = new ArrayList<>(repetitions.size());
        for (final Repetition repetition : repetitions)
          values.add(repetition.edges()[index]);
        row.setProperty(lists.relationships()[i], values);
      }

    row.setProperty(names.end(), end);

    if (names.path() != null) {
      // A path variable binds a PATH, also when the group is all the path spans: it used to bind a LIST<PATH> there, one
      // path per repetition, so length(p) and nodes(p) read a list instead of the path (issue #9940)
      TraversalPath path = input.getProperty(names.path()) instanceof TraversalPath existing ? existing : null;
      for (final Repetition repetition : repetitions) {
        final TraversalPath segment = toPath(repetition);
        path = path == null ? segment : new TraversalPath(path, segment);
      }
      row.setProperty(names.path(), path != null ? path : new TraversalPath(end));
    }
    return row;
  }

  private TraversalPath toPath(final Repetition repetition) {
    final int hops = repetition.edges().length;
    TraversalPath path = new TraversalPath(repetition.nodes()[written(0, hops + 1)]);
    for (int i = 0; i < hops; i++)
      path = new TraversalPath(path, repetition.edges()[written(i, hops)], repetition.nodes()[written(i + 1, hops + 1)]);
    return path;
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
}
