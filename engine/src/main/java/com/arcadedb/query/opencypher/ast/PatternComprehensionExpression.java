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
package com.arcadedb.query.opencypher.ast;

import com.arcadedb.query.opencypher.DeferredPatternChecks;
import com.arcadedb.schema.Schema;
import com.arcadedb.query.opencypher.executor.PatternGraph;
import com.arcadedb.query.opencypher.LinkedPatterns;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeIdentityMultiset;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.executor.SelfLoops;
import com.arcadedb.query.opencypher.executor.steps.BoundNodeCheckStep;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.opencypher.traversal.GraphTraverser;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.opencypher.traversal.VariableLengthPathTraverser;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.VariableOverlayResult;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Expression representing a pattern comprehension.
 * Syntax: [(variable =)? pattern WHERE filterExpression | mapExpression]
 * <p>
 * Examples:
 * - [(a)-->(friend) | friend.name] -> list of friend names
 * - [(a)-->(friend) WHERE friend.name <> 'B' | friend.name] -> filtered list
 * - [(a)-[:KNOWS]->(friend) | friend.name] -> list of KNOWS friend names
 */
public class PatternComprehensionExpression implements Expression {
  private final String pathVariable;      // Optional path variable name
  private final PathPattern pathPattern;
  private final Expression whereExpression;  // Optional filter
  private final Expression mapExpression;    // Required mapping (after |)
  private final String text;
  // The comprehension's size as a one-hop degree, when no element can change it: no filter, and a projection that is a
  // variable or a literal, so evaluating it per match can neither fail nor be skipped (issue #11891)
  private final OneHopPattern sizeAsDegree;
  // The index seek of an uncorrelated start whose property the predicates pin to values of the outer row, null when nothing
  // pins one (issue #13622)
  private final PatternStartSeek startSeek;
  // The position in the written pattern of the node the walk starts from, 0 for the pattern as written. The first hops, as many as this, go
  // back from it to the first node, so their part of a path or a list of relationships is handed back the other way round. The other hops go
  // on from it to the last node
  private final int startNode;
  // The inline checks of the written pattern that cannot be made while it is walked in another order, null when there are none
  private final BooleanExpression deferredChecks;
  // The same comprehension walked from another node, by the position of the node, for a pattern that starts in a linked database (issues
  // #15819, #16285). Each is built the first time, and is this one when the pattern can only be walked as written
  private volatile PatternComprehensionExpression[] fromNode;

  public PatternComprehensionExpression(final String pathVariable, final PathPattern pathPattern,
      final Expression whereExpression, final Expression mapExpression, final String text) {
    this(pathVariable, pathPattern, whereExpression, mapExpression, text, 0, null);
  }

  private PatternComprehensionExpression(final String pathVariable, final PathPattern pathPattern,
      final Expression whereExpression, final Expression mapExpression, final String text, final int startNode,
      final BooleanExpression deferredChecks) {
    this.deferredChecks = deferredChecks;
    this.startNode = startNode;
    this.pathVariable = pathVariable;
    this.pathPattern = pathPattern;
    this.whereExpression = whereExpression;
    this.mapExpression = mapExpression;
    this.text = text;
    this.sizeAsDegree = whereExpression == null
        && (mapExpression instanceof VariableExpression || mapExpression instanceof LiteralExpression) ?
        OneHopPattern.of(pathPattern) :
        OneHopPattern.UNSUPPORTED;
    this.startSeek = PatternStartSeek.of(pathPattern, pathVariable, whereExpression);
  }

  /**
   * The number of elements {@link #evaluate} would answer, read off the edge list of the bound vertex without building the
   * list, or {@link OneHopPattern#NOT_ANSWERED} when the list has to be built to know it. What {@code size()} of the
   * comprehension asks for (issue #11891).
   */
  public long countElements(final Result result, final CommandContext context) {
    // The list is built from the relationship records, so the user's permission to read them is still asked
    return sizeAsDegree.count(result, context, OneHopPattern.Question.SIZE);
  }

  /**
   * The list the comprehension evaluates to, built under the per-operation element cap and the query heap budget, as the
   * list of a SQL subquery and of a Cypher {@code COLLECT { ... }} are (issue #10160): a pattern over a supernode or an
   * uncorrelated start enumerates as many matches as the graph holds.
   * <p>
   * It also carries the command's deadline into the walk: a comprehension is evaluated inside one row, so the walk never
   * returns to a step boundary where the timeout or a termination could be noticed, and an uncorrelated start walked the
   * whole graph past {@code arcadedb.command.timeout} (issue #13622).
   */
  private static final class Collected {
    private final List<Object>       values = new ArrayList<>();
    private final OperationHeapLimit limit;
    private final WorkGuard          guard;
    private       int                steps;
    // The vertex the current walk started from, where the hops towards the last node leave from
    private       Vertex             startVertex;
    // How many elements of the current path go from there back to the first node, both included
    private       int                elementsBack;

    private Collected(final OperationHeapLimit limit, final WorkGuard guard) {
      this.limit = limit;
      this.guard = guard;
    }

    void add(final Object value) {
      values.add(value);
      limit.add(values.size(), value);
    }

    /** One unit of work of the walk: a candidate start vertex or an edge expanded. */
    void step() {
      guard.checkPeriodically(steps++);
    }
  }

  @Override
  public Object evaluate(final Result result, final CommandContext context) {
    if (startNode == 0) {
      final int start = nodeToStartFrom(result, context);
      if (start > 0) {
        final PatternComprehensionExpression walk = walkedFrom(start);
        if (walk != this)
          return walk.evaluate(result, context);
      }
    }

    // AN EXPRESSION'S LIST IS ITS VALUE: THE BYTES ARE HELD WHILE IT IS BUILT AND GIVEN BACK WHEN IT IS RETURNED, AS
    // OperationHeapLimit.materializeForExpression() DOES FOR A SUBQUERY
    final OperationHeapLimit limit = OperationHeapLimit.of(context, "pattern comprehension");
    final Collected resultList = new Collected(limit, WorkGuard.forCommandDeadline(context));
    final List<Object> pathElements = new ArrayList<>();
    // Relationship uniqueness spans the whole pattern, every hop and every relationship a variable-length hop walks. A
    // single fixed-length hop cannot repeat a relationship, so the common [(a)-->(b) | b] tracks nothing. A pattern with a
    // variable-length hop always gets the set: traverseVariableLength and traverseBoundRelationshipList rely on it
    final int hops = pathPattern.getRelationshipCount();
    final EdgeIdentityMultiset usedEdges =
        hops > 1 || (hops == 1 && pathPattern.getRelationship(0).isVariableLength()) ? new EdgeIdentityMultiset() : null;
    try {
      traversePattern(context, 0, result, resultList, pathElements, usedEdges, null);
    } finally {
      limit.release();
    }
    return resultList.values;
  }

  private PatternComprehensionExpression walkedFrom(final int node) {
    final PatternComprehensionExpression[] known = fromNode;
    if (known != null && known[node] != null)
      return known[node];
    // The checks that read a variable this walk binds later wait for the whole pattern. When one cannot, the written walk stays
    final AtomicInteger names = new AtomicInteger();
    final DeferredPatternChecks checks = DeferredPatternChecks.of(pathPattern, () -> "  dfr" + names.getAndIncrement());
    final PatternComprehensionExpression walk = checks == null ? this : new PatternComprehensionExpression(pathVariable,
        PatternGraph.walkedFrom(checks.pattern(), node), whereExpression, mapExpression, text, node, checks.predicate());
    // A copy, so the array is never seen half written. Two threads can lose the walk of one of them, which is then built again
    final PatternComprehensionExpression[] updated = known != null ? known.clone() : new PatternComprehensionExpression[pathPattern.getNodeCount()];
    updated[node] = walk;
    fromNode = updated;
    return walk;
  }

  /**
   * The position of the node the pattern has to be walked from in a database with links (issue #15819), 0 for the walk as written. A node
   * bound to a vertex leads to every match, whatever database the others are in. With none, the vertices of the first node can be in a linked
   * database: the walk starts from the last one or, when that one can be linked too, from a node between them (issue #16285).
   */
  private int nodeToStartFrom(final Result result, final CommandContext context) {
    final Schema schema = context.getDatabase().getSchema();
    if (!DatabaseLinks.hasLinks(schema) || resolveVertex(pathPattern.getFirstNode(), result) != null
        || isBoundToNonNode(pathPattern.getFirstNode(), result))
      return 0;
    for (final RelationshipPattern relationship : pathPattern.getRelationships())
      if (relationship instanceof QuantifiedPathPattern
          || relationship.isVariableLength() && GraphTraverser.isBoundRelationshipList(result, relationship.getVariable()))
        return 0;
    final int last = pathPattern.getRelationshipCount();
    for (int i = last; i > 0; i--)
      if (resolveVertex(pathPattern.getNode(i), result) != null)
        return i;
    final int middle = LinkedPatterns.middleToStartFrom(schema, pathPattern);
    if (middle > 0)
      return middle;
    return LinkedPatterns.startsElsewhere(schema, pathPattern) ? last : 0;
  }

  private List<?> inWrittenOrder(final List<?> pathElements, final int elementsBack) {
    if (startNode == 0)
      return pathElements;
    final List<Object> written = new ArrayList<>(pathElements.size());
    written.addAll(pathElements.subList(0, elementsBack).reversed());
    written.addAll(pathElements.subList(elementsBack, pathElements.size()));
    return written;
  }

  private List<?> relationshipsInWrittenOrder(final List<?> relationships, final int hopIndex) {
    // null when the relationship has no variable to bind the list to
    return hopIndex < startNode && relationships != null ? new ArrayList<>(relationships).reversed() : relationships;
  }

  /**
   * Recursively traverse pattern hops, collecting results at each complete match.
   *
   * @param knownStartVertex the vertex that starts this hop when it is already known (the end
   *                         vertex of the previous hop). This is required for hops whose start
   *                         node is anonymous (e.g. {@code (:Person)} in a 2-hop pattern), because
   *                         such nodes carry no variable to resolve from {@code currentResult}
   *                         (issue #5007). Null at the first hop, where the start is resolved from
   *                         the outer-bound variable instead.
   */
  private void traversePattern(final CommandContext context, final int hopIndex,
      final Result currentResult, final Collected resultList,
      final List<Object> pathElements, final EdgeIdentityMultiset usedEdges, final Vertex knownStartVertex) {
    if (hopIndex == startNode)
      resultList.elementsBack = pathElements.size();
    if (hopIndex >= pathPattern.getRelationshipCount()) {
      // All hops matched - apply WHERE filter and map expression
      if (deferredChecks != null && !deferredChecks.evaluate(currentResult, context))
        return;
      if (whereExpression != null) {
        final Object filterValue = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(whereExpression, currentResult, context);
        if (!Boolean.TRUE.equals(BooleanCoercionExpression.toPredicate(filterValue)))
          return;
      }
      // Bind path variable if present (e.g., [p = (n)-->() | p]), over the row rather than on a copy of it (issue #12723)
      final Result evalResult = pathVariable != null && !pathVariable.isEmpty() ?
          // a TraversalPath, the value every other pattern binds, so the path functions read it (issue #9913)
          new VariableOverlayResult(currentResult, pathVariable).bind(TraversalPath.ofWalk(inWrittenOrder(pathElements, resultList.elementsBack))) :
          currentResult;
      resultList.add(OpenCypherQueryEngine.getExpressionEvaluator().evaluate(mapExpression, evalResult, context));
      return;
    }

    final NodePattern startNodePattern = pathPattern.getNode(hopIndex);
    // For hops after the first, the start vertex is the end vertex of the previous hop and is
    // passed in directly. This keeps anonymous intermediate nodes working, since they have no
    // variable to resolve from currentResult (issue #5007). The first hop towards the last node leaves from where the walk
    // started, not from the first node the previous hop reached.
    final Vertex startVertex = hopIndex > 0 && hopIndex == startNode ? resultList.startVertex :
        knownStartVertex != null ? knownStartVertex : resolveVertex(startNodePattern, currentResult);

    // First-hop start node is uncorrelated (no outer-bound variable, or the variable
    // is not bound to a vertex): iterate over candidate vertices in the graph
    // (issue #4106).
    if (startVertex == null) {
      // A leading variable in scope but bound to null (an OPTIONAL MATCH miss, WITH null AS a) or to a value that is not a
      // node (a link, a string) matches nothing; only a variable not in scope at all is an uncorrelated start (issues #11685,
      // #13534).
      if (hopIndex == 0 && !isBoundToNonNode(startNodePattern, currentResult))
        traverseUncorrelatedStart(context, currentResult, resultList, pathElements, usedEdges, startNodePattern);
      return;
    }

    // Label, inline-property and inline-WHERE constraints on the leading node, e.g.
    // [(a:Company WHERE a.v = 1)-[:E]->(x) | x]. Only the first hop needs the check here: every
    // later hop starts from the previous hop's end node, which matchesEndPattern already validated,
    // and an uncorrelated start is validated while iterating candidates in traverseUncorrelatedStart.
    // A correlated start (the leading node reuses an outer-bound variable) used to skip the label and
    // inline-property checks entirely and enforce only the WHERE predicate, so a comprehension and
    // the sibling exists(...) pattern predicate - which enforces all three on a bound start vertex
    // (issue #5095) - disagreed on the same pattern (issue #6374).
    if (hopIndex == 0 && knownStartVertex == null && !matchesStartNodePattern(startVertex, startNodePattern, currentResult, context))
      return;

    if (hopIndex == 0)
      resultList.startVertex = startVertex;

    // Add start vertex to path at first hop
    if (hopIndex == 0 && pathVariable != null)
      pathElements.add(startVertex);

    final RelationshipPattern relPattern = pathPattern.getRelationship(hopIndex);
    final NodePattern endNodePattern = pathPattern.getNode(hopIndex + 1);

    final List<String> relTypes = relPattern.getTypes();
    final String[] relTypeArray = relTypes != null && !relTypes.isEmpty() ? relTypes.toArray(new String[0]) : null;

    // An undirected hop walks the merged BOTH adjacency in a single pass (see adjacency()). Two
    // separate OUT and IN passes would emit each self-loop twice, because a self-loop is stored in
    // both lists of its vertex (issue #5456), and for a variable-length hop they would also miss
    // every path that changes direction mid-walk.
    final Direction direction = relPattern.getDirection();

    if (relPattern.isVariableLength() && GraphTraverser.isBoundRelationshipList(currentResult, relPattern.getVariable()))
      traverseBoundRelationshipList(context, hopIndex, currentResult, resultList, pathElements, usedEdges, startVertex,
          direction, relTypeArray, endNodePattern, relPattern);
    else if (relPattern.isVariableLength()) {
      final int minHops = relPattern.getEffectiveMinHops();
      final int maxHops = relPattern.getEffectiveMaxHops();

      // Zero-length path: start and end are the same vertex (only valid if matches end pattern). Its
      // relationship variable is the empty list, as in the MATCH spelling.
      if (minHops == 0
          && matchesEndPattern(startVertex, endNodePattern, currentResult,
              inlineWhereRow(endNodePattern, currentResult), relPattern, List.of(), context)) {
        final Result hopResult = buildHopResult(currentResult, endNodePattern, startVertex, relPattern, List.of());
        traversePattern(context, hopIndex + 1, hopResult, resultList, pathElements, usedEdges, startVertex);
      }

      if (maxHops >= 1)
        traverseVariableLength(context, hopIndex, currentResult, resultList, pathElements, usedEdges,
            startVertex, direction, relTypeArray, endNodePattern, relPattern, 0, minHops, maxHops, new ArrayList<>());
    } else
      traverseEdges(context, hopIndex, currentResult, resultList, pathElements, usedEdges,
          startVertex, direction, relTypeArray, endNodePattern, relPattern);

    // Remove start vertex from path when backtracking
    if (hopIndex == 0 && pathVariable != null && !pathElements.isEmpty())
      pathElements.removeLast();
  }

  /**
   * Iterates over candidate vertices when the start node of the pattern has no
   * outer-bound variable (issue #4106). Candidates are filtered by the start
   * node pattern's labels and inline properties.
   */
  private void traverseUncorrelatedStart(final CommandContext context,
      final Result currentResult, final Collected resultList, final List<Object> pathElements,
      final EdgeIdentityMultiset usedEdges, final NodePattern startNodePattern) {
    // The scan visits every vertex type the label constraint can be satisfied by, which for a disjunction
    // (y:A|B) means the types of both alternatives. Taking the first label as the iteration root left the
    // per-candidate filter below correct but never handed it a vertex carrying only a later alternative, and an
    // alternative naming a type nobody created emptied the whole comprehension (issue #6352). The candidate types
    // come from the rule the pattern anchor uses in MatchNodeStep, so a comprehension and the MATCH spelling of
    // the same pattern cannot drift apart again.
    // When the predicates pin a property of the start node to values of the outer row and an index answers it, only the
    // vertices it selects are walked, as the MATCH spelling seeks them (issue #13622). Every predicate is still checked on them
    final PatternStartSeek.Seek seek = startSeek != null ? startSeek.candidates(currentResult, context) : null;
    try {
      final Iterator<? extends Identifiable> candidates = seek != null ?
          seek.records() :
          Labels.iterateMatchingVertices(context.getDatabase(), startNodePattern.getLabels(), startNodePattern.isLabelDisjunction());
      walkCandidates(context, currentResult, resultList, pathElements, usedEdges, startNodePattern, candidates);
    } finally {
      if (seek != null)
        seek.close();
    }
  }

  private void walkCandidates(final CommandContext context, final Result currentResult,
      final Collected resultList, final List<Object> pathElements, final EdgeIdentityMultiset usedEdges,
      final NodePattern startNodePattern, final Iterator<? extends Identifiable> candidates) {
    // Row reused across every candidate vertex, for the same reason as the edge expansions below:
    // only the node variable changes per candidate, so the enclosing bindings are copied once.
    final ResultInternal whereEvalRow = inlineWhereRow(startNodePattern, currentResult);
    // The row each candidate is matched on, rebound per candidate (issue #12723)
    final String startVariable = startNodePattern.getVariable() != null && !startNodePattern.getVariable().isEmpty() ?
        startNodePattern.getVariable() :
        null;
    final VariableOverlayResult candidateResult = new VariableOverlayResult(currentResult, startVariable);

    while (candidates.hasNext()) {
      resultList.step();
      final Record record;
      try {
        final Identifiable identifiable = candidates.next();
        record = identifiable instanceof Record r ? r : identifiable.getRecord();
      } catch (final RecordNotFoundException e) {
        // An index entry whose record a concurrent commit deleted: not a candidate any more
        continue;
      }
      if (!(record instanceof Vertex candidate))
        continue;
      if (!matchesStartPattern(candidate, startNodePattern, currentResult, whereEvalRow, context))
        continue;

      candidateResult.bind(candidate);

      // Re-enter traversal with this candidate as the known start vertex. Passing it directly
      // (rather than re-resolving) also handles an anonymous uncorrelated start node, which has
      // no variable to bind and would otherwise re-trigger this iteration endlessly (issue #5007).
      traversePattern(context, 0, candidateResult, resultList, pathElements, usedEdges, candidate);
    }
  }

  /**
   * Returns true if a candidate vertex matches the start node pattern's inline properties and inline
   * {@code WHERE} predicate. The labels are not re-checked here: the candidates come from the types the label
   * constraint selects, so every one of them already carries the labels the pattern asks for (issue #6352).
   */
  private boolean matchesStartPattern(final Vertex vertex, final NodePattern startNodePattern, final Result bindings,
      final ResultInternal whereEvalRow, final CommandContext context) {
    if (!InlineProperties.matches(vertex, startNodePattern.getProperties(), bindings, context))
      return false;
    return matchesNodeWhereExpression(vertex, startNodePattern, whereEvalRow, context);
  }

  /**
   * Returns true if a <b>correlated</b> start vertex - the leading node of the pattern reusing a
   * variable already bound in the outer scope - satisfies the start node pattern's labels, inline
   * properties and inline {@code WHERE} predicate. Unlike {@link #matchesStartPattern}, the labels
   * are checked here: the vertex did not come from a label-filtered candidate scan, it is whatever
   * the outer scope already bound (issue #6374, mirroring {@code PatternPredicateExpression}'s
   * enforcement of the same rule for {@code exists(...)}, issue #5095).
   */
  private boolean matchesStartNodePattern(final Vertex vertex, final NodePattern startNodePattern, final Result bindings,
      final CommandContext context) {
    if (!Labels.matches(vertex, startNodePattern.getLabels(), startNodePattern.isLabelDisjunction()))
      return false;
    if (!InlineProperties.matches(vertex, startNodePattern.getProperties(), bindings, context))
      return false;
    return matchesNodeWhereExpression(vertex, startNodePattern, inlineWhereRow(startNodePattern, bindings), context);
  }

  private void traverseVariableLength(final CommandContext context, final int hopIndex,
      final Result currentResult, final Collected resultList,
      final List<Object> pathElements, final EdgeIdentityMultiset usedEdges,
      final Vertex currentVertex, final Direction direction,
      final String[] relTypeArray, final NodePattern endNodePattern,
      final RelationshipPattern relPattern,
      final int currentHop, final int minHops, final int maxHops, final List<Edge> walkedEdges) {
    if (currentHop >= maxHops)
      return;

    final Iterator<Edge> edges = adjacency(currentVertex, direction, relTypeArray, context);

    // Row reused across every candidate edge of this expansion: only the relationship variable
    // changes per edge, so the enclosing bindings are copied once. Stays null when the pattern
    // carries no inline WHERE, leaving the common path allocation-free.
    final ResultInternal whereEvalRow = relPattern.hasWhereExpression() ? copyBindings(currentResult) : null;
    // Same reuse for the end node's inline WHERE: only the node variable changes per candidate.
    final ResultInternal nodeWhereEvalRow = inlineWhereRow(endNodePattern, currentResult);

    while (edges.hasNext()) {
      resultList.step();
      final Edge edge = edges.next();
      // Inline relationship property filter, e.g. [p = (a)-[:VE*1..4 {w:1}]->(c) | ...] (issue #5139).
      // Every relationship in the path must satisfy the map, so skip non-matching edges before recursing.
      if (!matchesEdgeProperties(edge, relPattern, currentResult, context))
        continue;
      // Inline relationship WHERE predicate, e.g. [(a)-[r:E*1..2 WHERE r.tag = 'ok']->(b) | b]. As with
      // the property map, every relationship in the path must satisfy it.
      if (whereEvalRow != null && !matchesEdgeWhereExpression(edge, relPattern, whereEvalRow, context))
        continue;
      final RID edgeRid = edge.getIdentity();
      // Trail semantics: do not repeat an edge the pattern already walked, in this hop or an earlier one
      if (usedEdges.contains(edgeRid))
        continue;
      usedEdges.add(edgeRid);

      final Vertex nextVertex;
      try {
        nextVertex = otherEnd(edge, currentVertex, direction);
      } catch (final RecordNotFoundException e) {
        // Ghost edge: dangling segment pointer to a missing edge/target record. Undo the visit mark and skip.
        GhostEdgeReporter.reportSkipped(e);
        usedEdges.remove(edgeRid);
        continue;
      }
      final int nextHop = currentHop + 1;
      final boolean trackPath = pathVariable != null;
      if (trackPath) {
        pathElements.add(edge);
        pathElements.add(nextVertex);
      }
      walkedEdges.add(edge);

      if (nextHop >= minHops) {
        // The relationship variable of a variable-length hop is the list of relationships walked so far, as in the
        // MATCH spelling, never the last one alone
        final List<Edge> relationships = relPattern.getVariable() != null ? new ArrayList<>(walkedEdges) : null;
        if (matchesEndPattern(nextVertex, endNodePattern, currentResult, nodeWhereEvalRow, relPattern, relationships,
            context)) {
          final Result hopResult = buildHopResult(currentResult, endNodePattern, nextVertex, relPattern,
              relationshipsInWrittenOrder(relationships, hopIndex));
          traversePattern(context, hopIndex + 1, hopResult, resultList, pathElements, usedEdges, nextVertex);
        }
      }

      if (nextHop < maxHops)
        traverseVariableLength(context, hopIndex, currentResult, resultList, pathElements, usedEdges,
            nextVertex, direction, relTypeArray, endNodePattern, relPattern, nextHop, minHops, maxHops, walkedEdges);

      if (trackPath) {
        pathElements.removeLast();
        pathElements.removeLast();
      }
      walkedEdges.removeLast();
      usedEdges.remove(edgeRid);
    }
  }

  /**
   * A variable-length hop whose relationship variable an earlier clause bound to a list matches that list as its one
   * path, as the MATCH spelling does (issue #9828). The variable keeps the bound list, so the end node's inline
   * {@code WHERE} sees the list rather than one of its relationships.
   */
  private void traverseBoundRelationshipList(final CommandContext context, final int hopIndex,
      final Result currentResult, final Collected resultList, final List<Object> pathElements,
      final EdgeIdentityMultiset usedEdges, final Vertex startVertex, final Direction direction, final String[] relTypeArray,
      final NodePattern endNodePattern, final RelationshipPattern relPattern) {
    final VariableLengthPathTraverser traverser = new VariableLengthPathTraverser(direction, relTypeArray,
        InlineProperties.resolveAll(relPattern.getProperties(), currentResult, context), relPattern.getEffectiveMinHops(),
        relPattern.getEffectiveMaxHops(), true, false, pathPattern.getEffectivePathMode());
    traverser.withEdgePredicate(relPattern.buildInlineWherePredicate(currentResult, context));
    final TraversalPath path = traverser.matchBoundPath(startVertex, currentResult.getProperty(relPattern.getVariable()),
        false, relPattern.getVariable());
    if (path == null)
      return;

    final Vertex endVertex = path.getEndVertex();
    if (!matchesEndPattern(endVertex, endNodePattern, currentResult, inlineWhereRow(endNodePattern, currentResult),
        relPattern, null, context))
      return;

    final List<Edge> edges = path.getEdges();
    for (int i = 0; i < edges.size(); i++)
      if (usedEdges.contains(edges.get(i).getIdentity()))
        return;

    final boolean trackPath = pathVariable != null;
    final List<Vertex> vertices = path.getVertices();
    // A WALK list may name one edge twice: the multiset then holds it twice and the loop after the recursion releases both
    for (int i = 0; i < edges.size(); i++)
      usedEdges.add(edges.get(i).getIdentity());
    if (trackPath)
      for (int i = 0; i < edges.size(); i++) {
        pathElements.add(edges.get(i));
        pathElements.add(vertices.get(i + 1));
      }

    final Result hopResult = buildHopResult(currentResult, endNodePattern, endVertex, relPattern, null);
    traversePattern(context, hopIndex + 1, hopResult, resultList, pathElements, usedEdges, endVertex);

    if (trackPath)
      for (int i = 0; i < edges.size() * 2; i++)
        pathElements.removeLast();
    for (int i = 0; i < edges.size(); i++)
      usedEdges.remove(edges.get(i).getIdentity());
  }

  private boolean matchesEndPattern(final Vertex vertex, final NodePattern endNodePattern, final Result bindings,
      final ResultInternal whereEvalRow, final RelationshipPattern relPattern, final Object relationship, final CommandContext context) {
    if (!Labels.matches(vertex, endNodePattern.getLabels(), endNodePattern.isLabelDisjunction()))
      return false;
    if (!InlineProperties.matches(vertex, endNodePattern.getProperties(), bindings, context))
      return false;
    // Variable binding consistency: when the end variable is already bound, by the outer scope (issue #4111) or by an earlier
    // node of this pattern (issue #16169), the candidate target must equal that vertex.
    if (endNodePattern.getVariable() != null) {
      final Object bound = bindings.getProperty(endNodePattern.getVariable());
      if (bound instanceof Vertex boundVertex) {
        if (!boundVertex.getIdentity().equals(vertex.getIdentity()))
          return false;
      } else if (BoundNodeCheckStep.isUnmatchableNodeBinding(bindings, endNodePattern.getVariable(), bound))
        // An end variable in scope but bound to null (issue #11685) or to a value that is not a node, such as a link or a
        // string (issue #13534), matches no vertex
        return false;
    }
    // Inline WHERE predicate, e.g. the WHERE x.v = 2 in [(a)-[:E]->(x:A WHERE x.v = 2) | x] (issue #5480).
    // The predicate may also reference the relationship variable bound by this same hop, as in
    // (x:A WHERE x.v > r.w), so that binding is published before the predicate is evaluated: the edge of a
    // fixed-length hop, the list walked by a variable-length one. Null leaves the row's own binding in place.
    if (whereEvalRow != null && relationship != null) {
      final String relVariable = relPattern.getVariable();
      if (relVariable != null && !relVariable.isEmpty())
        whereEvalRow.setProperty(relVariable, relationship);
    }
    return matchesNodeWhereExpression(vertex, endNodePattern, whereEvalRow, context);
  }

  /**
   * Builds the row an inline node {@code WHERE} predicate is evaluated against: a private copy of
   * the bindings visible at that point, on which the node variable is later rebound per candidate.
   * Returns {@code null} when the pattern carries no predicate, leaving the common path
   * allocation-free. Callers hoist the call out of their candidate loop so a high-fan-out expansion
   * copies the bindings once rather than once per candidate.
   */
  private static ResultInternal inlineWhereRow(final NodePattern nodePattern, final Result bindings) {
    return nodePattern != null && nodePattern.hasWhereExpression() ? copyBindings(bindings) : null;
  }

  /**
   * Returns true if a vertex satisfies the node pattern's inline {@code WHERE} predicate, e.g. the
   * {@code WHERE x.v = 2} in {@code [(a)-[:E]->(x:A WHERE x.v = 2) | x]}. Mirrors the enforcement
   * done by the regular MATCH path, where the same predicate is hoisted into the clause WHERE, so
   * both spellings filter identically.
   *
   * @param whereEvalRow the row produced by {@link #inlineWhereRow(NodePattern, Result)} for this
   *                     pattern. The node variable is rebound on it for each candidate, so the
   *                     caller's own row is never mutated. Only read when the pattern actually
   *                     declares a predicate, so a {@code null} row is fine otherwise.
   */
  private boolean matchesNodeWhereExpression(final Vertex vertex, final NodePattern nodePattern,
      final ResultInternal whereEvalRow, final CommandContext context) {
    if (nodePattern == null || !nodePattern.hasWhereExpression())
      return true;

    final String variable = nodePattern.getVariable();
    if (variable != null && !variable.isEmpty())
      whereEvalRow.setProperty(variable, vertex);
    return nodePattern.getWhereExpression().evaluate(whereEvalRow, context);
  }

  /**
   * Returns true if an edge satisfies the relationship pattern's inline property map
   * (e.g. the {@code {w:1}} in {@code -[:VE {w:1}]->}). Mirrors the enforcement done by the
   * regular MATCH path (MatchRelationshipStep), so pattern comprehensions apply the same
   * required-property semantics (issue #5139).
   */
  private boolean matchesEdgeProperties(final Edge edge, final RelationshipPattern relPattern, final Result bindings,
      final CommandContext context) {
    return InlineProperties.matches(edge, relPattern.getProperties(), bindings, context);
  }

  /**
   * Returns true if an edge satisfies the relationship pattern's inline {@code WHERE} predicate
   * (e.g. the {@code WHERE r.tag = 'ok'} in {@code -[r:E WHERE r.tag = 'ok']->}). Mirrors the
   * enforcement done by the regular MATCH path (MatchRelationshipStep.matchesEdgeWhereExpression),
   * so pattern comprehensions apply the same predicate semantics.
   *
   * @param evalRow bindings visible to the predicate, pre-populated with the enclosing scope. The
   *                relationship variable is rebound on it for each candidate edge.
   */
  private boolean matchesEdgeWhereExpression(final Edge edge, final RelationshipPattern relPattern,
      final ResultInternal evalRow, final CommandContext context) {
    final String variable = relPattern.getVariable();
    if (variable != null && !variable.isEmpty())
      evalRow.setProperty(variable, edge);
    return relPattern.getWhereExpression().evaluate(evalRow, context);
  }

  private static ResultInternal copyBindings(final Result source) {
    final ResultInternal copy = new ResultInternal();
    if (source != null)
      for (final String prop : source.getPropertyNames())
        copy.setProperty(prop, source.getProperty(prop));
    return copy;
  }

  private static VariableOverlayResult buildHopResult(final Result currentResult, final NodePattern endNodePattern,
      final Vertex targetVertex, final RelationshipPattern relPattern, final Object relationship) {
    // The relationship variable is bound second, as the copy this replaces set it last (issue #12723); a null relationship
    // leaves the row's own binding in place
    return new VariableOverlayResult(currentResult, endNodePattern.getVariable(), relationship != null ? relPattern.getVariable() : null)
        .bind(targetVertex, relationship);
  }

  private void traverseEdges(final CommandContext context, final int hopIndex,
      final Result currentResult, final Collected resultList,
      final List<Object> pathElements, final EdgeIdentityMultiset usedEdges,
      final Vertex startVertex, final Direction direction,
      final String[] relTypeArray, final NodePattern endNodePattern,
      final RelationshipPattern relPattern) {
    // A relationship variable already bound, by an earlier clause or an earlier hop, is a reference to that relationship: the
    // hop takes that edge only, and none when the variable holds no edge, as the null of an OPTIONAL MATCH that found nothing
    // (issue #13930). The row holding the name is what makes it bound, as for the hop of a MATCH (issue #12621)
    final RID boundEdge;
    if (GraphTraverser.isBoundRelationshipList(currentResult, relPattern.getVariable())) {
      if (!(currentResult.getProperty(relPattern.getVariable()) instanceof Edge bound))
        return;
      boundEdge = bound.getIdentity();
    } else
      boundEdge = null;

    final Iterator<Edge> edges = adjacency(startVertex, direction, relTypeArray, context);

    // Row reused across every candidate edge of this expansion: only the relationship variable
    // changes per edge, so the enclosing bindings are copied once. Stays null when the pattern
    // carries no inline WHERE, leaving the common path allocation-free.
    final ResultInternal whereEvalRow = relPattern.hasWhereExpression() ? copyBindings(currentResult) : null;
    // Same reuse for the end node's inline WHERE: only the node variable changes per candidate.
    final ResultInternal nodeWhereEvalRow = inlineWhereRow(endNodePattern, currentResult);
    // The row each match continues on: the end node and relationship variables over the bindings so far, rebound per edge
    // instead of a copy of every binding per edge (issue #12723)
    final VariableOverlayResult hopResult = new VariableOverlayResult(currentResult, endNodePattern.getVariable(),
        relPattern.getVariable());

    while (edges.hasNext()) {
      resultList.step();
      final Edge edge = edges.next();
      if (boundEdge != null && !LightEdgeRID.isSameEdge(boundEdge, edge.getIdentity()))
        continue;
      // Relationship uniqueness: an edge an earlier hop of the pattern walked cannot be walked again
      if (usedEdges != null && usedEdges.contains(edge.getIdentity()))
        continue;
      // Inline relationship property filter, e.g. [(a)-[:VE {w:1}]->(x) | ...] (issue #5139).
      if (!matchesEdgeProperties(edge, relPattern, currentResult, context))
        continue;
      // Inline relationship WHERE predicate, e.g. [(a)-[r:E WHERE r.tag = 'ok']->(x) | ...].
      if (whereEvalRow != null && !matchesEdgeWhereExpression(edge, relPattern, whereEvalRow, context))
        continue;

      final Vertex targetVertex;
      try {
        if (!LinkedPatterns.canReach(context.getDatabase(), edge, startVertex, direction.toArcadeDirection(), endNodePattern.getLabels(),
            endNodePattern.isLabelDisjunction()))
          continue;
        targetVertex = otherEnd(edge, startVertex, direction);
      } catch (final RecordNotFoundException e) {
        GhostEdgeReporter.reportSkipped(e);
        continue;
      }

      if (!matchesEndPattern(targetVertex, endNodePattern, currentResult, nodeWhereEvalRow, relPattern, edge, context))
        continue;

      hopResult.bind(targetVertex, edge);

      // Add edge and target to path elements for path variable
      if (pathVariable != null) {
        pathElements.add(edge);
        pathElements.add(targetVertex);
      }

      // Continue to next hop or collect result. The matched target is the start of the next hop,
      // which is required when the next hop's start node is anonymous (issue #5007).
      if (usedEdges != null)
        usedEdges.add(edge.getIdentity());
      traversePattern(context, hopIndex + 1, hopResult, resultList, pathElements, usedEdges, targetVertex);
      if (usedEdges != null)
        usedEdges.remove(edge.getIdentity());

      // Remove edge and target from path when backtracking
      if (pathVariable != null) {
        pathElements.removeLast();
        pathElements.removeLast();
      }
    }
  }

  /**
   * Walks the adjacency of a vertex in the direction the pattern asks for. An undirected hop is a
   * single pass over the merged BOTH list, deduplicated so a self-loop - which is stored in both the
   * outgoing and the incoming list of its vertex - contributes one match per relationship rather than
   * two (issue #5456). The same rule is applied by the MATCH executors through {@link SelfLoops}. The incoming side of
   * an edge type declared unidirectional, which no vertex stores, is answered by the query's lookup (issue #8625).
   */
  private static Iterator<Edge> adjacency(final Vertex vertex, final Direction direction, final String[] relTypeArray,
      final CommandContext context) {
    // The incoming side of a unidirectional edge type comes from the query's lookup (issue #8625)
    final Iterator<Edge> edges = IncomingEdgeLookup.getEdges(context, vertex, direction.toArcadeDirection(), relTypeArray);
    return direction == Direction.BOTH ? SelfLoops.deduplicatingEdges(edges) : edges;
  }

  /**
   * Returns the endpoint of the edge the traversal moves to. For an undirected hop that is whichever
   * end is not the vertex we came from, so a walk can change direction between hops; for a self-loop
   * both ends are the same vertex.
   */
  private static Vertex otherEnd(final Edge edge, final Vertex from, final Direction direction) {
    if (direction == Direction.OUT)
      return edge.getInVertex();
    if (direction == Direction.IN)
      return edge.getOutVertex();
    return edge.getOut().equals(from.getIdentity()) ? edge.getInVertex() : edge.getOutVertex();
  }

  private Vertex resolveVertex(final NodePattern nodePattern, final Result result) {
    if (nodePattern == null)
      return null;
    final String variable = nodePattern.getVariable();
    if (variable == null || variable.isEmpty())
      return null;
    final Object obj = result.getProperty(variable);
    if (obj instanceof Vertex)
      return (Vertex) obj;
    return null;
  }

  /**
   * Whether the node variable is in scope bound to something no vertex is: null (an OPTIONAL MATCH miss, issue #11685) or a value
   * that is not a node, such as a link or a string a WITH projected (issue #13534). Such a node matches nothing.
   */
  private static boolean isBoundToNonNode(final NodePattern nodePattern, final Result result) {
    final String variable = nodePattern.getVariable();
    if (variable == null || variable.isEmpty())
      return false;
    return BoundNodeCheckStep.isUnmatchableNodeBinding(result, variable, result.getProperty(variable));
  }

  @Override
  public boolean isAggregation() {
    return false;
  }

  @Override
  public boolean containsAggregation() {
    if (whereExpression != null && whereExpression.containsAggregation())
      return true;
    return mapExpression.containsAggregation();
  }

  @Override
  public String getText() {
    return text;
  }

  /**
   * The optional path variable of {@code [p = (a)-->(b) | ...]}, or {@code null}. It is bound inside the comprehension only.
   */
  public String getPathVariable() {
    return pathVariable;
  }

  /**
   * The pattern matched by the comprehension. Exposed, with the two expressions below, so
   * {@code CypherExpressionWalker} can reach what this expression nests: without them a function call inside a
   * pattern comprehension is invisible to every check that runs through the walker (issue #5602).
   */
  public PathPattern getPathPattern() {
    return pathPattern;
  }

  /**
   * The optional filter after {@code WHERE}, or {@code null}.
   */
  public Expression getWhereExpression() {
    return whereExpression;
  }

  /**
   * The projection after {@code |}, which every pattern comprehension has.
   */
  public Expression getMapExpression() {
    return mapExpression;
  }
}
