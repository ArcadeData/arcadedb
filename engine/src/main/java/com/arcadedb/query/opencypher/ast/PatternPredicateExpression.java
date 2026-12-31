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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.LinkedVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.LinkedPatterns;
import com.arcadedb.query.opencypher.executor.steps.BoundNodeCheckStep;
import com.arcadedb.query.opencypher.parser.CypherASTBuilder;
import com.arcadedb.query.opencypher.traversal.GraphTraverser;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.opencypher.traversal.VariableLengthPathTraverser;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.security.SecurityHelper;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

/**
 * Represents a pattern predicate expression in a WHERE clause.
 * Pattern predicates test whether a pattern exists in the graph.
 * <p>
 * Examples:
 * - WHERE (n)-[:KNOWS]->() - checks if n has any KNOWS relationship
 * - WHERE (a)-[:KNOWS]->(b) - checks if a KNOWS b
 * - WHERE (n)-[:KNOWS|LIKES]->() - checks if n has KNOWS or LIKES relationship
 * - WHERE NOT (n)-[:KNOWS]->() - checks if n has no KNOWS relationships
 */
public class PatternPredicateExpression implements BooleanExpression {
  // Entries of an edge list walked between two checks of the statement's deadline and termination, one less than a power of two
  private static final long GUARD_INTERVAL_MASK = 1023L;
  // The inline WHERE true of a relationship, as the parser builds it
  private static final BooleanExpression ACCEPTS_EVERY_RELATIONSHIP =
      new BooleanCoercionExpression(new LiteralExpression(Boolean.TRUE, "true"));

  private final PathPattern pathPattern;
  private final boolean isNegated;
  private final String patternText;
  // THE PATTERN NEVER CHANGES, SO WHETHER IT IS A PARENTHESIZED VARIABLE IS DECIDED ONCE
  private final boolean parenthesizedVariable;
  // A one-hop pattern the edge list of the bound vertex answers without loading an edge (issue #11891)
  private final OneHopPattern oneHop;
  // THE NAMED NODE AND RELATIONSHIP VARIABLES OF THE PATTERN, DECIDED ONCE (issues #13124, #13534)
  private final String[] namedNodeVariables;
  private final String[] namedRelationshipVariables;
  // The body of the EXISTS { MATCH <pattern> } the predicate stands for when the edge walk cannot answer it, built once on first
  // use (issue #14169)
  private volatile CypherStatement existsBody;
  // What the permission check of the types answered is kept under, for the rows of one execution only: the next may be another user's
  private final String readableTypesKey;

  /**
   * The user may read the types of the pattern, asked while the schema had this many types: one a statement adds is asked too.
   *
   * @param walkRelationships whether the relationships each row matches are still to be asked
   */
  private record ReadableTypes(int types, boolean walkRelationships) {
  }

  public PatternPredicateExpression(final PathPattern pathPattern, final boolean isNegated) {
    this(pathPattern, isNegated, null);
  }

  public PatternPredicateExpression(final PathPattern pathPattern, final boolean isNegated, final String patternText) {
    this.pathPattern = pathPattern;
    this.isNegated = isNegated;
    this.patternText = patternText;
    this.readableTypesKey = "patternPredicate.readableTypes " + patternText;
    this.parenthesizedVariable = computeParenthesizedVariable(pathPattern);
    this.oneHop = OneHopPattern.of(pathPattern);
    this.namedNodeVariables = namedNodeVariablesOf(pathPattern);
    this.namedRelationshipVariables = namedRelationshipVariablesOf(pathPattern);
  }

  @Override
  public Object evaluateTernary(final Result result, final CommandContext context) {
    if (parenthesizedVariable) {
      final Boolean value = evaluateParenthesizedVariable(result);
      if (value == null)
        return null;
      return isNegated ? !value : value;
    }
    return evaluate(result, context);
  }

  @Override
  public boolean evaluate(final Result result, final CommandContext context) {
    if (parenthesizedVariable)
      return Boolean.TRUE.equals(evaluateTernary(result, context));

    // Pattern predicates check if a pattern exists
    // For example: WHERE (n)-[:KNOWS]->() checks if n has any KNOWS relationship

    final boolean patternExists = evaluatePattern(result, context);
    return isNegated ? !patternExists : patternExists;
  }

  /**
   * {@code (name)} with no relationship cannot be told apart from a parenthesized variable by the grammar: whether
   * {@code name} is a graph entity (not a predicate) or a value (a parenthesized expression) is known only from what
   * the row binds it to (issue #9542). The semantic validator already refused the cases it can prove are entities.
   */
  private static boolean computeParenthesizedVariable(final PathPattern pathPattern) {
    if (pathPattern == null || !pathPattern.isSingleNode())
      return false;
    // (n:Label) and (n {prop: 1}) say something about a node: they are patterns, never a parenthesized variable
    final NodePattern node = pathPattern.getFirstNode();
    return node.getVariable() != null && !node.hasLabels() && !node.hasProperties();
  }

  private static String[] namedNodeVariablesOf(final PathPattern pathPattern) {
    if (pathPattern == null)
      return new String[0];
    final List<String> names = new ArrayList<>();
    for (int i = 0; i < pathPattern.getNodeCount(); i++)
      addNamed(names, pathPattern.getNode(i).getVariable());
    return names.toArray(new String[0]);
  }

  private static String[] namedRelationshipVariablesOf(final PathPattern pathPattern) {
    if (pathPattern == null)
      return new String[0];
    final List<String> names = new ArrayList<>();
    for (int i = 0; i < pathPattern.getRelationshipCount(); i++)
      addNamed(names, pathPattern.getRelationship(i).getVariable());
    return names.toArray(new String[0]);
  }

  private static void addNamed(final List<String> names, final String variable) {
    if (variable != null && !variable.isEmpty())
      names.add(variable);
  }

  /**
   * Whether the pattern names a node or relationship variable the row carries with a null value, which is what an earlier
   * OPTIONAL MATCH that matched nothing leaves, or a node variable the row carries with a value that is not a node, such as a
   * link or a string a WITH projected. A null node, or a value that is no node, is the end of no relationship, so no path can
   * hold the pattern: it is false, and {@code NOT} of it true (issues #13124, #13534), as a {@code MATCH} of the same pattern
   * finds nothing. A variable the row does not carry at all is unbound and stands for any node, as an anonymous one does.
   */
  private boolean namesUnmatchableBoundVariable(final Result result) {
    if (result == null)
      return false;
    for (final String variable : namedNodeVariables)
      if (BoundNodeCheckStep.isUnmatchableNodeBinding(result, variable, result.getProperty(variable)))
        return true;
    for (final String variable : namedRelationshipVariables)
      if (result.getProperty(variable) == null && result.hasProperty(variable))
        return true;
    return false;
  }

  private boolean bindsARelationshipVariable(final Result result) {
    if (result == null)
      return false;
    for (final String variable : namedRelationshipVariables)
      if (result.hasProperty(variable))
        return true;
    return false;
  }

  /**
   * Whether the row binds the relationship variable of a one-hop, fixed-length pattern. The row holding the name is what makes
   * it bound, as for the hop of a MATCH.
   */
  private boolean bindsTheRelationshipOfTheHop(final Result result) {
    final RelationshipPattern relationship = pathPattern.getRelationship(0);
    return !relationship.isVariableLength() && GraphTraverser.isBoundRelationshipList(result, relationship.getVariable());
  }

  private Boolean evaluateParenthesizedVariable(final Result result) {
    final String variable = pathPattern.getFirstNode().getVariable();
    final Object value = result.getProperty(variable);
    if (value == null)
      return null;
    if (value instanceof Boolean bool)
      return bool;
    throw new CommandExecutionException(
        "InvalidArgumentType: Expected Boolean but '" + variable + "' is " + value.getClass().getSimpleName());
  }

  private boolean evaluatePattern(final Result result, final CommandContext context) {
    // For now, we support simple relationship existence checks
    // Pattern: (startNode)-[relationship]->(endNode)

    if (pathPattern == null || pathPattern.getRelationshipCount() == 0) {
      // No relationships in pattern - this shouldn't happen
      return false;
    }

    if (namesUnmatchableBoundVariable(result))
      return false;

    // The edge walk below loads the relationship records, so the user's permission to read them is still asked
    final long found = oneHop.count(result, context, OneHopPattern.Question.PREDICATE);
    if (found != OneHopPattern.NOT_ANSWERED)
      return found > 0;

    // Multi-hop patterns or patterns whose start node does not bind to a row
    // variable are not handled by the in-memory single-edge fast path. Delegate
    // to the EXISTS subquery infrastructure so that the WHERE-pattern semantics
    // mirror EXISTS { MATCH <pattern> } (Cypher spec).
    // A relationship variable the row binds to an edge is that edge and no other: the edge walk below compares no edge with the
    // binding, so the pattern runs as the EXISTS { } it stands for, whose hop takes the bound edge only (issue #13930). A
    // variable-length hop matches its bound list in evaluateVLPPattern
    if (pathPattern.getRelationshipCount() > 1 || isUncorrelatedStart(result) || bindsTheRelationshipOfTheHop(result))
      return evaluateAsSubquery(result, context);

    // Get the start node
    final NodePattern startNodePattern = pathPattern.getNode(0);
    final Vertex startVertex = getVertexFromPattern(startNodePattern, result);

    if (startVertex == null) {
      // Start node not bound in result - delegate to EXISTS subquery (handles
      // un-named or out-of-scope start nodes).
      return evaluateAsSubquery(result, context);
    }

    // Enforce any label conjunction and inline property constraints declared on the
    // (already-bound) start node, e.g. exists((n:A:B)-->(:Node)). These constraints
    // must hold on the bound variable itself, not only on the traversal target (issue #5095).
    if (!matchesNodePattern(startVertex, startNodePattern, result, context))
      return false;

    // Get the relationship pattern
    final RelationshipPattern relPattern = pathPattern.getRelationship(0);

    // A GQL quantified path pattern (issue #4531) repeats a whole sub-pattern; this predicate evaluator
    // only knows how to probe a single hop and would answer as if the group were one untyped
    // variable-length relationship. Unreachable through today's grammar - the pattern-predicate position
    // parses as pathPatternNonEmpty, which admits no parenthesizedPath, so the group is refused earlier -
    // and kept so that widening that rule cannot silently turn the rejection into a wrong boolean. The
    // EXISTS { MATCH ... } spelling plans a real execution plan and supports the group.
    if (relPattern instanceof QuantifiedPathPattern)
      throw new CommandExecutionException(
          "FeatureNotImplemented: a quantified path pattern is not supported inside an inline pattern predicate; "
              + "use EXISTS { MATCH ... } instead (issue #4531)");

    // Handle variable-length patterns (e.g., -[:REL*2]-, -[:REL*]-)
    if (relPattern.isVariableLength())
      return evaluateVLPPattern(startVertex, relPattern, result, context);

    final List<String> relationshipTypesList = relPattern.getTypes();
    final String[] relationshipTypes = relationshipTypesList != null && !relationshipTypesList.isEmpty()
        ? relationshipTypesList.toArray(new String[0])
        : null;
    final Direction direction = relPattern.getDirection();
    final boolean isOutgoing = direction == Direction.OUT || direction == Direction.BOTH;
    final boolean isIncoming = direction == Direction.IN || direction == Direction.BOTH;

    // Get the end node pattern (if specified)
    final NodePattern endNodePattern = pathPattern.getNode(1);
    final Vertex endVertex = getVertexFromPattern(endNodePattern, result);

    // Check if the pattern exists
    if (endVertex != null) {
      // We have a specific end node - check if relationship exists between them
      // Also verify target labels and inline properties if specified (e.g., (a)-[:T]->(b:Label {k:v}))
      if (!matchesNodePattern(endVertex, endNodePattern, result, context))
        return false;
      return checkRelationshipExists(startVertex, endVertex, relPattern, relationshipTypes, isOutgoing, isIncoming, result, context);
    } else {
      // No specific end node - check if any relationship of the specified type exists
      // Also filter by target node labels and inline properties if specified
      return checkAnyRelationshipExists(startVertex, relPattern, relationshipTypes, endNodePattern, isOutgoing, isIncoming, result, context);
    }
  }

  /**
   * Evaluates a variable-length pattern predicate using the VLP traverser.
   * Handles patterns like (n)-[:REL*2]-() or (n)-[:REL*]-(m).
   */
  private boolean evaluateVLPPattern(final Vertex startVertex, final RelationshipPattern relPattern, final Result result,
      final CommandContext context) {
    final List<String> typesList = relPattern.getTypes();
    final String[] types = typesList != null && !typesList.isEmpty() ? typesList.toArray(new String[0]) : null;

    // The pattern's own path mode (TRAIL unless written otherwise), as MATCH and EXISTS { } use: the legacy
    // constructor meant ACYCLIC, which refused every cycle back to the start, so WHERE (a)-[*]->(a) was false where
    // the MATCH spelling of the same pattern found the cycle. Depth-first, like MATCH, keeps memory bounded by the
    // path length rather than by a whole frontier (#6097).
    // Inline property map, e.g. the {tag:'ok'} in (a)-[:E*1..2 {tag:'ok'}]->(b): every traversed
    // relationship must carry it, as in the MATCH and EXISTS { } spellings. Handing the traverser no map
    // at all dropped the constraint and made the predicate true for any path of the right shape.
    final VariableLengthPathTraverser traverser = new VariableLengthPathTraverser(
        relPattern.getDirection(), types, InlineProperties.resolveAll(relPattern.getProperties(), result, context),
        relPattern.getEffectiveMinHops(), relPattern.getEffectiveMaxHops(),
        true, false, pathPattern.getEffectivePathMode());
    // Inline WHERE, e.g. EXISTS { (a)-[r:E*1..2 WHERE r.tag = 'ok']->(x) }: every traversed
    // relationship must satisfy it, as in the MATCH spelling.
    traverser.withEdgePredicate(relPattern.buildInlineWherePredicate(result, context));
    traverser.withContext(context);

    // Get the end node (if bound)
    final NodePattern endNodePattern = pathPattern.getNode(1);
    final Vertex endVertex = getVertexFromPattern(endNodePattern, result);

    // A relationship list an earlier clause bound to this variable is the only path the predicate may take, as in
    // the MATCH spelling (issue #9828)
    final String relVariable = relPattern.getVariable();
    final Iterator<TraversalPath> paths;
    if (GraphTraverser.isBoundRelationshipList(result, relVariable)) {
      final TraversalPath bound = traverser.matchBoundPath(startVertex, result.getProperty(relVariable), false, relVariable);
      paths = bound != null ? List.of(bound).iterator() : Collections.emptyIterator();
    } else
      paths = traverser.traversePaths(startVertex);
    while (paths.hasNext()) {
      final TraversalPath path = paths.next();
      // A zero-length path is emitted only when the pattern asks for it (*0..), and then it is a match like any other
      final Vertex target = path.getEndVertex();
      if (endVertex != null) {
        if (target.getIdentity().equals(endVertex.getIdentity()) && matchesNodePattern(target, endNodePattern, result, context))
          return true;
      } else {
        if (matchesNodePattern(target, endNodePattern, result, context))
          return true;
      }
    }
    return false;
  }

  /**
   * Get a vertex from the result based on the node pattern.
   */
  private Vertex getVertexFromPattern(final NodePattern nodePattern, final Result result) {
    if (nodePattern == null) {
      return null;
    }

    final String variable = nodePattern.getVariable();
    if (variable == null || variable.isEmpty()) {
      // Anonymous node
      return null;
    }

    final Object obj = result.getProperty(variable);
    if (obj instanceof Vertex) {
      return (Vertex) obj;
    }

    return null;
  }

  /**
   * Whether the vertex's edge segment holds {@code other} on the given side, for any of the types (every type when none is
   * given), answered from the segment without loading an edge record. A type that does not exist holds no edge.
   */
  private static boolean isConnectedTo(final Vertex vertex, final Vertex other, final Vertex.DIRECTION direction,
      final String[] relationshipTypes) {
    if (relationshipTypes == null || relationshipTypes.length == 0)
      return vertex.isConnectedTo(other, direction);
    final Schema schema = vertex.getDatabase().getSchema();
    for (final String type : relationshipTypes)
      if ((vertex instanceof LinkedVertex || schema.existsType(type)) && vertex.isConnectedTo(other, direction, type))
        return true;
    return false;
  }

  /**
   * Asks the statement's deadline and termination once per 1,024 entries of an edge list walked inside one row. The guard is made
   * only by a walk long enough to need it, so a short one allocates nothing.
   *
   * @param walked the entries walked so far, this one included
   * @param guard  the guard an earlier call returned, or null
   *
   * @return the guard to hand to the next call
   */
  private static WorkGuard checkWalk(final long walked, final WorkGuard guard, final CommandContext context) {
    if ((walked & GUARD_INTERVAL_MASK) != 0)
      return guard;
    final WorkGuard checked = guard != null ? guard : WorkGuard.forCommandDeadline(context);
    checked.check();
    return checked;
  }

  /**
   * Check if a relationship exists between two specific vertices.
   */
  private boolean checkRelationshipExists(
      final Vertex startVertex,
      final Vertex endVertex,
      final RelationshipPattern relPattern,
      final String[] relationshipTypes,
      final boolean isOutgoing,
      final boolean isIncoming,
      final Result row,
      final CommandContext context
  ) {
    // Check outgoing edges: startVertex -> endVertex
    // A relationship with no property map and no inline WHERE is decided by the edge segment alone: the neighbour RID sits
    // beside the edge RID, so no edge record is loaded to compare its endpoint (issue #9203)
    final boolean segmentOnly = relPattern == null
        || (!relPattern.hasProperties() && !relPattern.hasWhereExpression());
    long walked = 0;
    WorkGuard guard = null;

    if (isOutgoing && segmentOnly) {
      if (isConnectedTo(startVertex, endVertex, Vertex.DIRECTION.OUT, relationshipTypes))
        return true;
    } else if (isOutgoing) {
      final Iterator<Edge> outEdges;
      if (relationshipTypes != null && relationshipTypes.length > 0) {
        outEdges = startVertex.getEdges(Vertex.DIRECTION.OUT, relationshipTypes).iterator();
      } else {
        outEdges = startVertex.getEdges(Vertex.DIRECTION.OUT).iterator();
      }

      while (outEdges.hasNext()) {
        guard = checkWalk(++walked, guard, context);
        final Edge edge = outEdges.next();
        try {
          if (edge.getIn().equals(endVertex) && matchesRelationship(edge, relPattern, row, context))
            return true;
        } catch (final RecordNotFoundException e) {
          // Ghost edge: segment pointer exists but the backing edge record is gone (e.g. an HA
          // resync/rolled-back transaction left a dangling pointer). Skip it - it cannot satisfy the pattern.
          GhostEdgeReporter.reportSkipped(e);
        }
      }
    }

    // Check incoming edges: startVertex <- endVertex
    if (isIncoming) {
      // An edge type declared unidirectional stores no incoming side: both ends are bound, so look for the edge from
      // the end that stores it (issue #8625)
      if (IncomingEdgeLookup.isIncomingSideMissing(startVertex.getDatabase().getSchema(), Vertex.DIRECTION.IN,
          relationshipTypes)) {
        final Iterator<Edge> outEdges = startVertex instanceof VertexInternal internal ?
            IncomingEdgeLookup.getEdgesConnectedTo(internal, Vertex.DIRECTION.IN, endVertex.getIdentity(), relationshipTypes) :
            endVertex.getEdges(Vertex.DIRECTION.OUT, relationshipTypes).iterator();
        while (outEdges.hasNext()) {
          guard = checkWalk(++walked, guard, context);
          final Edge edge = outEdges.next();
          try {
            if (edge.getIn().equals(startVertex.getIdentity()) && matchesRelationship(edge, relPattern, row, context))
              return true;
          } catch (final RecordNotFoundException e) {
            GhostEdgeReporter.reportSkipped(e);
          }
        }
        return false;
      }

      if (segmentOnly)
        return isConnectedTo(startVertex, endVertex, Vertex.DIRECTION.IN, relationshipTypes);

      final Iterator<Edge> inEdges;
      if (relationshipTypes != null && relationshipTypes.length > 0) {
        inEdges = startVertex.getEdges(Vertex.DIRECTION.IN, relationshipTypes).iterator();
      } else {
        inEdges = startVertex.getEdges(Vertex.DIRECTION.IN).iterator();
      }

      while (inEdges.hasNext()) {
        guard = checkWalk(++walked, guard, context);
        final Edge edge = inEdges.next();
        try {
          if (edge.getOut().equals(endVertex) && matchesRelationship(edge, relPattern, row, context))
            return true;
        } catch (final RecordNotFoundException e) {
          GhostEdgeReporter.reportSkipped(e);
        }
      }
    }

    return false;
  }

  /**
   * Check if any relationship of the specified type exists from the start vertex.
   * Also filters by the target node pattern (labels and inline properties) if specified.
   */
  private boolean checkAnyRelationshipExists(
      final Vertex startVertex,
      final RelationshipPattern relPattern,
      final String[] relationshipTypes,
      final NodePattern endNodePattern,
      final boolean isOutgoing,
      final boolean isIncoming,
      final Result row,
      final CommandContext context
  ) {
    long walked = 0;
    WorkGuard guard = null;
    // Check outgoing edges
    if (isOutgoing) {
      final Iterator<Edge> outEdges;
      if (relationshipTypes != null && relationshipTypes.length > 0) {
        outEdges = startVertex.getEdges(Vertex.DIRECTION.OUT, relationshipTypes).iterator();
      } else {
        outEdges = startVertex.getEdges(Vertex.DIRECTION.OUT).iterator();
      }

      while (outEdges.hasNext()) {
        guard = checkWalk(++walked, guard, context);
        final Edge edge = outEdges.next();
        try {
          if (matchesRelationship(edge, relPattern, row, context) && canReach(edge, startVertex, Vertex.DIRECTION.OUT, endNodePattern, context)
              && matchesNodePattern(edge.getInVertex(), endNodePattern, row, context))
            return true;
        } catch (final RecordNotFoundException e) {
          // Ghost edge: segment pointer exists but the backing edge/target record is gone. Skip it.
          GhostEdgeReporter.reportSkipped(e);
        }
      }
    }

    // Check incoming edges, the ones of a unidirectional type included (issue #8625)
    if (isIncoming) {
      final Iterator<Edge> inEdges = IncomingEdgeLookup.getEdges(context, startVertex, Vertex.DIRECTION.IN,
          relationshipTypes != null && relationshipTypes.length > 0 ? relationshipTypes : null);

      while (inEdges.hasNext()) {
        guard = checkWalk(++walked, guard, context);
        final Edge edge = inEdges.next();
        try {
          if (matchesRelationship(edge, relPattern, row, context) && canReach(edge, startVertex, Vertex.DIRECTION.IN, endNodePattern, context)
              && matchesNodePattern(edge.getOutVertex(), endNodePattern, row, context))
            return true;
        } catch (final RecordNotFoundException e) {
          GhostEdgeReporter.reportSkipped(e);
        }
      }
    }

    return false;
  }

  private static boolean canReach(final Edge edge, final Vertex from, final Vertex.DIRECTION direction, final NodePattern nodePattern,
      final CommandContext context) {
    return nodePattern == null || LinkedPatterns.canReach(context.getDatabase(), edge, from, direction, nodePattern.getLabels(),
        nodePattern.isLabelDisjunction());
  }

  /**
   * Check if a vertex matches the target node pattern: both its labels and its inline properties.
   * A null or empty pattern component matches anything.
   */
  private boolean matchesNodePattern(final Vertex vertex, final NodePattern nodePattern, final Result row,
      final CommandContext context) {
    if (nodePattern == null)
      return true;
    if (!matchesTargetLabels(vertex, nodePattern))
      return false;
    if (!matchesTargetProperties(vertex, nodePattern, row, context))
      return false;
    return matchesInlineWhere(nodePattern.getWhereExpression(), nodePattern.getVariable(), vertex, row, context);
  }

  /**
   * Checks a vertex against a node pattern's labels, with the meaning the pattern gave them: a disjunction
   * {@code (n:A|B)} accepts any of them, a conjunction {@code (n:A:B)} requires all (issue #6338). This used to AND
   * unconditionally, so {@code exists((a)-->(:A|B))} answered false for a vertex that carries one of the two - the
   * block form {@code EXISTS { }} takes the subquery path and always answered it correctly, which is what made the
   * disagreement hard to see.
   */
  private boolean matchesTargetLabels(final Vertex vertex, final NodePattern nodePattern) {
    return Labels.matches(vertex, nodePattern.getLabels(), nodePattern.isLabelDisjunction());
  }

  /**
   * Check if a vertex matches the inline property constraints on a node pattern, e.g. {name: 'Germany'}.
   * If no property constraints are specified, returns true.
   */
  private boolean matchesTargetProperties(final Vertex vertex, final NodePattern nodePattern, final Result row,
      final CommandContext context) {
    if (nodePattern == null || !nodePattern.hasProperties())
      return true;

    return InlineProperties.matches(vertex, nodePattern.getProperties(), row, context);
  }

  /**
   * Check if an edge satisfies every constraint declared on a relationship pattern: the inline
   * property map {@code -[:R {w: 1}]->} and the inline predicate {@code -[r:R WHERE r.w = 1]->}.
   */
  private boolean matchesRelationship(final Edge edge, final RelationshipPattern relPattern, final Result row,
      final CommandContext context) {
    if (!matchesRelationshipProperties(edge, relPattern, row, context))
      return false;
    if (relPattern == null || !relPattern.hasWhereExpression())
      return true;
    return matchesInlineWhere(relPattern.getWhereExpression(), relPattern.getVariable(), edge, row, context);
  }

  /**
   * Evaluates an inline {@code WHERE} predicate declared inside a node or relationship pattern
   * against the record the pattern just bound. The outer row is copied into the evaluation scope so
   * that the predicate can also reference variables bound before the pattern predicate, e.g.
   * {@code MATCH (a) WHERE exists((a)-[r:R WHERE r.w > a.threshold]->())} (issue #5464).
   */
  private boolean matchesInlineWhere(final BooleanExpression where, final String variable, final Document record,
      final Result row, final CommandContext context) {
    if (where == null)
      return true;

    final ResultInternal scope = new ResultInternal();
    if (row != null)
      for (final String property : row.getPropertyNames())
        scope.setProperty(property, row.getProperty(property));
    if (variable != null && !variable.isEmpty())
      scope.setProperty(variable, record);

    return where.evaluate(scope, context);
  }

  /**
   * Check if an edge matches the inline relationship property constraints on a relationship pattern,
   * e.g. {@code -[:R {w: 999}]->}. If no property constraints are specified, returns true.
   * Enforces the {@code {k: v}} filter inside {@code exists()} patterns (issue #5109).
   */
  private boolean matchesRelationshipProperties(final Edge edge, final RelationshipPattern relPattern, final Result row,
      final CommandContext context) {
    if (relPattern == null || !relPattern.hasProperties())
      return true;

    // A bare parameter map, -[:R $props]->, never reaches here: the parser refuses it in a pattern expression (issue #15548)
    return InlineProperties.matches(edge, relPattern.getProperties(), row, context);
  }

  /**
   * Returns true if the pattern's start node does not refer to a variable bound in the
   * current row (i.e. the predicate is uncorrelated to the outer row's vertex bindings).
   */
  private boolean isUncorrelatedStart(final Result result) {
    final NodePattern startNodePattern = pathPattern.getNode(0);
    if (startNodePattern == null)
      return true;
    final String variable = startNodePattern.getVariable();
    if (variable == null || variable.isEmpty())
      return true;
    if (result == null)
      return true;
    final Object value = result.getProperty(variable);
    return !(value instanceof Vertex);
  }

  /**
   * Asks the current user's permission to read what a walk from the first node of the pattern reads, when only a later node is
   * bound: the vertex types the first node can be of, the relationship types the pattern names, and for one that names none the
   * relationships it would match. The plan starts from the bound node and reads neither the first node nor the relationship (issue
   * #15730), so left to itself it would tell a user who may not read a type whether a vertex has a neighbour or a relationship of
   * that type (issue #11891). Asked for a pattern with an inline {@code WHERE} too: the body runs from the row (issue #13967), so
   * no plan of it scans the first node's types. Labels only the row decides can name any type, so every type is asked for them.
   */
  private void checkScanOfTheFirstNodeReadable(final Result result, final CommandContext context) {
    if (result == null || !isUncorrelatedStart(result) || !bindsANode(result))
      return;
    final NodePattern first = pathPattern.getNode(0);
    final DatabaseInternal database = context.getDatabase();
    if (SecurityHelper.currentUser(database) == null)
      return;

    final Schema schema = database.getSchema();
    final int types = schema.getTypes().size();
    ReadableTypes readable = (ReadableTypes) context.getCachedValue(readableTypesKey);
    if (readable == null || readable.types != types) {
      readable = new ReadableTypes(types, checkTypesReadable(database, first));
      context.setCachedValue(readableTypesKey, readable);
    }
    if (readable.walkRelationships)
      checkUntypedRelationshipsReadable(result, context, database);
  }

  /**
   * Asks the permissions that do not depend on the row, and answers whether the relationships of each row are left to ask: the
   * pattern names no type for one, and some relationship type is not readable.
   */
  private boolean checkTypesReadable(final DatabaseInternal database, final NodePattern first) {
    final Schema schema = database.getSchema();
    for (final DocumentType type : schema.getTypes())
      if (type instanceof VertexType && (namesNoLabel(first) || Labels.matches(type, first.getLabels(), first.isLabelDisjunction())))
        checkReadable(database, type);

    boolean untyped = false;
    for (int i = 0; i < pathPattern.getRelationshipCount(); i++) {
      final RelationshipPattern relationship = pathPattern.getRelationship(i);
      untyped |= !relationship.hasTypes();
      for (final String type : relationship.getTypes())
        SecurityHelper.checkReadOnTypeAndSubTypes(database, schema.getTypeOrNull(type));
    }
    return untyped && !readsEveryEdgeType(database);
  }

  private static boolean readsEveryEdgeType(final DatabaseInternal database) {
    for (final DocumentType type : database.getSchema().getTypes())
      if (type instanceof EdgeType)
        for (final int bucketId : type.getBucketIds(false))
          if (!SecurityHelper.canAccessFile(database, bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD))
            return false;
    return true;
  }

  /**
   * The relationships of one hop are read off the edge list of the bound vertex, and each that leads to a first node the pattern
   * accepts is asked of its bucket. A longer or variable-length pattern, or one over a type whose incoming side is not stored, is
   * asked every relationship type.
   */
  private void checkUntypedRelationshipsReadable(final Result result, final CommandContext context, final DatabaseInternal database) {
    final Schema schema = database.getSchema();
    final RelationshipPattern relationship = pathPattern.getRelationship(0);
    final Vertex.DIRECTION direction = switch (relationship.getDirection()) {
      case OUT -> Vertex.DIRECTION.IN;
      case IN -> Vertex.DIRECTION.OUT;
      default -> Vertex.DIRECTION.BOTH;
    };
    final String[] anyType = new String[0];
    if (pathPattern.getRelationshipCount() > 1 || relationship.isVariableLength()
        || !(getVertexFromPattern(pathPattern.getNode(1), result) instanceof VertexInternal bound)
        || IncomingEdgeLookup.isNeeded(context, database, direction, anyType)) {
      for (final DocumentType type : schema.getTypes())
        if (type instanceof EdgeType)
          checkReadable(database, type);
      return;
    }

    final NodePattern first = pathPattern.getNode(0);
    final RID identity = bound.getIdentity();
    long walked = 0;
    WorkGuard guard = null;
    final Iterator<Edge> edges = database.getGraphEngine().getEdgesKnowingEndpoints(bound, direction, anyType);
    while (edges.hasNext()) {
      guard = checkWalk(++walked, guard, context);
      final Edge edge = edges.next();
      final RID far = direction == Vertex.DIRECTION.IN || (direction == Vertex.DIRECTION.BOTH && !identity.equals(edge.getOut())) ?
          edge.getOut() :
          edge.getIn();
      // A light edge has no record to read
      if (edge.getIdentity().getPosition() >= 0 && (namesNoLabel(first)
          || Labels.matches(DatabaseLinks.typeOf(database, far, first.getLabels()), first.getLabels(), first.isLabelDisjunction())))
        database.checkPermissionsOnFile(edge.getIdentity().getBucketId(), SecurityDatabaseUser.ACCESS.READ_RECORD);
    }
  }

  /** Whether the labels written on the node leave any vertex type possible: there are none, or only the row knows some of them. */
  private static boolean namesNoLabel(final NodePattern node) {
    return !node.hasLabels() || node.hasDynamicLabels();
  }

  private static void checkReadable(final DatabaseInternal database, final DocumentType type) {
    for (final int bucketId : type.getBucketIds(false))
      database.checkPermissionsOnFile(bucketId, SecurityDatabaseUser.ACCESS.READ_RECORD);
  }

  private boolean bindsANode(final Result result) {
    for (final String variable : namedNodeVariables)
      if (result.getProperty(variable) instanceof Vertex)
        return true;
    return false;
  }

  /**
   * Evaluates the pattern predicate as the {@code EXISTS { MATCH <pattern> }} it stands for. The body is the pattern itself and
   * the row is its seed row, as for an {@code EXISTS { }} the query wrote: every variable of the row is bound in the body to the
   * value the row holds, under its own name.
   * <p>
   * It used to run as a text query, {@code MATCH <pattern> RETURN 1 LIMIT 1}, correlated by editing the text. That decided
   * which outer variables the pattern reads by looking for their names in the text, and pinned each graph element with a node
   * pattern: a bound relationship variable refused itself with VariableTypeConflict (issue #14169), an outer relationship whose
   * name was only a property key, a type or a word of a string literal of the pattern made the predicate false for every row
   * (issue #13931), and a name that needs backticks was spliced in bare, a syntax error (issue #13932).
   * <p>
   * A pattern predicate asks the user's permission to read the relationships it walks (issue #11891), which the text query
   * did by loading them. So the body is run, never answered off the edge list as an {@link ExistsExpression} answers a one-hop
   * body, and its hops load their relationships ({@link #patternLoadingItsRelationships}).
   */
  private boolean evaluateAsSubquery(final Result result, final CommandContext context) {
    // A row that binds a relationship of the pattern loads it, which asks by itself
    if (!bindsARelationshipVariable(result))
      checkScanOfTheFirstNodeReadable(result, context);

    CypherStatement body = existsBody;
    if (body == null) {
      // Normalized as the parser normalizes a MATCH: the steps read the inline WHERE of a node, which a dynamic label is as well, from
      // the WHERE of the clause
      final MatchClause match = CypherASTBuilder.newMatchClause(new ArrayList<>(List.of(patternLoadingItsRelationships())), false, null);
      final List<ClauseEntry> clauses = new ArrayList<>(List.of(new ClauseEntry(ClauseEntry.ClauseType.MATCH, match, 0)));
      final String text = "MATCH " + (patternText != null && !patternText.isEmpty() ? patternText : pathPattern.toString());
      existsBody = body = new SimpleCypherStatement(text, new ArrayList<>(List.of(match)), null, null, null, null, null, null,
          null, null, null, new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), clauses, false, false, false, false);
    }
    // One row is asked for, as the LIMIT 1 of the text query did: the walk stops at the first match
    return CorrelatedSubqueryRunner.hasRows(body, result, context);
  }

  /**
   * The pattern with an inline {@code WHERE true} on every anonymous fixed-length relationship that carries no property map
   * and no predicate of its own. A hop whose relationship nothing reads is expanded over the adjacency of its vertex: no
   * relationship record is read, so no permission to read one is asked. An inline predicate is evaluated on the relationship,
   * so the hop reads it, and one that accepts every relationship changes no answer.
   */
  private PathPattern patternLoadingItsRelationships() {
    if (pathPattern.getClass() != PathPattern.class)
      return pathPattern;
    List<RelationshipPattern> relationships = null;
    for (int i = 0; i < pathPattern.getRelationshipCount(); i++) {
      final RelationshipPattern relationship = pathPattern.getRelationship(i);
      final String variable = relationship.getVariable();
      if (relationship.getClass() != RelationshipPattern.class || relationship.isVariableLength() || relationship.hasProperties()
          || relationship.hasWhereExpression() || (variable != null && !variable.isEmpty()))
        continue;
      if (relationships == null)
        relationships = new ArrayList<>(pathPattern.getRelationships());
      relationships.set(i, new RelationshipPattern(null, relationship.getTypes(), relationship.getDirection(), null,
          relationship.getPropertiesParameterName(), relationship.getMinHops(), relationship.getMaxHops(), ACCEPTS_EVERY_RELATIONSHIP));
    }
    return relationships == null ? pathPattern : pathPattern.withElements(pathPattern.getNodes(), relationships);
  }

  @Override
  public String getText() {
    final StringBuilder sb = new StringBuilder();
    if (isNegated) {
      sb.append("NOT ");
    }
    sb.append("(");
    sb.append(pathPattern.toString());
    sb.append(")");
    return sb.toString();
  }

  public PathPattern getPathPattern() {
    return pathPattern;
  }

  public boolean isNegated() {
    return isNegated;
  }
}
