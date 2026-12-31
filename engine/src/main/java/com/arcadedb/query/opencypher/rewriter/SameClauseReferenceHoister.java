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
package com.arcadedb.query.opencypher.rewriter;

import com.arcadedb.query.opencypher.InternalVariables;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.WhereClause;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Clause-level rewrite that moves an inline property entry whose value reads a variable the same MATCH clause declares into the
 * clause's WHERE: {@code MATCH (a {p: b.p})-[:R]->(b)} is planned exactly like {@code MATCH (a)-[:R]->(b) WHERE a.p = b.p}, and
 * {@code MATCH (n {p: n.q})} like {@code MATCH (n) WHERE n.p = n.q}. The two spellings are equivalent, and Neo4j evaluates them
 * alike: an inline map is a filter applied to the elements the pattern matches.
 * <p>
 * An inline value is resolved once per input row, before the pattern binds any variable of its own, and every element of the pattern
 * is then compared with it. The variables the pattern itself declares are not in that row yet, so a value that read one of them
 * ({@code n.q} in {@code (n {p: n.q})}, {@code b.p} in {@code (a {p: b.p})-[:R]->(b)}, {@code r.v} in {@code -[r {w: r.v}]->})
 * resolved to null and the entry matched nothing: the statement answered no row, with no error, where Neo4j answers the rows
 * whose properties agree. Entries that read only variables of earlier clauses, parameters or literals are left in the pattern, where
 * the planner seeks them from an index. The rewrite sees one clause at a time, so a variable an earlier clause bound and this clause
 * names again in its pattern ({@code (a)} in {@code MATCH (a:A) MATCH (a), (b {k: a.k})}) counts as declared here: its entries
 * move too, which answers the same rows.
 * <p>
 * An anonymous element that has such an entry gets a generated variable (see {@link InternalVariables}), so the predicate can name
 * it. The entries of a variable-length relationship ({@code -[r:R*1..3 {w: 1}]->} constrains every relationship of the path, not
 * the list the variable is bound to), of a bare-parameter map and of a {@code shortestPath()} pattern are left where they are.
 */
public final class SameClauseReferenceHoister {
  // Numbers the variables generated for anonymous elements; global, see variableOf()
  private static final AtomicLong GENERATED_VARIABLE_COUNTER = new AtomicLong();

  private SameClauseReferenceHoister() {
  }

  /**
   * Rewrites the given MATCH clause by hoisting every inline property entry that reads a variable of the clause into its WHERE.
   *
   * @param match the MATCH clause to rewrite
   *
   * @return the rewritten clause, or the very same instance when no entry reads such a variable
   */
  public static MatchClause hoist(final MatchClause match) {
    if (match == null || !match.hasPathPatterns())
      return match;

    final Set<String> declared = new HashSet<>();
    for (final PathPattern path : match.getPathPatterns()) {
      if (path.hasPathVariable())
        declared.add(path.getPathVariable());
      for (final NodePattern node : path.getNodes())
        if (node.getVariable() != null)
          declared.add(node.getVariable());
      for (final RelationshipPattern relationship : path.getRelationships()) {
        if (relationship.getVariable() != null)
          declared.add(relationship.getVariable());
        // the group variables of a quantified path are bound by the MATCH too, as lists ({a {p: size(x)}} ((x)-->(y)){1,2})
        if (relationship instanceof QuantifiedPathPattern quantified)
          declared.addAll(quantified.getGroupVariables());
      }
    }
    if (declared.isEmpty())
      return match;

    BooleanExpression hoisted = null;
    List<PathPattern> newPaths = null;

    final List<PathPattern> paths = match.getPathPatterns();
    for (int p = 0; p < paths.size(); p++) {
      final PathPattern path = paths.get(p);
      if (path.getClass() != PathPattern.class)
        continue;

      List<NodePattern> newNodes = null;
      final List<NodePattern> nodes = path.getNodes();
      for (int i = 0; i < nodes.size(); i++) {
        final NodePattern node = nodes.get(i);
        final List<Map.Entry<String, Expression>> moved = movedEntries(node.getProperties(), declared);
        if (moved == null)
          continue;
        final String variable = variableOf(node.getVariable());
        hoisted = and(hoisted, equalities(variable, moved));
        if (newNodes == null)
          newNodes = new ArrayList<>(nodes);
        newNodes.set(i, node.withVariable(variable).withProperties(keptEntries(node.getProperties(), moved)));
      }

      List<RelationshipPattern> newRelationships = null;
      final List<RelationshipPattern> relationships = path.getRelationships();
      for (int i = 0; i < relationships.size(); i++) {
        final RelationshipPattern relationship = relationships.get(i);
        if (relationship.isVariableLength())
          continue;
        final List<Map.Entry<String, Expression>> moved = movedEntries(relationship.getProperties(), declared);
        if (moved == null)
          continue;
        final String variable = variableOf(relationship.getVariable());
        hoisted = and(hoisted, equalities(variable, moved));
        if (newRelationships == null)
          newRelationships = new ArrayList<>(relationships);
        newRelationships.set(i,
            relationship.withVariableAndProperties(variable, keptEntries(relationship.getProperties(), moved)));
      }

      if (newNodes == null && newRelationships == null)
        continue;
      if (newPaths == null)
        newPaths = new ArrayList<>(paths);
      newPaths.set(p, path.withElements(newNodes != null ? newNodes : nodes, newRelationships != null ? newRelationships : relationships));
    }

    if (hoisted == null)
      return match;

    final BooleanExpression existing = match.hasWhereClause() ? match.getWhereClause().getConditionExpression() : null;
    return new MatchClause(newPaths, match.isOptional(), new WhereClause(and(hoisted, existing)));
  }

  /**
   * The variable the moved entries are checked against: the element's own, or a fresh generated one for an anonymous element.
   * The generated name comes from a counter shared by every clause, never one that restarts per clause: a later MATCH, or an
   * {@code EXISTS { }} / {@code COUNT { }} body, that generated the same name would find it bound already and join its anonymous
   * element to this one (same reason as {@code ParserUtils.newLabelExpressionVariable()}).
   */
  private static String variableOf(final String variable) {
    return variable != null ? variable : InternalVariables.PREFIX + "ref" + GENERATED_VARIABLE_COUNTER.getAndIncrement();
  }

  /**
   * The entries of {@code properties} whose value is an expression that reads a declared variable, in their order, or null when
   * there is none (the common case, which allocates nothing).
   */
  private static List<Map.Entry<String, Expression>> movedEntries(final Map<String, Object> properties, final Set<String> declared) {
    List<Map.Entry<String, Expression>> moved = null;
    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      if (entry.getValue() instanceof Expression expression && CypherReferencedVariables.of(expression).referencesAny(declared)) {
        if (moved == null)
          moved = new ArrayList<>(2);
        moved.add(Map.entry(entry.getKey(), expression));
      }
    }
    return moved;
  }

  /**
   * The entries of {@code properties} that stay in the pattern, in their order, or null when every entry moved: an element whose
   * map is left empty then reads as one written without a map, as the equivalent {@code MATCH (n) WHERE ...} spelling does, and
   * keeps the planner paths that are reserved for elements with no inline map.
   */
  private static Map<String, Object> keptEntries(final Map<String, Object> properties,
      final List<Map.Entry<String, Expression>> moved) {
    if (moved.size() == properties.size())
      return null;
    final Map<String, Object> kept = new LinkedHashMap<>();
    for (final Map.Entry<String, Object> entry : properties.entrySet())
      if (!isMoved(entry.getKey(), moved))
        kept.put(entry.getKey(), entry.getValue());
    return kept;
  }

  private static boolean isMoved(final String key, final List<Map.Entry<String, Expression>> moved) {
    for (final Map.Entry<String, Expression> entry : moved)
      if (entry.getKey().equals(key))
        return true;
    return false;
  }

  private static BooleanExpression equalities(final String variable, final List<Map.Entry<String, Expression>> moved) {
    BooleanExpression result = null;
    for (final Map.Entry<String, Expression> entry : moved)
      result = and(result, new ComparisonExpression(new PropertyAccessExpression(variable, entry.getKey()),
          ComparisonExpression.Operator.EQUALS, entry.getValue()));
    return result;
  }

  private static BooleanExpression and(final BooleanExpression left, final BooleanExpression right) {
    if (left == null)
      return right;
    if (right == null)
      return left;
    return new LogicalExpression(LogicalExpression.Operator.AND, left, right);
  }
}
