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
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.WhereClause;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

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
 * the planner seeks them from an index.
 * <p>
 * An anonymous element that has such an entry gets a generated variable (see {@link InternalVariables}), so the predicate can name
 * it. The entries of a variable-length relationship ({@code -[r:R*1..3 {w: 1}]->} constrains every relationship of the path, not
 * the list the variable is bound to), of a bare-parameter map and of a {@code shortestPath()} pattern are left where they are.
 */
public final class SameClauseReferenceHoister {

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
      for (final RelationshipPattern relationship : path.getRelationships())
        if (relationship.getVariable() != null)
          declared.add(relationship.getVariable());
    }
    if (declared.isEmpty())
      return match;

    BooleanExpression hoisted = null;
    List<PathPattern> newPaths = null;
    int anonymous = 0;

    final List<PathPattern> paths = match.getPathPatterns();
    for (int p = 0; p < paths.size(); p++) {
      final PathPattern path = paths.get(p);
      if (path.getClass() != PathPattern.class)
        continue;

      List<NodePattern> newNodes = null;
      final List<NodePattern> nodes = path.getNodes();
      for (int i = 0; i < nodes.size(); i++) {
        final NodePattern node = nodes.get(i);
        final Map<String, Object> kept = new LinkedHashMap<>();
        final List<Map.Entry<String, Expression>> moved = movedEntries(node.getProperties(), declared, kept);
        if (moved.isEmpty())
          continue;
        String variable = node.getVariable();
        if (variable == null)
          variable = InternalVariables.PREFIX + "ref" + anonymous++;
        for (final Map.Entry<String, Expression> entry : moved)
          hoisted = and(hoisted, equality(variable, entry));
        if (newNodes == null)
          newNodes = new ArrayList<>(nodes);
        newNodes.set(i, node.withVariable(variable).withProperties(kept));
      }

      List<RelationshipPattern> newRelationships = null;
      final List<RelationshipPattern> relationships = path.getRelationships();
      for (int i = 0; i < relationships.size(); i++) {
        final RelationshipPattern relationship = relationships.get(i);
        if (relationship.isVariableLength())
          continue;
        final Map<String, Object> kept = new LinkedHashMap<>();
        final List<Map.Entry<String, Expression>> moved = movedEntries(relationship.getProperties(), declared, kept);
        if (moved.isEmpty())
          continue;
        String variable = relationship.getVariable();
        if (variable == null)
          variable = InternalVariables.PREFIX + "ref" + anonymous++;
        for (final Map.Entry<String, Expression> entry : moved)
          hoisted = and(hoisted, equality(variable, entry));
        if (newRelationships == null)
          newRelationships = new ArrayList<>(relationships);
        newRelationships.set(i, relationship.withVariableAndProperties(variable, kept));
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
   * The entries of {@code properties} whose value is an expression that reads a declared variable; the others go to {@code kept},
   * in their order.
   */
  private static List<Map.Entry<String, Expression>> movedEntries(final Map<String, Object> properties, final Set<String> declared,
      final Map<String, Object> kept) {
    final List<Map.Entry<String, Expression>> moved = new ArrayList<>();
    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      if (entry.getValue() instanceof Expression expression && CypherReferencedVariables.of(expression).referencesAny(declared))
        moved.add(Map.entry(entry.getKey(), expression));
      else
        kept.put(entry.getKey(), entry.getValue());
    }
    return moved;
  }

  private static BooleanExpression equality(final String variable, final Map.Entry<String, Expression> entry) {
    return new ComparisonExpression(new PropertyAccessExpression(variable, entry.getKey()), ComparisonExpression.Operator.EQUALS,
        entry.getValue());
  }

  private static BooleanExpression and(final BooleanExpression left, final BooleanExpression right) {
    if (left == null)
      return right;
    if (right == null)
      return left;
    return new LogicalExpression(LogicalExpression.Operator.AND, left, right);
  }
}
