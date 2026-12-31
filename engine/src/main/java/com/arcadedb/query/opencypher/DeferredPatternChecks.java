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
package com.arcadedb.query.opencypher;

import com.arcadedb.database.Document;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * A pattern whose elements can be matched in any order. The inline checks that read a variable of the pattern, {@code (b {id: a.id})} or
 * {@code [r WHERE r.w > a.w]}, can only be answered in the order written: they are taken out of it and become {@link #predicate()}, to be
 * checked once every element is bound. What a pattern that starts in a linked database (issue #15819) needs to be walked from its other end.
 *
 * @param pattern   the pattern without those checks: the given one when it has none
 * @param predicate the checks taken out, null when there are none
 */
public record DeferredPatternChecks(PathPattern pattern, BooleanExpression predicate) {

  /**
   * @param names gives a name to an anonymous element the predicate has to refer to
   *
   * @return null when a check cannot be taken out: the ones of a variable-length relationship are made on each edge, and a dynamic label is
   * no predicate
   */
  public static DeferredPatternChecks of(final PathPattern pattern, final Supplier<String> names) {
    final Set<String> variables = new HashSet<>();
    for (final NodePattern node : pattern.getNodes())
      if (node.getVariable() != null)
        variables.add(node.getVariable());
    for (final RelationshipPattern relationship : pattern.getRelationships())
      if (relationship.getVariable() != null)
        variables.add(relationship.getVariable());

    BooleanExpression predicate = null;

    final List<NodePattern> nodes = new ArrayList<>(pattern.getNodes());
    for (int i = 0; i < nodes.size(); i++) {
      NodePattern node = nodes.get(i);
      if (node.hasDynamicLabels())
        for (final Expression label : node.getDynamicLabels())
          if (readsAny(CypherReferencedVariables.of(label), variables, null))
            return null;
      final Map<String, Object> dependent = dependentProperties(node.getProperties(), variables);
      final boolean whereDepends = node.hasWhereExpression() && readsAny(CypherReferencedVariables.of(node.getWhereExpression()), variables,
          node.getVariable());
      if (dependent == null && !whereDepends)
        continue;
      if (node.getVariable() == null || node.getVariable().isEmpty())
        node = node.withVariable(names.get());
      if (whereDepends) {
        predicate = and(predicate, node.getWhereExpression());
        node = node.withoutWhereExpression();
      }
      if (dependent != null) {
        predicate = and(predicate, equalities(node.getVariable(), dependent));
        node = node.withProperties(without(node.getProperties(), dependent));
      }
      nodes.set(i, node);
    }

    final List<RelationshipPattern> relationships = new ArrayList<>(pattern.getRelationships());
    for (int i = 0; i < relationships.size(); i++) {
      final RelationshipPattern relationship = relationships.get(i);
      if (relationship instanceof QuantifiedPathPattern)
        return null;
      final Map<String, Object> dependent = dependentProperties(relationship.getProperties(), variables);
      final boolean whereDepends = relationship.hasWhereExpression() && readsAny(
          CypherReferencedVariables.of(relationship.getWhereExpression()), variables, relationship.getVariable());
      if (dependent == null && !whereDepends)
        continue;
      if (relationship.isVariableLength())
        return null;
      final String variable = relationship.getVariable() == null || relationship.getVariable().isEmpty() ? names.get() : relationship.getVariable();
      if (whereDepends)
        predicate = and(predicate, relationship.getWhereExpression());
      if (dependent != null)
        predicate = and(predicate, equalities(variable, dependent));
      relationships.set(i, new RelationshipPattern(variable, relationship.getTypes(), relationship.getDirection(),
          dependent != null ? without(relationship.getProperties(), dependent) : relationship.getProperties(),
          relationship.getPropertiesParameterName(), relationship.getMinHops(), relationship.getMaxHops(),
          whereDepends ? null : relationship.getWhereExpression()));
    }

    return predicate == null ?
        new DeferredPatternChecks(pattern, null) :
        new DeferredPatternChecks(new PathPattern(nodes, relationships, pattern.getPathVariable(), pattern.getPathMode()), predicate);
  }

  private static Map<String, Object> dependentProperties(final Map<String, Object> properties, final Set<String> variables) {
    Map<String, Object> result = null;
    if (properties != null)
      for (final Map.Entry<String, Object> entry : properties.entrySet())
        if (entry.getValue() instanceof Expression expression && readsAny(CypherReferencedVariables.of(expression), variables, null)) {
          if (result == null)
            result = new HashMap<>();
          result.put(entry.getKey(), expression);
        }
    return result;
  }

  private static boolean readsAny(final CypherReferencedVariables read, final Set<String> variables, final String own) {
    if (!read.isComplete())
      return true;
    for (final String name : read.getNames())
      if (!name.equals(own) && variables.contains(name))
        return true;
    return false;
  }

  private static Map<String, Object> without(final Map<String, Object> properties, final Map<String, Object> removed) {
    final Map<String, Object> result = new HashMap<>(properties);
    result.keySet().removeAll(removed.keySet());
    return result;
  }

  private static BooleanExpression equalities(final String variable, final Map<String, Object> properties) {
    BooleanExpression result = null;
    for (final Map.Entry<String, Object> entry : properties.entrySet())
      result = and(result, new InlinePropertyCheck(variable, entry.getKey(), (Expression) entry.getValue()));
    return result;
  }

  /** The check the pattern makes, and not a comparison: {@code =} looks at the declarations of both sides, an inline property at its own. */
  public record InlinePropertyCheck(String variable, String key, Expression expected) implements BooleanExpression {
    @Override
    public boolean evaluate(final Result row, final CommandContext context) {
      final Document record = InlineProperties.boundRecord(row.getProperty(variable));
      return record != null && InlineProperties.matchesProperty(record, key, InlineProperties.resolve(expected, row, context));
    }

    @Override
    public String getText() {
      return variable + " {" + key + ": " + expected.getText() + "}";
    }
  }

  private static BooleanExpression and(final BooleanExpression left, final BooleanExpression right) {
    return left == null ? right : new LogicalExpression(LogicalExpression.Operator.AND, left, right);
  }
}
