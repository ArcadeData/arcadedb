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

import com.arcadedb.graph.Edge;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Represents a relationship pattern in a Cypher query.
 * Examples:
 * - -[r]-> - simple directed relationship
 * - -[r:KNOWS]-> - relationship with type
 * - -[r:KNOWS {since: 2020}]-> - relationship with type and properties
 * - -[r:KNOWS*1..3]-> - variable-length path
 * - -[r]- - undirected relationship
 */
public class RelationshipPattern implements PatternElement {
  private final String variable;
  private final List<String> types;
  private final Direction direction;
  private final Map<String, Object> properties;
  private final String propertiesParameterName;
  private final Integer minHops;
  private final Integer maxHops;
  private final BooleanExpression whereExpression;
  // the Cypher 25 dynamic types ($(expr)) of a CREATE / MERGE relationship, evaluated per row (issue #13982); empty everywhere else
  private final List<Expression> dynamicTypes;

  public RelationshipPattern(final String variable, final List<String> types, final Direction direction,
      final Map<String, Object> properties, final Integer minHops, final Integer maxHops) {
    this(variable, types, direction, properties, null, minHops, maxHops, null);
  }

  public RelationshipPattern(final String variable, final List<String> types, final Direction direction,
      final Map<String, Object> properties, final String propertiesParameterName, final Integer minHops,
      final Integer maxHops) {
    this(variable, types, direction, properties, propertiesParameterName, minHops, maxHops, null);
  }

  public RelationshipPattern(final String variable, final List<String> types, final Direction direction,
      final Map<String, Object> properties, final String propertiesParameterName, final Integer minHops,
      final Integer maxHops, final BooleanExpression whereExpression) {
    this(variable, types, null, direction, properties, propertiesParameterName, minHops, maxHops, whereExpression);
  }

  public RelationshipPattern(final String variable, final List<String> types, final List<Expression> dynamicTypes,
      final Direction direction, final Map<String, Object> properties, final String propertiesParameterName, final Integer minHops,
      final Integer maxHops, final BooleanExpression whereExpression) {
    this.dynamicTypes = dynamicTypes != null ? dynamicTypes : Collections.emptyList();
    this.variable = variable;
    this.types = types != null ? types : Collections.emptyList();
    this.direction = direction != null ? direction : Direction.BOTH;
    this.properties = properties != null ? properties : Collections.emptyMap();
    this.propertiesParameterName = propertiesParameterName;
    this.minHops = minHops;
    this.maxHops = maxHops;
    this.whereExpression = whereExpression;
  }

  @Override
  public String getVariable() {
    return variable;
  }

  /**
   * Returns the list of relationship types.
   *
   * @return list of types (may be empty)
   */
  public List<String> getTypes() {
    return types;
  }

  /**
   * Returns the direction of this relationship.
   *
   * @return relationship direction
   */
  public Direction getDirection() {
    return direction;
  }

  /**
   * Returns the property constraints for this relationship.
   *
   * @return map of property name to value (may be empty)
   */
  public Map<String, Object> getProperties() {
    return properties;
  }

  /**
   * Returns the minimum hops for variable-length paths.
   *
   * @return minimum hops or null if not variable-length
   */
  public Integer getMinHops() {
    return minHops;
  }

  /**
   * Returns the maximum hops for variable-length paths.
   *
   * @return maximum hops or null if not variable-length
   */
  public Integer getMaxHops() {
    return maxHops;
  }

  /**
   * Returns true if this is a variable-length path pattern.
   *
   * @return true if variable-length
   */
  public boolean isVariableLength() {
    return minHops != null || maxHops != null;
  }

  /**
   * Returns true if this relationship pattern has types.
   *
   * @return true if has types
   */
  public boolean hasTypes() {
    return !types.isEmpty();
  }

  /** The dynamic type expressions of a write clause's relationship ({@code -[r:$($t)]->}), empty when it has none. */
  public List<Expression> getDynamicTypes() {
    return dynamicTypes;
  }

  public boolean hasDynamicTypes() {
    return !dynamicTypes.isEmpty();
  }

  /** A copy whose types are {@code resolved} and which has no dynamic type left: what a write clause runs with once the row decided them. */
  public RelationshipPattern withResolvedTypes(final List<String> resolved) {
    return new RelationshipPattern(variable, resolved, null, direction, properties, propertiesParameterName, minHops, maxHops, whereExpression);
  }

  /**
   * Returns true if this relationship pattern has property constraints.
   *
   * @return true if has properties
   */
  public boolean hasProperties() {
    return !properties.isEmpty() || propertiesParameterName != null;
  }

  /**
   * Returns the parameter name when properties are provided as a bare parameter (e.g., $props).
   *
   * @return parameter name or null if properties are specified inline
   */
  public String getPropertiesParameterName() {
    return propertiesParameterName;
  }

  /**
   * Returns the inline WHERE predicate on the relationship pattern, or null if absent.
   */
  public BooleanExpression getWhereExpression() {
    return whereExpression;
  }

  /**
   * Returns true if this relationship pattern has an inline WHERE predicate.
   */
  public boolean hasWhereExpression() {
    return whereExpression != null;
  }

  /**
   * Builds the per-relationship predicate for this pattern's inline {@code WHERE}, e.g. the
   * {@code WHERE r.tag = 'ok'} in {@code -[r:E*1..2 WHERE r.tag = 'ok']->}. Every evaluator that
   * hands a variable-length traversal its edge predicate builds it here, so the rule for
   * constructing the evaluation scope has a single definition and the MATCH and EXISTS spellings
   * cannot drift apart.
   * <p>
   * The enclosing bindings are copied once, so the predicate can reference variables from the outer
   * scope, and only the relationship variable is rebound per candidate edge. Returns null when the
   * pattern declares no predicate, which lets a traversal skip per-edge evaluation entirely.
   * <p>
   * The returned predicate mutates a captured row and is therefore not thread-safe: callers build a
   * fresh one per source row and variable-length traversal is single-threaded. Parallelizing a
   * traversal would require giving each worker its own predicate instance.
   *
   * @param row     bindings visible where the pattern appears, may be null
   * @param context command context the predicate is evaluated in
   *
   * @return predicate every traversed relationship must satisfy, or null if unconstrained
   */
  public Predicate<Edge> buildInlineWherePredicate(final Result row, final CommandContext context) {
    if (whereExpression == null)
      return null;

    final ResultInternal scope = new ResultInternal();
    if (row != null)
      for (final String property : row.getPropertyNames())
        scope.setProperty(property, row.getProperty(property));

    final BooleanExpression where = whereExpression;
    final boolean bindRelationship = variable != null && !variable.isEmpty();
    return edge -> {
      if (bindRelationship)
        scope.setProperty(variable, edge);
      return where.evaluate(scope, context);
    };
  }

  /**
   * Returns the first type if present.
   *
   * @return first type or null
   */
  public String getFirstType() {
    return types.isEmpty() ? null : types.get(0);
  }

  /**
   * Returns the effective minimum hops (default 1 if not specified).
   *
   * @return minimum hops (at least 0)
   */
  public int getEffectiveMinHops() {
    if (minHops == null)
      return 1;
    return Math.max(0, minHops);
  }

  /**
   * Returns the effective maximum hops (default Integer.MAX_VALUE if not specified).
   *
   * @return maximum hops
   */
  public int getEffectiveMaxHops() {
    if (maxHops == null)
      return isVariableLength() ? Integer.MAX_VALUE : 1;
    return maxHops;
  }

  @Override
  public String toString() {
    final StringBuilder sb = new StringBuilder();
    sb.append(direction == Direction.IN ? "<" : "");
    sb.append("-[");
    if (variable != null) {
      sb.append(variable);
    }
    if (!types.isEmpty()) {
      sb.append(":").append(String.join("|", types));
    }
    if (isVariableLength()) {
      sb.append("*");
      if (minHops != null)
        sb.append(minHops);
      sb.append("..");
      if (maxHops != null)
        sb.append(maxHops);
    }
    if (!properties.isEmpty()) {
      sb.append(" ").append(properties);
    }
    sb.append("]-");
    sb.append(direction == Direction.OUT ? ">" : "");
    return sb.toString();
  }
}
