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
package com.arcadedb.query.opencypher.optimizer.plan;

import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.PathMode;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Logical representation of a relationship pattern in the query.
 * Used for optimization planning.
 */
public class LogicalRelationship {
  private final String variable;
  private final String sourceVariable;
  private final String targetVariable;
  private final List<String> types;
  private final Direction direction;
  private final Map<String, Object> properties;
  private final boolean isVariableLength;
  private final Integer minHops;
  private final Integer maxHops;
  private final PathMode pathMode;
  private final int clauseIndex;
  private final RelationshipPattern pattern;
  private final String pathVariable;
  /** The names inside a quantified group that a group after it in its clause binds again: the row holds theirs (#15593). */
  private final Set<String> namesBoundAgain;

  public LogicalRelationship(final String variable, final String sourceVariable, final String targetVariable,
                            final List<String> types, final Direction direction, final Map<String, Object> properties,
                            final Integer minHops, final Integer maxHops) {
    this(variable, sourceVariable, targetVariable, types, direction, properties, minHops, maxHops, null, 0);
  }

  public LogicalRelationship(final String variable, final String sourceVariable, final String targetVariable,
                            final List<String> types, final Direction direction, final Map<String, Object> properties,
                            final Integer minHops, final Integer maxHops, final PathMode pathMode) {
    this(variable, sourceVariable, targetVariable, types, direction, properties, minHops, maxHops, pathMode, 0);
  }

  public LogicalRelationship(final String variable, final String sourceVariable, final String targetVariable,
                            final List<String> types, final Direction direction, final Map<String, Object> properties,
                            final Integer minHops, final Integer maxHops, final PathMode pathMode, final int clauseIndex) {
    this(variable, sourceVariable, targetVariable, types, direction, properties, minHops, maxHops,
        pathMode, clauseIndex, null, null);
  }

  public LogicalRelationship(final String variable, final String sourceVariable, final String targetVariable,
                            final List<String> types, final Direction direction, final Map<String, Object> properties,
                            final Integer minHops, final Integer maxHops, final PathMode pathMode, final int clauseIndex,
                            final RelationshipPattern pattern, final String pathVariable) {
    this(variable, sourceVariable, targetVariable, types, direction, properties, minHops, maxHops, pathMode, clauseIndex, pattern,
        pathVariable, Set.of());
  }

  public LogicalRelationship(final String variable, final String sourceVariable, final String targetVariable,
                            final List<String> types, final Direction direction, final Map<String, Object> properties,
                            final Integer minHops, final Integer maxHops, final PathMode pathMode, final int clauseIndex,
                            final RelationshipPattern pattern, final String pathVariable, final Set<String> namesBoundAgain) {
    this.namesBoundAgain = namesBoundAgain;
    this.variable = variable;
    this.sourceVariable = sourceVariable;
    this.targetVariable = targetVariable;
    this.types = types != null ? types : Collections.emptyList();
    this.direction = direction != null ? direction : Direction.BOTH;
    this.properties = properties != null ? properties : Collections.emptyMap();
    this.minHops = minHops;
    this.maxHops = maxHops;
    this.isVariableLength = minHops != null || maxHops != null;
    this.pathMode = pathMode;
    this.clauseIndex = clauseIndex;
    this.pattern = pattern;
    this.pathVariable = pathVariable;
  }

  /**
   * MATCH-clause index this relationship belongs to. Cypher relationship uniqueness only
   * applies within a single MATCH clause, so the optimizer needs this to scope the check.
   */
  public int getClauseIndex() {
    return clauseIndex;
  }

  public String getVariable() {
    return variable;
  }

  /** The names it binds on a row besides its path: its own variable, or the variables inside a quantified group (#15593). */
  public List<String> getBoundNames() {
    if (isGroup())
      return namesBoundAgain.isEmpty() ? pattern.getBoundNames() :
          pattern.getBoundNames().stream().filter(name -> !namesBoundAgain.contains(name)).toList();
    return variable == null || variable.isEmpty() ? List.of() : List.of(variable);
  }

  /** Whether it is a quantified group, {@code ((x)-[r]->(y)){1,3}}, which repeats a pattern of its own. */
  public boolean isGroup() {
    return pattern instanceof QuantifiedPathPattern;
  }

  public String getSourceVariable() {
    return sourceVariable;
  }

  public String getTargetVariable() {
    return targetVariable;
  }

  public List<String> getTypes() {
    return types;
  }

  public Direction getDirection() {
    return direction;
  }

  public Map<String, Object> getProperties() {
    return properties;
  }

  public boolean isVariableLength() {
    return isVariableLength;
  }

  public Integer getMinHops() {
    return minHops;
  }

  public Integer getMaxHops() {
    return maxHops;
  }

  public int getEffectiveMinHops() {
    return minHops != null ? Math.max(0, minHops) : 1;
  }

  public int getEffectiveMaxHops() {
    return maxHops != null ? maxHops : isVariableLength ? Integer.MAX_VALUE : 1;
  }

  public PathMode getPathMode() {
    return pathMode;
  }

  /**
   * Returns the parsed relationship pattern when this relationship came from the AST. The physical
   * variable-length operator needs the original object because it owns parameterized property maps
   * and inline WHERE evaluation, neither of which the flattened properties map can represent.
   */
  public RelationshipPattern getPattern() {
    return pattern;
  }

  /** Whether the pattern of a fixed-length hop filters its relationship by a property map or a {@code WHERE} (#15593). */
  public boolean hasRelationshipFilter() {
    return !isVariableLength && pattern != null && (pattern.hasProperties() || pattern.hasWhereExpression());
  }

  public String getPathVariable() {
    return pathVariable;
  }

  public boolean hasTypes() {
    return !types.isEmpty();
  }

  public String getFirstType() {
    return types.isEmpty() ? null : types.get(0);
  }

  @Override
  public String toString() {
    final StringBuilder sb = new StringBuilder();
    sb.append("(").append(sourceVariable).append(")");

    final String leftArrow = direction == Direction.IN ? "<-" : "-";
    final String rightArrow = direction == Direction.OUT ? "->" : "-";

    sb.append(leftArrow).append("[");
    if (variable != null) {
      sb.append(variable);
    }
    if (!types.isEmpty()) {
      sb.append(":").append(String.join("|", types));
    }
    if (isVariableLength) {
      sb.append("*");
      if (minHops != null) {
        sb.append(minHops);
      }
      sb.append("..");
      if (maxHops != null) {
        sb.append(maxHops);
      }
    }
    sb.append("]").append(rightArrow);

    sb.append("(").append(targetVariable).append(")");
    return sb.toString();
  }
}
