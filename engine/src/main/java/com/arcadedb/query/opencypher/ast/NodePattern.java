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

import com.arcadedb.query.sql.executor.Result;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Represents a node pattern in a Cypher query.
 * Examples:
 * - (n) - anonymous node
 * - (n:Person) - node with label
 * - (n:Person {name: 'John'}) - node with label and properties
 * - (:Person) - anonymous node with label
 * - (n:$(label)) - node with a dynamic label resolved at runtime (Cypher 25)
 * - (n:Person WHERE n.age > 18) - node with an inline WHERE predicate
 */
public class NodePattern implements PatternElement {
  private static final String[] NO_VARIABLES = new String[0];

  private final String variable;
  private final List<String> labels;
  private final List<Expression> dynamicLabels;
  private final Map<String, Object> properties;
  private final boolean explicitProperties;
  private final String propertiesParameterName;
  private final boolean labelDisjunction;
  private final BooleanExpression whereExpression;
  /** The variables the dynamic labels read, empty when there is none. */
  private final String[] dynamicLabelVariables;

  public NodePattern(final String variable, final List<String> labels, final Map<String, Object> properties) {
    this(variable, labels, properties, null);
  }

  public NodePattern(final String variable, final List<String> labels, final Map<String, Object> properties,
      final String propertiesParameterName) {
    this(variable, labels, null, properties, propertiesParameterName);
  }

  public NodePattern(final String variable, final List<String> labels, final List<Expression> dynamicLabels,
      final Map<String, Object> properties, final String propertiesParameterName) {
    this(variable, labels, dynamicLabels, properties, propertiesParameterName, false);
  }

  public NodePattern(final String variable, final List<String> labels, final List<Expression> dynamicLabels,
      final Map<String, Object> properties, final String propertiesParameterName,
      final boolean labelDisjunction) {
    this(variable, labels, dynamicLabels, properties, propertiesParameterName, labelDisjunction, null);
  }

  public NodePattern(final String variable, final List<String> labels, final List<Expression> dynamicLabels,
      final Map<String, Object> properties, final String propertiesParameterName,
      final boolean labelDisjunction, final BooleanExpression whereExpression) {
    this.variable = variable;
    this.labels = labels != null ? labels : Collections.emptyList();
    this.dynamicLabels = dynamicLabels != null ? dynamicLabels : Collections.emptyList();
    this.properties = properties != null ? properties : Collections.emptyMap();
    this.explicitProperties = properties != null || propertiesParameterName != null;
    this.propertiesParameterName = propertiesParameterName;
    this.labelDisjunction = labelDisjunction;
    this.whereExpression = whereExpression;
    this.dynamicLabelVariables = readVariables(this.dynamicLabels);
  }

  private static String[] readVariables(final List<Expression> expressions) {
    if (expressions.isEmpty())
      return NO_VARIABLES;
    final Set<String> variables = new LinkedHashSet<>();
    for (final Expression expression : expressions)
      variables.addAll(WhereClause.collectExpressionVariables(expression));
    return variables.toArray(new String[0]);
  }

  /**
   * Whether every variable the dynamic labels read is bound in {@code row}, so they can be evaluated before the node is bound. A
   * dynamic label of a MATCH pattern is a filter over the bound pattern: it may read a variable the same MATCH binds later, or
   * the node's own variable (issue #14099), and the predicate the parser adds to the node answers for it then.
   *
   * @param row the row the node is matched against, null when there is none
   */
  public boolean areDynamicLabelsBoundIn(final Result row) {
    for (final String variable : dynamicLabelVariables)
      if (row == null || !row.hasProperty(variable))
        return false;
    return true;
  }

  /**
   * Returns true when the labels are combined with OR semantics ({@code (n:A|B)}).
   * Default is AND semantics ({@code (n:A:B)}).
   */
  public boolean isLabelDisjunction() {
    return labelDisjunction;
  }

  @Override
  public String getVariable() {
    return variable;
  }

  /**
   * Returns the list of labels for this node.
   *
   * @return list of labels (may be empty)
   */
  public List<String> getLabels() {
    return labels;
  }

  /**
   * Returns the property constraints for this node.
   *
   * @return map of property name to value (may be empty)
   */
  public Map<String, Object> getProperties() {
    return properties;
  }

  /**
   * Returns true if this node pattern has labels.
   *
   * @return true if has labels
   */
  public boolean hasLabels() {
    return !labels.isEmpty();
  }

  /**
   * Returns dynamic label expressions (Cypher 25 {@code $(expression)} syntax) that must be
   * evaluated at runtime against the current binding/parameters to produce additional labels.
   *
   * @return list of dynamic label expressions (may be empty)
   */
  public List<Expression> getDynamicLabels() {
    return dynamicLabels;
  }

  /**
   * Returns true if this node pattern has dynamic label expressions.
   *
   * @return true if has dynamic labels
   */
  public boolean hasDynamicLabels() {
    return !dynamicLabels.isEmpty();
  }

  /**
   * Returns true if this node pattern has property constraints.
   *
   * @return true if has properties
   */
  public boolean hasProperties() {
    return !properties.isEmpty() || propertiesParameterName != null;
  }

  /**
   * Returns true if properties were explicitly specified (even if empty, e.g., n {}).
   */
  public boolean hasExplicitProperties() {
    return explicitProperties;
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
   * Returns a copy of this node pattern with the given labels, preserving every other attribute
   * (variable, dynamic labels, properties and their "explicitly specified" flag, disjunction mode).
   * Used by the label-predicate hoisting rewrite that moves a {@code WHERE n:Label} conjunct into
   * the pattern so the planner can pick a label scan (issue #5363).
   *
   * @param newLabels the labels of the returned pattern
   *
   * @return a new node pattern
   */
  public NodePattern withLabels(final List<String> newLabels) {
    return new NodePattern(variable, newLabels, dynamicLabels, explicitProperties ? properties : null,
        propertiesParameterName, labelDisjunction, whereExpression);
  }

  /**
   * Returns a copy of this node pattern whose labels are {@code resolvedLabels} and that has no dynamic label expression left,
   * preserving every other attribute. A write clause ({@code CREATE}, {@code MERGE}) builds it per input row, once the
   * {@code $(expression)} labels of the pattern have been evaluated, so the rest of the clause works on static labels only
   * (issue #10683).
   *
   * @param resolvedLabels the static labels of the pattern followed by what its dynamic labels evaluated to
   *
   * @return a new node pattern
   */
  public NodePattern withResolvedLabels(final List<String> resolvedLabels) {
    return new NodePattern(variable, resolvedLabels, null, explicitProperties ? properties : null, propertiesParameterName,
        labelDisjunction, whereExpression);
  }

  /**
   * Returns a copy of this node pattern bound to another variable, preserving every other attribute. Used when a
   * pass-through {@code WITH x AS y} is folded away and the {@code y} written after it is the {@code x} written before
   * (issue #9597).
   *
   * @return a new node pattern, or {@code this} when the variable is already the one asked for
   */
  public NodePattern withVariable(final String newVariable) {
    if (Objects.equals(variable, newVariable))
      return this;
    return new NodePattern(newVariable, labels, dynamicLabels, explicitProperties ? properties : null,
        propertiesParameterName, labelDisjunction, whereExpression);
  }

  /**
   * Returns the inline {@code WHERE} predicate declared inside the node pattern, e.g.
   * {@code (n:Person WHERE n.age > 18)}, or {@code null} when the pattern carries none.
   */
  public BooleanExpression getWhereExpression() {
    return whereExpression;
  }

  /**
   * Returns true if this node pattern declares an inline {@code WHERE} predicate.
   */
  public boolean hasWhereExpression() {
    return whereExpression != null;
  }

  /**
   * Returns a copy of this node pattern without its inline {@code WHERE} predicate, preserving every
   * other attribute. Used by {@link com.arcadedb.query.opencypher.rewriter.InlineNodeWhereHoister}
   * once the predicate has been moved into the enclosing clause's WHERE (issue #5464).
   *
   * @return a new node pattern, or {@code this} when there is no inline predicate to drop
   */
  public NodePattern withoutWhereExpression() {
    if (whereExpression == null)
      return this;
    return new NodePattern(variable, labels, dynamicLabels, explicitProperties ? properties : null,
        propertiesParameterName, labelDisjunction, null);
  }

  /**
   * Returns a copy of this node pattern with the given inline property map, preserving every other attribute. Used by
   * {@link com.arcadedb.query.opencypher.rewriter.SameClauseReferenceHoister} once the entries that read a variable of the
   * same MATCH have been moved into its WHERE.
   *
   * @param newProperties the remaining inline property entries; null when none is left, so that the pattern no longer
   *                      counts as having an explicit map (an empty map keeps it counting as one)
   *
   * @return a new node pattern
   */
  public NodePattern withProperties(final Map<String, Object> newProperties) {
    return new NodePattern(variable, labels, dynamicLabels, newProperties, propertiesParameterName, labelDisjunction,
        whereExpression);
  }

  /**
   * Returns the first label if present.
   *
   * @return first label or null
   */
  public String getFirstLabel() {
    return labels.isEmpty() ? null : labels.get(0);
  }

  @Override
  public String toString() {
    final StringBuilder sb = new StringBuilder("(");
    if (variable != null) {
      sb.append(variable);
    }
    if (!labels.isEmpty()) {
      sb.append(":").append(String.join(":", labels));
    }
    if (!properties.isEmpty()) {
      sb.append(" ").append(textOf(properties));
    }
    if (whereExpression != null) {
      sb.append(" WHERE ").append(whereExpression.getText());
    }
    sb.append(")");
    return sb.toString();
  }

  /** A property map as the query writes it, {@code {id: 5, x: b.x}}. */
  static String textOf(final Map<String, Object> properties) {
    final StringBuilder sb = new StringBuilder("{");
    for (final Map.Entry<String, Object> entry : properties.entrySet())
      sb.append(sb.length() > 1 ? ", " : "").append(entry.getKey()).append(": ")
          .append(entry.getValue() instanceof Expression expression ? expression.getText() : entry.getValue());
    return sb.append("}").toString();
  }
}
