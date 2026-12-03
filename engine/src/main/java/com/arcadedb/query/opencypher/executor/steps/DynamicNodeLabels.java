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

import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;

import java.util.ArrayList;
import java.util.List;

/**
 * Evaluates the Cypher 25 dynamic labels of the node patterns of a write clause - {@code CREATE (n:$($label))},
 * {@code MERGE (n:$($label) {...})} - against the input row, so the clause goes on with static labels only.
 * <p>
 * Until issue #10683 these two clauses read {@link NodePattern#getLabels()} alone and ignored {@code getDynamicLabels()}: the
 * statement ran, with no error, and the node was created without the label (in the {@code ~NO_LABEL~} type), where
 * {@code SET}, {@code REMOVE}, {@code MATCH} and {@code WHERE} resolved the same expression. The value contract and the checks
 * are those of {@code SET n:$(expr)} ({@link Labels#appendDynamicLabels}): a string is one label, a list of strings is that
 * many, anything else - {@code null} included - fails the statement (issue #13983).
 */
final class DynamicNodeLabels {
  private DynamicNodeLabels() {
  }

  /**
   * @param node      the node pattern of the clause
   * @param row       the input row the expressions are evaluated against, null for a clause with no input
   * @param evaluator the evaluator of the step
   * @param context   the command context
   * @param clause    the clause name for the error messages, {@code "CREATE"} or {@code "MERGE"}
   *
   * @return {@code node} itself when it has no dynamic label, otherwise a copy with the static labels followed by the evaluated
   * ones and no dynamic label left
   */
  static NodePattern resolve(final NodePattern node, final Result row, final ExpressionEvaluator evaluator,
      final CommandContext context, final String clause) {
    if (!node.hasDynamicLabels())
      return node;
    if (evaluator == null)
      throw new CommandExecutionException("A dynamic label in " + clause + " needs an expression evaluator");

    final List<String> labels = new ArrayList<>(node.getLabels().size() + node.getDynamicLabels().size());
    labels.addAll(node.getLabels());
    for (final Expression dynamicLabel : node.getDynamicLabels())
      Labels.appendDynamicLabels(labels, evaluator.evaluate(dynamicLabel, row, context), clause);
    return node.withResolvedLabels(labels);
  }

  /**
   * The relationship of a write clause with its dynamic type ({@code CREATE (a)-[r:$($t)]->(b)}, issue #13982) decided by the row: the
   * relationship itself when it has none, otherwise a copy with the one type the expression gave. A relationship has exactly one type,
   * so a value that is no string, a list of other than one string, or a null (which gives no type at all) fails the statement.
   */
  static RelationshipPattern resolve(final RelationshipPattern relationship, final Result row, final ExpressionEvaluator evaluator,
      final CommandContext context, final String clause) {
    if (!relationship.hasDynamicTypes())
      return relationship;
    if (evaluator == null)
      throw new CommandExecutionException("A dynamic type in " + clause + " needs an expression evaluator");

    final List<String> types = new ArrayList<>(relationship.getTypes());
    for (final Expression dynamicType : relationship.getDynamicTypes()) {
      final Object value = evaluator.evaluate(dynamicType, row, context);
      if (value == null)
        throw new CommandSemanticException("A dynamic relationship type expression in " + clause + " must evaluate to a string, but it evaluated to null");
      appendRelationshipTypes(types, value, clause);
    }
    if (types.size() != 1)
      throw new CommandSemanticException("NoSingleRelationshipType: Relationships must have exactly one type in " + clause + ", got: " + types);
    // The separator check is the one CREATE and MERGE make when they would create the edge type: a type that already exists keeps working
    return relationship.withResolvedTypes(types);
  }

  private static void appendRelationshipTypes(final List<String> types, final Object value, final String clause) {
    if (value instanceof Iterable<?> iterable) {
      for (final Object item : iterable)
        if (item != null)
          types.add(relationshipType(item, clause));
    } else if (value instanceof Object[] array) {
      for (final Object item : array)
        if (item != null)
          types.add(relationshipType(item, clause));
    } else
      types.add(relationshipType(value, clause));
  }

  private static String relationshipType(final Object value, final String clause) {
    if (!(value instanceof String type))
      throw new CommandSemanticException("A dynamic relationship type expression in " + clause + " must evaluate to a string or a list of strings, but it evaluated to "
          + value.getClass().getSimpleName() + " (" + value + ")");
    return Labels.requireNonBlankLabelName(type, "a dynamic relationship type expression in " + clause);
  }

  /** {@link #resolve} for every node and every relationship of a path; the path itself when none has a dynamic label or type. */
  static PathPattern resolve(final PathPattern path, final Result row, final ExpressionEvaluator evaluator,
      final CommandContext context, final String clause) {
    final PathPattern nodesResolved = resolveNodes(path, row, evaluator, context, clause);
    List<RelationshipPattern> resolved = null;
    final List<RelationshipPattern> relationships = nodesResolved.getRelationships();
    for (int i = 0; i < relationships.size(); i++) {
      final RelationshipPattern replacement = resolve(relationships.get(i), row, evaluator, context, clause);
      if (replacement != relationships.get(i) && resolved == null)
        resolved = new ArrayList<>(relationships);
      if (resolved != null)
        resolved.set(i, replacement);
    }
    return resolved == null ? nodesResolved : nodesResolved.withRelationships(resolved);
  }

  private static PathPattern resolveNodes(final PathPattern path, final Result row, final ExpressionEvaluator evaluator,
      final CommandContext context, final String clause) {
    List<NodePattern> resolved = null;
    final List<NodePattern> nodes = path.getNodes();
    for (int i = 0; i < nodes.size(); i++) {
      final NodePattern node = nodes.get(i);
      final NodePattern replacement = resolve(node, row, evaluator, context, clause);
      if (replacement != node && resolved == null)
        resolved = new ArrayList<>(nodes);
      if (resolved != null)
        resolved.set(i, replacement);
    }
    return resolved == null ? path : path.withNodes(resolved);
  }
}
