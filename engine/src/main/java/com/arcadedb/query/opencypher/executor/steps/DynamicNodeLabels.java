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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityHelper;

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
public final class DynamicNodeLabels {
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
   * The labels a node of a MATCH pattern is scanned and matched by: its static labels followed by what its dynamic labels
   * evaluate to against {@code row}. A dynamic label of a read pattern is a filter over the bound pattern, which the parser also
   * adds to the node as a predicate, so it may read a variable the same MATCH binds later, or the node's own variable. When
   * {@code row} does not carry every variable it reads, it cannot narrow anything before the node is bound (it used to be
   * evaluated anyway, against a variable that was not there: a NullPointerException, issue #14099), and the predicate decides
   * alone: the static labels of a conjunction still narrow, a disjunction with an operand not known yet admits every node.
   *
   * @param node      the node pattern, with at least one dynamic label
   * @param row       the input row of the node, null when there is none
   * @param evaluator the evaluator of the step
   * @param context   the command context
   */
  public static List<String> resolveForMatch(final NodePattern node, final Result row, final ExpressionEvaluator evaluator,
      final CommandContext context) {
    final List<String> staticLabels = node.getLabels();
    if (!node.areDynamicLabelsBoundIn(row))
      return node.isLabelDisjunction() ? List.of() : staticLabels;

    final List<String> labels = new ArrayList<>(staticLabels.size() + node.getDynamicLabels().size());
    labels.addAll(staticLabels);
    // (n:A|$([])) is A OR the empty conjunction: every node (issue #12338). Every operand is still evaluated, so a value that
    // is not a label is the same type error whatever the order of the operands
    boolean emptyDisjunct = false;
    for (final Expression dynamicLabel : node.getDynamicLabels())
      if (!Labels.appendDynamicMatchLabels(labels, evaluator.evaluate(dynamicLabel, row, context)))
        emptyDisjunct = true;
    return emptyDisjunct && node.isLabelDisjunction() ? List.of() : labels;
  }

  /**
   * Refuses labels a MATCH pattern may not name, as they are refused when they are written in it: the ones of time-series types, and of
   * types the user may not read.
   */
  public static void requireReadable(final Database database, final List<String> labels) {
    final Schema schema = database.getSchema();
    for (int i = 0; i < labels.size(); i++) {
      final DocumentType type = schema.getTypeOrNull(labels.get(i));
      Labels.requireNotTimeSeriesType(type, "label");
      SecurityHelper.checkReadOnTypeAndSubTypes((DatabaseInternal) database, type);
    }
  }

  /** {@link #resolve} for every node of a path; the path itself when none has a dynamic label. */
  static PathPattern resolve(final PathPattern path, final Result row, final ExpressionEvaluator evaluator,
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
