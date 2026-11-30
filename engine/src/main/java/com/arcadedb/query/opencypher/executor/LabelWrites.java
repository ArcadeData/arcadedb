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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VirtualVertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;

import java.util.ArrayList;
import java.util.List;

/**
 * Label writes for the procedures that change the labels of a vertex ({@code apoc.create.addLabels}, {@code removeLabels},
 * {@code setLabels}, issue #13995): the vertex is rewritten under the composite type of its new labels through the statement's
 * {@link LabelReplacements}, as {@code SET n:Label} and {@code REMOVE n:Label} do, and the calling row is redirected to the live
 * record, so the variable the call was handed keeps naming the node for the clauses after it.
 * <p>
 * The rules are those of {@code SetClauseApplier.applyLabels} and {@code RemoveStep.removeLabels}: a label the vertex already answers to
 * adds nothing, an inherited label cannot be removed on its own, a label that is not there removes nothing, and a vertex left with
 * no label is an unlabelled one.
 */
public final class LabelWrites {
  private LabelWrites() {
  }

  /** Adds the labels the vertex does not answer to yet; the live vertex, which is {@code vertex} itself when nothing was added. */
  public static Vertex addLabels(final CommandContext context, final Vertex vertex, final List<String> labelsToAdd, final Result row) {
    final LabelReplacements replacements = LabelReplacements.of(context);
    final Vertex current = replacements.resolve(vertex);
    if (current instanceof VirtualVertex virtual)
      throw virtual.unsupported("relabelled");

    final DocumentType currentType = current.getType();
    final List<String> allLabels = new ArrayList<>(Labels.getOwnLabels(current));
    int added = 0;
    for (final String label : labelsToAdd)
      if (!currentType.instanceOf(label) && !allLabels.contains(label)) {
        allLabels.add(Labels.requireUsableLabelName(label, "a label of apoc.create.addLabels"));
        added++;
      }
    if (added == 0)
      return current;

    final String newTypeName = Labels.ensureCompositeType(context.getDatabase().getSchema(), allLabels);
    if (current.getTypeName().equals(newTypeName))
      return current;

    replacements.replace(current, newTypeName);
    context.getStatistics().addLabelsAdded(added);
    replacements.redirect(row);
    return replacements.resolve(current);
  }

  /** Removes the labels the vertex carries; the live vertex, which is {@code vertex} itself when nothing was removed. */
  public static Vertex removeLabels(final CommandContext context, final Vertex vertex, final List<String> labelsToRemove, final Result row) {
    final LabelReplacements replacements = LabelReplacements.of(context);
    final Vertex current = replacements.resolve(vertex);
    if (current instanceof VirtualVertex virtual)
      throw virtual.unsupported("relabelled");
    if (labelsToRemove.isEmpty())
      return current;

    final DocumentType currentType = current.getType();
    final Schema schema = context.getDatabase().getSchema();
    final List<String> remainingLabels = Labels.remainingLabels(schema, current, labelsToRemove);

    int removed = 0;
    for (int i = 0; i < labelsToRemove.size(); i++) {
      final String label = labelsToRemove.get(i);
      if (!currentType.instanceOf(label) || labelsToRemove.indexOf(label) != i)
        continue;
      if (Labels.impliedBy(schema, remainingLabels, label))
        throw new CommandSemanticException("Cannot remove label '" + label + "' from a vertex of type '" + currentType.getName()
            + "': the type inherits that label from its hierarchy, so the vertex would still answer to it");
      removed++;
    }
    if (removed == 0)
      return current;

    final String newTypeName;
    if (remainingLabels.isEmpty()) {
      newTypeName = Labels.NO_LABEL_TYPE;
      schema.getOrCreateVertexType(Labels.NO_LABEL_TYPE);
    } else
      newTypeName = Labels.ensureCompositeType(schema, remainingLabels);
    if (current.getTypeName().equals(newTypeName))
      return current;

    replacements.replace(current, newTypeName);
    context.getStatistics().addLabelsRemoved(removed);
    replacements.redirect(row);
    return replacements.resolve(current);
  }

  /** Makes {@code labels} the labels of the vertex: the ones it carries and the new list lacks are removed, then the new ones added. */
  public static Vertex setLabels(final CommandContext context, final Vertex vertex, final List<String> labels, final Result row) {
    final LabelReplacements replacements = LabelReplacements.of(context);
    final Vertex current = replacements.resolve(vertex);
    final Schema schema = context.getDatabase().getSchema();
    final List<String> toRemove = new ArrayList<>();
    for (final String label : Labels.getLabels(current)) {
      if (labels.contains(label))
        continue;
      // a label a requested label inherits is kept: setLabels(n, ['Developer']) on a Developer EXTENDS Person node leaves it a Developer
      boolean impliedByRequested = false;
      for (final String requested : labels) {
        final DocumentType requestedType = schema.getTypeOrNull(requested);
        if (requestedType != null && requestedType.instanceOf(label)) {
          impliedByRequested = true;
          break;
        }
      }
      if (!impliedByRequested)
        toRemove.add(label);
    }
    Vertex live = toRemove.isEmpty() ? current : removeLabels(context, current, toRemove, row);
    return addLabels(context, live, labels, row);
  }
}
