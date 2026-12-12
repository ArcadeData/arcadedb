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

import com.arcadedb.database.DocumentValidator;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.SetClause;
import com.arcadedb.query.opencypher.executor.CreatedReadonlyRecords;
import com.arcadedb.query.opencypher.executor.CypherValues;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.planner.CypherEagernessAnalyzer;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Property;
import com.arcadedb.schema.Schema;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Writes a {@code SET} onto a vertex that a {@code CREATE} or {@code MERGE} is about to save for the first time, so a
 * new node is written once (issue #8735). A {@code SET} that follows a save is a second write of the same record,
 * which grows it inside its page: every record after it moves, and the page's slot table is walked to fix the
 * offsets. That costs as much as the create itself for the small vertices a loader writes.
 * <p>
 * Only the shape that is the same wherever it runs is folded: {@code SET n.property = value}, {@code SET n = map} and
 * {@code SET n += map} items on a node the clause creates, whose value reads none of the variables the clause creates and
 * does not read the graph (no subquery, no pattern, issue #14943). The items write only the new nodes, so a value that reads
 * none of them is the same whichever items run before it (issue #12832) and before the node's first save as after it. A
 * dynamic key or an expression target keeps the
 * {@link SetClauseApplier} path.
 * <p>
 * A static label ({@code SET n:Extra}) on the node a MERGE creates is folded too, into the type the node is created with
 * (issue #13481): a label is a type, so the same write on the saved node creates it a second time under the composite type
 * and deletes the first record, with the index entries of both. Created under the composite type, the node is the one
 * {@code CREATE (n:L:Extra)} writes. Only a label that adds no property definition is folded (see {@link #withLabels}); a
 * dynamic label ({@code SET n:$(expr)}) is evaluated per row and keeps the applier path.
 * <p>
 * The map forms matter most (issue #11925): {@code CREATE (n:N) SET n = row} saved every node empty and gave it its
 * properties at commit, when the page already held hundreds of empty records. Almost no growth fit there, so nearly
 * every record was spilled into a chunk chain, each spill after walking the page's whole slot table.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class NewNodeSetFolding {
  private NewNodeSetFolding() {
  }

  /**
   * @param clause     the SET clause to fold, may be null
   * @param isTarget   whether a variable names a node the creating clause creates
   * @param unreadable the variables the creating clause creates, none of which a value may read
   * @param labels     whether a static label item can be folded: true for a node, false for a relationship, which has none
   */
  static boolean isFoldable(final SetClause clause, final Predicate<String> isTarget, final Collection<String> unreadable,
      final boolean labels) {
    if (clause == null || clause.isEmpty())
      return false;
    for (final SetClause.SetItem item : clause.getItems()) {
      if (item.getVariable() == null || !isTarget.test(item.getVariable()) || item.getKeyExpression() != null
          || item.getTargetExpression() != null)
        return false;
      if (item.getType() == SetClause.SetType.LABELS) {
        if (!labels || item.hasLabelExpressions() || item.getLabels() == null || item.getLabels().isEmpty())
          return false;
        continue;
      }
      if (item.getValueExpression() == null)
        return false;
      switch (item.getType()) {
      case PROPERTY -> {
        if (item.getProperty() == null)
          return false;
      }
      case REPLACE_MAP, MERGE_MAP -> {
      }
      default -> {
        return false;
      }
      }
      if (CypherReferencedVariables.of(item.getValueExpression()).referencesAny(unreadable))
        return false;
      // A value that reads the graph (a subquery, a pattern) sees which records exist when it runs: folded, it runs before the
      // node of its own row is saved and misses it (issue #14943)
      if (CypherEagernessAnalyzer.readsGraph(item.getValueExpression()))
        return false;
    }
    return true;
  }

  /**
   * The type a node created under {@code typeName} has once the label items of {@code items} are applied to it, and the number
   * of labels they add, as {@code SetClauseApplier} applies a static label item to the saved node: each item in turn, against
   * the node's own labels, a label the node already answers to (its own or an inherited one) adding nothing. The composite
   * types it needs are created as that write creates them.
   * <p>
   * {@code null} when a label the items add brings a property definition of its own (a type, a NOTNULL, a default): the other
   * items are then checked, converted and defaulted against the type the node has at that point of the SET, which is the
   * pattern's until the label is written, so the node is created under the pattern's type and the SET applied to it after.
   */
  static FoldedType withLabels(final Schema schema, final String typeName, final List<SetClause.SetItem> items) {
    String current = typeName;
    int added = 0;
    for (final SetClause.SetItem item : items) {
      if (item.getType() != SetClause.SetType.LABELS)
        continue;
      final DocumentType type = schema.getType(current);
      final List<String> allLabels = new ArrayList<>(Labels.getOwnLabels(type));
      int newLabels = 0;
      for (final String label : item.getLabels())
        if (!type.instanceOf(label) && !allLabels.contains(label)) {
          allLabels.add(Labels.requireUsableLabelName(label, "a label in SET"));
          ++newLabels;
        }
      if (newLabels == 0)
        continue;
      current = Labels.ensureCompositeType(schema, allLabels);
      added += newLabels;
    }
    if (added > 0) {
      // Every property the final type knows must be one the pattern's type knows already, the same definition
      final DocumentType base = schema.getType(typeName);
      for (final Property property : schema.getType(current).getPolymorphicProperties())
        if (base.getPolymorphicPropertyIfExists(property.getName()) != property)
          return null;
    }
    return new FoldedType(current, added);
  }

  /** What {@link #withLabels} answers: the type to create the node under, and the labels the SET items add. */
  record FoldedType(String typeName, int labelsAdded) {
  }

  /**
   * Whether a record of {@code type} is given a default value for a property it is created without. A SET folded into the
   * first save is applied before the defaults are filled in, so it would keep a default that the same SET applied to the saved
   * record removes ({@code SET n = map} without the property, {@code SET n.p = null}): for such a type the items are applied
   * after the first save instead, as the SET step applies them.
   */
  static boolean fillsDefaults(final DocumentType type) {
    return type != null && !type.getPolymorphicPropertiesWithDefaultDefined().isEmpty();
  }

  /**
   * Applies {@code items} to a vertex the creating clause is about to save, and saves it. On a type that fills default values
   * ({@link #fillsDefaults}) the vertex is saved first and the items are applied to the saved record, so the defaults a SET
   * replaces or removes are gone as they are when the SET step applies it.
   *
   * <p>
   * A vertex a before-create listener refused is left with no identity, which is how the caller tells it. On a type that fills
   * default values it is not saved a second time: the second save of a record with no identity is another create, which asked the
   * listeners again (issue #14698).
   *
   * @return the number of properties the items count as set
   */
  static int applyAndSave(final List<SetClause.SetItem> items, final MutableVertex vertex, final Result result,
      final ExpressionEvaluator evaluator, final CommandContext context) {
    if (!fillsDefaults(vertex.getType())) {
      final int counted = apply(items, vertex, result, evaluator, context);
      vertex.save();
      return counted;
    }
    vertex.save();
    if (vertex.getIdentity() == null)
      return 0;
    // The second save completes the creation, so a READONLY property it gives a value to is allowed as it is when the SET is folded
    // into the first save (issue #14551)
    final CreatedReadonlyRecords created = CreatedReadonlyRecords.of(context);
    created.register(vertex);
    final int counted = apply(items, vertex, result, evaluator, context);
    try (final DocumentValidator.ReadonlyDeferral ignored = created.completing(vertex)) {
      vertex.save();
    }
    return counted;
  }

  /**
   * Applies {@code items} to a vertex that has not been saved yet, as {@link SetClauseApplier} would apply them to the
   * saved one: every value is evaluated and checked before any is assigned, which {@link #isFoldable} makes the same as
   * evaluating each after the items before it, and the statistic counts what the applier
   * counts: an assignment, the removal of a property the node held, and for {@code SET n = map} every property of the
   * node the map does not set again.
   *
   * @return the number of properties the items count as set
   */
  static int apply(final List<SetClause.SetItem> items, final MutableVertex vertex, final Result result,
      final ExpressionEvaluator evaluator, final CommandContext context) {
    return apply(items, vertex.getType(), new PropertyTarget() {
      @Override
      public boolean has(final String property) {
        return vertex.has(property);
      }

      @Override
      public void set(final String property, final Object value) {
        vertex.set(property, value);
      }

      @Override
      public void remove(final String property) {
        vertex.remove(property);
      }

      @Override
      public Set<String> names() {
        return vertex.getPropertyNames();
      }
    }, result, evaluator, context);
  }

  /**
   * Applies {@code items} to the properties a relationship is about to be created with, as {@link #apply(List, MutableVertex,
   * Result, ExpressionEvaluator, CommandContext)} applies them to a vertex: the relationship is then created once with all of
   * them, instead of created with its pattern's properties and written again by the SET.
   *
   * @param type       the type of the relationship, whose NOTNULL properties refuse a null (issue #13227)
   * @param properties the pattern's properties, changed in place
   *
   * @return the number of properties the items count as set
   */
  static int apply(final List<SetClause.SetItem> items, final DocumentType type, final Map<String, Object> properties,
      final Result result, final ExpressionEvaluator evaluator, final CommandContext context) {
    return apply(items, type, new PropertyTarget() {
      @Override
      public boolean has(final String property) {
        return properties.containsKey(property);
      }

      @Override
      public void set(final String property, final Object value) {
        properties.put(property, value);
      }

      @Override
      public void remove(final String property) {
        properties.remove(property);
      }

      @Override
      public Set<String> names() {
        return properties.keySet();
      }
    }, result, evaluator, context);
  }

  /** What a SET writes to: the vertex about to be saved, or the properties a relationship is about to be created with. */
  private interface PropertyTarget {
    boolean has(String property);

    void set(String property, Object value);

    void remove(String property);

    Set<String> names();
  }

  private static int apply(final List<SetClause.SetItem> items, final DocumentType type, final PropertyTarget target,
      final Result result, final ExpressionEvaluator evaluator, final CommandContext context) {
    final Object[] values = new Object[items.size()];
    for (int i = 0; i < values.length; i++) {
      final SetClause.SetItem item = items.get(i);
      // A label is the type the node was created with (withLabels)
      if (item.getType() == SetClause.SetType.LABELS)
        continue;
      final Object value = evaluator.evaluate(item.getValueExpression(), result, context);
      values[i] = switch (item.getType()) {
        case PROPERTY -> CypherValues.coerceAndValidatePropertyValue(value, item.getProperty(), item.getValueExpression());
        case REPLACE_MAP -> SetClauseApplier.toPropertyMap(value, "=", item.getValueExpression());
        default -> SetClauseApplier.toPropertyMap(value, "+=", item.getValueExpression());
      };
      // A null written to a NOTNULL property is refused before any item is assigned, as SetClauseApplier refuses it: the
      // null removes the property or is never stored, so the validator would not see it (issue #13227)
      if (item.getType() == SetClause.SetType.PROPERTY) {
        if (values[i] == null)
          DocumentValidator.requireNullAllowed(type, item.getProperty(), null);
      } else
        SetClauseApplier.requireNullsAllowed(type, asPropertyMap(values[i]), null);
    }

    int counted = 0;
    for (int i = 0; i < values.length; i++) {
      final SetClause.SetItem item = items.get(i);
      switch (item.getType()) {
      case LABELS -> {
      }
      case PROPERTY -> counted += setOrRemove(target, item.getProperty(), values[i]);
      case REPLACE_MAP -> counted += replaceMap(target, asPropertyMap(values[i]));
      default -> counted += mergeMap(target, asPropertyMap(values[i]));
      }
    }
    return counted;
  }

  private static int setOrRemove(final PropertyTarget target, final String property, final Object value) {
    if (value != null) {
      target.set(property, value);
      return 1;
    }
    if (!target.has(property))
      return 0;
    target.remove(property);
    return 1;
  }

  /** {@code SET n = map}, as {@code SetClauseApplier.applyReplaceMap} writes it. A null map is a no-op. */
  private static int replaceMap(final PropertyTarget target, final Map<String, Object> map) {
    if (map == null)
      return 0;
    final Set<String> existing = new HashSet<>(target.names());
    for (final String property : existing)
      if (!MutableDocument.isReservedName(property))
        target.remove(property);

    int counted = 0;
    for (final Map.Entry<String, Object> entry : map.entrySet())
      if (entry.getValue() != null) {
        target.set(entry.getKey(), entry.getValue());
        ++counted;
      }
    return counted + CypherStatisticsHelper.countRemovedProperties(existing, map);
  }

  /** {@code SET n += map}, as {@code SetClauseApplier.applyMergeMap} writes it. A null map is a no-op. */
  private static int mergeMap(final PropertyTarget target, final Map<String, Object> map) {
    if (map == null)
      return 0;
    int counted = 0;
    for (final Map.Entry<String, Object> entry : map.entrySet())
      counted += setOrRemove(target, entry.getKey(), entry.getValue());
    return counted;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> asPropertyMap(final Object value) {
    return (Map<String, Object>) value;
  }
}
