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
package com.arcadedb.query.opencypher.traversal;

import com.arcadedb.database.Document;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.BooleanWrapperExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.IsNullExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.ParameterExpression;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * What a quantified group asks of each repetition, sorted by when the names it reads are known: the property maps and the {@code WHERE}
 * of its nodes and relationships, and the conjuncts of its own {@code WHERE} (#15593). For a walk from one of its ends:
 * <ul>
 *   <li>one that reads only the input row and what the repetition bound so far is judged while the repetition is matched, at the
 *   first node that has all of it, and prunes the walk;</li>
 *   <li>one that reads the end the walk goes to is judged when that end is reached, for every repetition, unless the input row binds
 *   that end already: then while the repetition is matched too;</li>
 *   <li>one that reads a name bound after the walk is not judged by it, but by {@link Postponed} on the finished row.</li>
 * </ul>
 * Elements are numbered in the order of the walk: node 0 is the one a repetition starts from, relationship {@code i} joins node {@code i}
 * and node {@code i + 1}. Immutable, so a cached plan can share it.
 */
public final class QuantifiedPathConditions {
  private static final Condition[] NONE = new Condition[0];

  /**
   * @param node         the node a property map entry is of, -1 when it is of a relationship or the condition is a {@code WHERE}
   * @param relationship the relationship a property map entry is of, or -1
   * @param property     the property of the entry, null for a {@code WHERE}
   * @param value        the value of the entry, not resolved
   * @param where        the predicate, null for an entry
   * @param position     the node of the repetition from which on every name of the repetition it reads is bound
   * @param readsGroup   whether it reads a name of the repetition
   */
  private record Condition(int node, int relationship, String property, Object value, BooleanExpression where, int position,
      boolean readsGroup) {
  }

  /** An entry of a property map that reads nothing the repetition binds: its value is resolved once per input row. */
  private record Entry(int node, int relationship, String property, Object value, boolean readsEnd) {
  }

  private final List<NodePattern>         nodes;
  private final List<RelationshipPattern> relationships;
  private final String                    endVariable;
  private final Entry[]                   entries;
  // Per node of a repetition, what is judged there: when the input row does not bind the end of the walk, and when it does
  private final Condition[][]             inTheWalk;
  private final Condition[][]             inTheWalkToABoundEnd;
  private final Condition[]               atTheEnd;
  private final Condition[]               afterTheWalk;
  // Per relationship, whether its WHERE reads nothing of the repetition but itself: then it is judged before its far node is loaded
  private final boolean[]                 judgedAlone;
  // Per node, an earlier node of the repetition with the same name, which it has to be, or -1
  private final int[]                     sameAs;
  private final double                    selectivity;
  private final Set<String>               namesOfPostponed;

  /**
   * @param nodes         the nodes of the pattern the group repeats, in the order of the walk
   * @param relationships its relationships, in the order of the walk
   * @param startVariable the variable of the node the walk starts from, or null
   * @param endVariable   the variable of the node the walk goes to, or null
   * @param boundLater    the names of the pattern that neither the input row nor the walk binds
   */
  private QuantifiedPathConditions(final QuantifiedPathPattern group, final List<NodePattern> nodes,
      final List<RelationshipPattern> relationships, final String startVariable, final String endVariable, final Set<String> boundLater) {
    this.nodes = nodes;
    this.relationships = relationships;
    this.endVariable = endVariable;
    this.judgedAlone = new boolean[relationships.size()];
    this.sameAs = new int[nodes.size()];

    final Map<String, Integer> positions = new HashMap<>();
    for (int i = 0; i < nodes.size(); i++) {
      sameAs[i] = -1;
      final String variable = nodes.get(i).getVariable();
      if (variable != null && !variable.isEmpty()) {
        final Integer earlier = positions.putIfAbsent(variable, i);
        if (earlier != null)
          sameAs[i] = earlier;
      }
      if (i > 0) {
        final String relationship = relationships.get(i - 1).getVariable();
        if (relationship != null && !relationship.isEmpty())
          positions.putIfAbsent(relationship, i);
      }
    }

    final Sorter sorter = new Sorter(positions, startVariable, boundLater);
    for (int i = 0; i < nodes.size(); i++) {
      final NodePattern node = nodes.get(i);
      if (node.hasProperties())
        for (final Map.Entry<String, Object> entry : node.getProperties().entrySet())
          sorter.addEntry(i, -1, entry.getKey(), entry.getValue());
      if (node.hasWhereExpression())
        sorter.addWhere(node.getWhereExpression(), i);
    }
    for (int i = 0; i < relationships.size(); i++) {
      final RelationshipPattern relationship = relationships.get(i);
      if (relationship.hasProperties())
        for (final Map.Entry<String, Object> entry : relationship.getProperties().entrySet())
          sorter.addEntry(-1, i, entry.getKey(), entry.getValue());
      if (relationship.hasWhereExpression()) {
        judgedAlone[i] = sorter.readsNothingButItself(relationship);
        if (!judgedAlone[i])
          sorter.addWhere(relationship.getWhereExpression(), i + 1);
      }
    }
    if (group.getInnerWhere() != null) {
      // In the order they are written, a condition may guard the one after it: one that can fail is not judged before the ones written
      // before it. None is judged where no relationship is walked yet
      int position = 1;
      for (final BooleanExpression conjunct : WhereClause.conjuncts(group.getInnerWhere()))
        position = sorter.addConjunct(conjunct, position);
    }

    this.entries = sorter.entries.toArray(new Entry[0]);
    this.inTheWalk = sorter.byPosition(false);
    this.inTheWalkToABoundEnd = sorter.byPosition(true);
    this.atTheEnd = sorter.atTheEnd.toArray(NONE);
    this.afterTheWalk = sorter.afterTheWalk.toArray(NONE);
    this.selectivity = sorter.selectivity;
    this.namesOfPostponed = Set.copyOf(sorter.namesOfPostponed);
  }

  /**
   * The conditions of {@code group} for a walk from {@code startVariable} to {@code endVariable}.
   *
   * @param backwards  whether the walk starts from the right end of the group
   * @param boundLater the names of the pattern that neither the input row nor the walk binds
   */
  public static QuantifiedPathConditions of(final QuantifiedPathPattern group, final boolean backwards, final String startVariable,
      final String endVariable, final Set<String> boundLater) {
    final List<NodePattern> nodes = group.getInnerPattern().getNodes();
    final List<RelationshipPattern> relationships = group.getInnerPattern().getRelationships();
    return new QuantifiedPathConditions(group, backwards ? nodes.reversed() : nodes, backwards ? relationships.reversed() : relationships,
        startVariable, endVariable, boundLater);
  }

  /** Puts each condition where it is judged. */
  private final class Sorter {
    private final Map<String, Integer> positions;
    private final String               startVariable;
    private final Set<String>          boundLater;
    private final List<Entry>          entries      = new ArrayList<>();
    private final List<Condition>      whileMatched = new ArrayList<>();
    private final List<Condition>      atTheEnd     = new ArrayList<>();
    private final List<Condition>      afterTheWalk = new ArrayList<>();
    private final Set<String>          namesOfPostponed = new HashSet<>();
    // Whether a conjunct of the WHERE of the group that is written before the next one waits for the end of the walk, or for after it
    private       boolean              oneWaitsForTheEnd;
    private       boolean              oneWaitsForAfterTheWalk;
    // Where the last of those that wait for the end is judged when the end is known from the start
    private       int                  positionOfTheLastAtTheEnd;
    private       double               selectivity  = 1;

    private Sorter(final Map<String, Integer> positions, final String startVariable, final Set<String> boundLater) {
      this.positions = positions;
      this.startVariable = startVariable;
      this.boundLater = boundLater;
    }

    private void addEntry(final int node, final int relationship, final String property, final Object value) {
      final CypherReferencedVariables reads = value instanceof Expression expression ? CypherReferencedVariables.freeOf(expression) : null;
      final boolean readsGroup = reads != null && reads.referencesAny(positions.keySet());
      if (reads != null && (readsGroup || readsBoundLater(reads)))
        add(new Condition(node, relationship, property, value, null, positionOf(reads, Math.max(node, relationship + 1)), readsGroup), reads);
      else {
        final boolean readsEnd = reads != null && readsEnd(reads);
        entries.add(new Entry(node, relationship, property, value, readsEnd));
        if (readsEnd)
          atTheEnd.add(new Condition(node, relationship, property, value, null, 0, false));
        else
          selectivity *= CONDITION_SELECTIVITY;
      }
    }

    /** @return the position it is judged at while the repetition is matched, {@code earliest} when it is not */
    private int addWhere(final BooleanExpression where, final int earliest) {
      final CypherReferencedVariables reads = CypherReferencedVariables.freeOf(where);
      final Condition condition = new Condition(-1, -1, null, null, where, positionOf(reads, earliest), reads.referencesAny(positions.keySet()));
      return add(condition, reads) ? condition.position() : earliest;
    }

    /** {@link #addWhere} for the next conjunct of the {@code WHERE} of the group. */
    private int addConjunct(final BooleanExpression conjunct, final int earliest) {
      final int judged = atTheEnd.size();
      final int postponed = afterTheWalk.size();
      int position = earliest;
      if (!oneWaitsForTheEnd && !oneWaitsForAfterTheWalk || cannotFail(conjunct, this::isRecord))
        position = addWhere(conjunct, earliest);
      else {
        final CypherReferencedVariables reads = CypherReferencedVariables.freeOf(conjunct);
        final Condition condition = new Condition(-1, -1, null, null, conjunct,
            positionOf(reads, Math.max(earliest, positionOfTheLastAtTheEnd)), true);
        if (oneWaitsForAfterTheWalk || readsBoundLater(reads))
          postpone(condition, reads);
        else
          atTheEnd.add(condition);
      }
      if (atTheEnd.size() > judged) {
        oneWaitsForTheEnd = true;
        positionOfTheLastAtTheEnd = Math.max(positionOfTheLastAtTheEnd, atTheEnd.getLast().position());
      }
      oneWaitsForAfterTheWalk |= afterTheWalk.size() > postponed;
      return position;
    }

    private void postpone(final Condition condition, final CypherReferencedVariables reads) {
      afterTheWalk.add(condition);
      for (final String name : boundLater)
        if (reads.referencesAny(Set.of(name)))
          namesOfPostponed.add(name);
    }

    private boolean add(final Condition condition, final CypherReferencedVariables reads) {
      if (readsBoundLater(reads))
        postpone(condition, reads);
      else if (readsEnd(reads))
        atTheEnd.add(condition);
      else {
        whileMatched.add(condition);
        selectivity *= CONDITION_SELECTIVITY;
        return true;
      }
      return false;
    }

    private boolean readsNothingButItself(final RelationshipPattern relationship) {
      final CypherReferencedVariables reads = CypherReferencedVariables.freeOf(relationship.getWhereExpression());
      if (readsBoundLater(reads) || readsEnd(reads))
        return false;
      for (final String name : positions.keySet())
        if (!name.equals(relationship.getVariable()) && reads.referencesAny(Set.of(name)))
          return false;
      selectivity *= CONDITION_SELECTIVITY;
      return true;
    }

    private boolean readsBoundLater(final CypherReferencedVariables reads) {
      return !boundLater.isEmpty() && reads.referencesAny(boundLater);
    }

    private boolean readsEnd(final CypherReferencedVariables reads) {
      return endVariable != null && reads.referencesAny(Set.of(endVariable));
    }

    private int positionOf(final CypherReferencedVariables reads, final int earliest) {
      int position = earliest;
      for (final Map.Entry<String, Integer> name : positions.entrySet())
        if (name.getValue() > position && reads.referencesAny(Set.of(name.getKey())))
          position = name.getValue();
      return position;
    }

    /** Whether a name is known to be a node or a relationship: another one may be a value that has no properties, which fails. */
    private boolean isRecord(final String name) {
      return positions.containsKey(name) || name.equals(startVariable) || name.equals(endVariable);
    }

    private Condition[][] byPosition(final boolean endIsBound) {
      final Condition[][] result = new Condition[nodes.size()][];
      for (int i = 0; i < result.length; i++) {
        final List<Condition> here = new ArrayList<>();
        for (final Condition condition : whileMatched)
          if (condition.position() == i)
            here.add(condition);
        if (endIsBound)
          for (final Condition condition : atTheEnd)
            // An entry that reads nothing of the repetition is among the ones resolved once for the row
            if (condition.position() == i && (condition.where() != null || condition.readsGroup()))
              here.add(condition);
        result[i] = here.toArray(NONE);
      }
      return result;
    }
  }

  /**
   * Whether a predicate compares nothing but names, properties of records, literals and parameters, which answers for any value.
   *
   * @param isRecord whether a name is known to be a node or a relationship
   */
  public static boolean cannotFail(final BooleanExpression predicate, final Predicate<String> isRecord) {
    if (predicate instanceof ComparisonExpression comparison)
      return cannotFail(comparison.getLeft(), isRecord) && cannotFail(comparison.getRight(), isRecord);
    if (predicate instanceof LogicalExpression logical)
      return cannotFail(logical.getLeft(), isRecord) && (logical.getRight() == null || cannotFail(logical.getRight(), isRecord));
    return predicate instanceof IsNullExpression isNull && cannotFail(isNull.getExpression(), isRecord);
  }

  private static boolean cannotFail(final Expression expression, final Predicate<String> isRecord) {
    return expression instanceof VariableExpression || expression instanceof LiteralExpression || expression instanceof ParameterExpression
        || expression instanceof PropertyAccessExpression property && isRecord.test(property.getVariableName())
        || expression instanceof BooleanWrapperExpression wrapper && cannotFail(wrapper.getBooleanExpression(), isRecord);
  }

  /** The share of the repetitions one condition is taken to let through. */
  private static final double CONDITION_SELECTIVITY = 0.1;

  /** The share of the repetitions that the conditions judged while they are matched let through, as an estimate. */
  public double getSelectivity() {
    return selectivity;
  }

  /** How many conditions the walk does not judge while it matches a repetition, and so walks on without. */
  public int unprunedConditions() {
    return atTheEnd.length + afterTheWalk.length;
  }

  /** Whether some condition is left to {@link #postponed}. */
  public boolean hasPostponed() {
    return afterTheWalk.length > 0;
  }

  /** The names bound after the walk that the conditions left to {@link #postponed} read. */
  public Set<String> getNamesOfPostponed() {
    return namesOfPostponed;
  }

  /**
   * The conditions left for the finished row.
   *
   * @param backwards         whether the walk these conditions are for starts from the right end of the group
   * @param nodeNames         the name each node of the group has its list on the row under, in written order
   * @param relationshipNames the name each relationship of the group has its list on the row under, in written order
   */
  public BooleanExpression postponed(final boolean backwards, final String[] nodeNames, final String[] relationshipNames) {
    return new Postponed(this, backwards, nodeNames, relationshipNames);
  }

  /** Whether {@code condition} is one {@link #postponed} made. */
  public static boolean arePostponed(final BooleanExpression condition) {
    return condition instanceof Postponed;
  }

  /** The conditions for one input row. Not thread-safe: it reuses the row the predicates read. */
  final class ForRow {
    private final CommandContext context;
    private final ResultInternal scope;
    private final Condition[][]  whileMatched;
    private final Condition[]    whenReached;
    private final Resolved[]     ofNodes;
    private final Resolved[]     ofRelationships;

    /** The resolved entries of one element, chained. */
    private record Resolved(String property, Object value, Resolved next) {
      private static boolean match(final Resolved first, final Document record) {
        for (Resolved entry = first; entry != null; entry = entry.next)
          if (!InlineProperties.matchesProperty(record, entry.property, entry.value))
            return false;
        return true;
      }
    }

    ForRow(final Result input, final boolean endIsBound, final CommandContext context) {
      this.context = context;
      this.scope = copyOf(input);
      this.whileMatched = endIsBound ? inTheWalkToABoundEnd : inTheWalk;
      this.whenReached = endIsBound ? NONE : atTheEnd;
      this.ofNodes = new Resolved[nodes.size()];
      this.ofRelationships = new Resolved[relationships.size()];
      for (final Entry entry : entries)
        if (endIsBound || !entry.readsEnd()) {
          final Resolved[] target = entry.node() >= 0 ? ofNodes : ofRelationships;
          final int index = Math.max(entry.node(), entry.relationship());
          target[index] = new Resolved(entry.property(), InlineProperties.resolve(entry.value(), input, context), target[index]);
        }
    }

    boolean relationshipHolds(final int index, final Document relationship) {
      return Resolved.match(ofRelationships[index], relationship);
    }

    boolean nodeHolds(final int index, final Document[] nodeRecords) {
      return Resolved.match(ofNodes[index], nodeRecords[index])
          && (sameAs[index] < 0 || nodeRecords[index].getIdentity().equals(nodeRecords[sameAs[index]].getIdentity()));
    }

    /** Judges what is known once the repetition has its first {@code position + 1} nodes. */
    boolean holdAt(final int position, final Document[] nodeRecords, final Document[] relationshipRecords) {
      final Condition[] conditions = whileMatched[position];
      if (conditions.length == 0)
        return true;
      bind(nodeRecords, relationshipRecords, position);
      return hold(conditions, nodeRecords, relationshipRecords);
    }

    boolean waitForTheEnd() {
      return whenReached.length > 0;
    }

    /** Judges a repetition of a walk that ends on {@code end}. */
    boolean holdAtTheEnd(final Document end, final Document[] nodeRecords, final Document[] relationshipRecords) {
      scope.setProperty(endVariable, end);
      bind(nodeRecords, relationshipRecords, nodeRecords.length - 1);
      return hold(whenReached, nodeRecords, relationshipRecords);
    }

    private void bind(final Document[] nodeRecords, final Document[] relationshipRecords, final int position) {
      for (int i = 0; i <= position; i++) {
        final String variable = nodes.get(i).getVariable();
        if (variable != null && !variable.isEmpty())
          scope.setProperty(variable, nodeRecords[i]);
        if (i > 0) {
          final String relationship = relationships.get(i - 1).getVariable();
          if (relationship != null && !relationship.isEmpty())
            scope.setProperty(relationship, relationshipRecords[i - 1]);
        }
      }
    }

    private boolean hold(final Condition[] conditions, final Document[] nodeRecords, final Document[] relationshipRecords) {
      for (final Condition condition : conditions)
        if (!holds(condition, condition.node() >= 0 ? nodeRecords[condition.node()] :
            condition.relationship() >= 0 ? relationshipRecords[condition.relationship()] : null, scope, context))
          return false;
      return true;
    }
  }

  /** Whether the {@code WHERE} of a relationship is judged on the relationship alone, before the node it leads to is loaded. */
  boolean isJudgedAlone(final int relationship) {
    return judgedAlone[relationship];
  }

  private static boolean holds(final Condition condition, final Document record, final Result scope, final CommandContext context) {
    return condition.where() != null ? condition.where().evaluate(scope, context) :
        InlineProperties.matchesProperty(record, condition.property(), InlineProperties.resolve(condition.value(), scope, context));
  }

  private static ResultInternal copyOf(final Result row) {
    final ResultInternal copy = new ResultInternal();
    for (final String property : row.getPropertyNames())
      copy.setProperty(property, row.getProperty(property));
    return copy;
  }

  /** The conditions that read a name bound after the walk, judged on the row that has it, repetition by repetition from the group's lists. */
  private static final class Postponed implements BooleanExpression {
    private final QuantifiedPathConditions conditions;
    private final boolean                  backwards;
    private final String[]                 nodeNames;
    private final String[]                 relationshipNames;

    private Postponed(final QuantifiedPathConditions conditions, final boolean backwards, final String[] nodeNames,
        final String[] relationshipNames) {
      this.conditions = conditions;
      this.backwards = backwards;
      this.nodeNames = nodeNames;
      this.relationshipNames = relationshipNames;
    }

    @Override
    public boolean evaluate(final Result row, final CommandContext context) {
      final int repetitions = row.<List<?>>getProperty(relationshipNames[0]).size();
      if (repetitions == 0)
        return true;
      final ResultInternal scope = copyOf(row);
      for (int i = 0; i < repetitions; i++) {
        // Under the names the query wrote: on the row they can be those of another group, whose lists they stay
        for (int node = 0; node < nodeNames.length; node++)
          bind(scope, conditions.nodes.get(node).getVariable(), row, nodeNames[written(node, nodeNames)], i);
        for (int hop = 0; hop < relationshipNames.length; hop++)
          bind(scope, conditions.relationships.get(hop).getVariable(), row, relationshipNames[written(hop, relationshipNames)], i);
        for (final Condition condition : conditions.afterTheWalk) {
          final Document record = condition.node() >= 0 ? element(row, nodeNames[written(condition.node(), nodeNames)], i) :
              condition.relationship() >= 0 ? element(row, relationshipNames[written(condition.relationship(), relationshipNames)], i) : null;
          if (!holds(condition, record, scope, context))
            return false;
        }
      }
      return true;
    }

    private static void bind(final ResultInternal scope, final String variable, final Result row, final String list, final int repetition) {
      if (variable != null && !variable.isEmpty())
        scope.setProperty(variable, element(row, list, repetition));
    }

    private int written(final int index, final String[] names) {
      return backwards ? names.length - 1 - index : index;
    }

    private static Document element(final Result row, final String name, final int repetition) {
      return (Document) row.<List<?>>getProperty(name).get(repetition);
    }

    @Override
    public String getText() {
      final StringBuilder text = new StringBuilder("each repetition: ");
      String separator = "";
      for (final Condition condition : conditions.afterTheWalk) {
        text.append(separator).append(condition.where() != null ? condition.where().getText() :
            condition.property() + " = " + (condition.value() instanceof Expression expression ? expression.getText() : condition.value()));
        separator = " AND ";
      }
      return text.toString();
    }
  }
}
