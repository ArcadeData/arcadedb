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

import com.arcadedb.database.Document;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.BooleanWrapperExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.ParameterExpression;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.StringMatchExpression;
import com.arcadedb.query.opencypher.executor.operators.InListValues;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexRangeScan;
import com.arcadedb.query.opencypher.optimizer.statistics.CostModel;
import com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider;
import com.arcadedb.query.opencypher.parser.CypherASTBuilder;
import com.arcadedb.query.opencypher.query.WithoutKeyIndexes;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.SelectExecutionPlanner;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Decides whether a single-hop relationship pattern can be driven from the index of its relationship type, and with which seek,
 * for both planners: the step-by-step one ({@code CypherExecutionPlan}, {@code MatchEdgeByIndexStep}) and the cost-based one
 * ({@code CypherOptimizer}, {@code EdgeIndexSeek}). One definition, so every spelling of the same lookup reaches the same seek
 * whichever planner takes the statement (issue #11481):
 * <ul>
 * <li>the key predicates come from the {@code WHERE} clause AND from the relationship's inline property map, {@code [e:T {uuid: $u}]}
 * being the equality it stands for;</li>
 * <li>a union of types, {@code [e:A|B]}, is one seek per type, each with its own index, and is refused when one of the types has none
 * (that type would have to be scanned);</li>
 * <li>an endpoint may carry labels and inline properties, which the seek checks on the vertices of each edge it finds instead of
 * anchoring the plan on a scan of the label.</li>
 * </ul>
 * The predicates a seek is built from are a superset filter: the {@code WHERE} clause is still evaluated above it, and the inline
 * maps are checked by the seek on each edge and endpoint, so a seek never lets through a row the scan would have rejected.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class EdgeIndexSeedPlanner {
  /** The share of a type a range is taken to hold when it is bounded on both sides, and on one. */
  private static final double CLOSED_RANGE_SELECTIVITY = 0.1;
  private static final double OPEN_RANGE_SELECTIVITY   = 0.3;
  /** The values a list parameter is taken to hold. */
  private static final long   WHOLE_LIST_KEYS          = 10L;
  /** Which seek to prefer when nothing tells how many edges they find: one edge at most, the longest prefix, the narrower index. */
  private static final Comparator<KeySeek> BY_SHAPE = Comparator.comparing((KeySeek candidate) -> !candidate.seek().exact())
      .thenComparingInt(candidate -> -candidate.seek().propertyNames().length).thenComparingInt(KeySeek::keySize);

  /**
   * One bound the {@code WHERE} clause puts on a property of the relationship: a comparison, or a {@code STARTS WITH}, whose prefix
   * bounds the keys on both sides.
   */
  public record RangeBoundExpr(Expression value, boolean lower, boolean inclusive, boolean prefix) {
  }

  /** The order a range seek has to return its edges in. */
  public enum RangeOrder {
    /** Any: nothing relies on the order of the keys. */
    ANY,
    /** The statement's {@code ORDER BY} is answered by the order of the keys, with no sort above (issue #15654). */
    ASCENDING, DESCENDING
  }

  /**
   * One seek over the index of one relationship type: an equality / {@code IN}-list seek of a full key or of a leading prefix, or a
   * range seek (a comparison, a {@code STARTS WITH}) on the leading column of an ordered index (issue #15654).
   *
   * @param propertyNames the leading index columns the predicates cover, in key order
   * @param keyValues     one per column: an {@link Expression} for an equality, an {@link InListValues} for a list; none for a range
   * @param exact         the index is unique and every column of its key is pinned to values: at most one edge per value
   * @param rangeBounds   the bounds of a range seek, null for a seek of keys
   * @param rangeOrder    the order a range seek returns its edges in
   * @param alternatives  seeks over other indexes of the type, each of which finds every edge the predicates keep: an execution
   *                      reads the one with the fewest entries (issues #16308 and #16410)
   */
  public record TypeSeek(String edgeType, String indexName, String[] propertyNames, Object[] keyValues, boolean exact,
      List<RangeBoundExpr> rangeBounds, RangeOrder rangeOrder, List<TypeSeek> alternatives) {
    public TypeSeek(final String edgeType, final String indexName, final String[] propertyNames, final Object[] keyValues,
        final boolean exact) {
      this(edgeType, indexName, propertyNames, keyValues, exact, null, RangeOrder.ANY, List.of());
    }

    TypeSeek withAlternatives(final List<TypeSeek> alternatives) {
      return new TypeSeek(edgeType, indexName, propertyNames, keyValues, exact, rangeBounds, rangeOrder, alternatives);
    }

    public boolean isRange() {
      return rangeBounds != null;
    }

    /** This range seek with its edges returned in the order of the keys, or in the reverse one: of its own index, no other. */
    public TypeSeek inKeyOrder(final boolean ascending) {
      return new TypeSeek(edgeType, indexName, propertyNames, keyValues, exact, rangeBounds,
          ascending ? RangeOrder.ASCENDING : RangeOrder.DESCENDING, List.of());
    }

    /** How many seek keys the values make at most: the product of the per-column value counts, 1 for a range. */
    public long keyCount() {
      long count = 1;
      for (final Object value : keyValues)
        count *= keyValuesOf(value).size();
      return count;
    }
  }

  /** What an endpoint of the pattern asks of the vertex the seek binds it to: its labels and its inline properties. */
  public record EndpointFilter(List<String> labels, boolean disjunction, Map<String, Object> properties) {
    public static final EndpointFilter NONE = new EndpointFilter(List.of(), false, Map.of());

    public static EndpointFilter of(final NodePattern node) {
      final List<String> labels = node.hasLabels() ? node.getLabels() : List.of();
      final Map<String, Object> properties = node.hasProperties() ? node.getProperties() : Map.of();
      return labels.isEmpty() && properties.isEmpty() ? NONE : new EndpointFilter(labels, node.isLabelDisjunction(), properties);
    }

    public static EndpointFilter ofLabels(final List<String> labels, final boolean disjunction) {
      return labels == null || labels.isEmpty() ? NONE : new EndpointFilter(labels, disjunction, Map.of());
    }

    public boolean isEmpty() {
      return labels.isEmpty() && properties.isEmpty();
    }

    public boolean matches(final Vertex vertex, final Result row, final CommandContext context) {
      if (!labels.isEmpty() && !Labels.matches(vertex, labels, disjunction))
        return false;
      return properties.isEmpty() || InlineProperties.matches(vertex, properties, row, context);
    }
  }

  private EdgeIndexSeedPlanner() {
  }

  /**
   * Whether an inline property map can be checked by a seek that has no row: every value a literal, a parameter or another
   * row-independent value. A value that reads a variable belongs to a plan that binds it first.
   */
  public static boolean isRowIndependent(final Map<String, Object> properties) {
    if (properties != null)
      for (final Object value : properties.values())
        if (!RowIndependentValues.isSeekable(value))
          return false;
    return true;
  }

  /**
   * Adds the entries of a relationship's inline property map to the key predicates, each as the equality it stands for. An entry
   * already pinned by the {@code WHERE} clause keeps the value with fewer candidates.
   */
  public static void collectInlinePredicates(final Map<String, Object> properties, final Map<String, Object> predicates) {
    if (properties == null)
      return;
    for (final Map.Entry<String, Object> entry : properties.entrySet()) {
      final Expression value = asExpression(entry.getValue());
      if (value != null && RowIndependentValues.isRowIndependent(value))
        addPredicate(predicates, entry.getKey(), value);
    }
  }

  /**
   * Collects the predicates on the edge variable that can seed an index seek, keyed by property: the value each property is pinned
   * to, as the {@link Expression} of an {@code edgeVar.property = <value>} equality (or reversed) or as the {@link InListValues} of
   * an {@code edgeVar.property IN [...]}. The two are kept apart even for a one-element list, since that element may be a parameter
   * standing for a whole list ({@code IN $ids}), which the seek expands into one key per element where an equality would seek the
   * list as a single key. Only row-independent values qualify, see {@link RowIndependentValues}; a value that would need the current
   * row cannot seed a static lookup, so its predicate is left out and the optimization simply does not apply to it.
   * <p>
   * An {@code AND} contributes both sides; when both pin the same property the one with fewer values is kept, as either already
   * bounds the rows. An {@code OR} contributes a property only when <em>both</em> sides pin it, as the union of the two sides'
   * values: a row satisfying the disjunction takes one of its sides' values, so the union is a superset - whereas a property pinned
   * on one side only bounds nothing about rows from the other. {@code (t.k = 'a' OR t.k = 'b')} therefore seeds the same two-key
   * seek as {@code t.k IN ['a', 'b']}.
   */
  public static void collectWherePredicates(final String edgeVar, final BooleanExpression expression,
      final Map<String, Object> predicates) {
    if (expression == null)
      return;

    if (expression instanceof BooleanWrapperExpression wrapper) {
      collectWherePredicates(edgeVar, wrapper.getBooleanExpression(), predicates);
      return;
    }
    if (expression instanceof LogicalExpression logical) {
      if (logical.getOperator() == LogicalExpression.Operator.AND) {
        collectWherePredicates(edgeVar, logical.getLeft(), predicates);
        collectWherePredicates(edgeVar, logical.getRight(), predicates);
      } else if (logical.getOperator() == LogicalExpression.Operator.OR) {
        final Map<String, Object> left = new LinkedHashMap<>();
        final Map<String, Object> right = new LinkedHashMap<>();
        collectWherePredicates(edgeVar, logical.getLeft(), left);
        collectWherePredicates(edgeVar, logical.getRight(), right);
        for (final Map.Entry<String, Object> entry : left.entrySet()) {
          final Object otherSide = right.get(entry.getKey());
          if (otherSide == null)
            continue;
          final List<Expression> union = new ArrayList<>(keyValuesOf(entry.getValue()));
          union.addAll(keyValuesOf(otherSide));
          addPredicate(predicates, entry.getKey(), new InListValues(union));
        }
      }
      return;
    }

    if (expression instanceof InExpression inExpr) {
      // No negated form to decline: Cypher has no NOT IN operator. The negation is written NOT x IN list and
      // parses as a TernaryLogicalExpression(NOT) around this node, which this walk has no branch for.
      if (!(inExpr.getExpression() instanceof PropertyAccessExpression prop) || !edgeVar.equals(prop.getVariableName()))
        return;
      List<Expression> list = inExpr.getList();
      // A list literal (x IN [a, b, c]) is parsed as a single ListExpression element: unwrap it to its values.
      final boolean literal = list != null && list.size() == 1 && list.getFirst() instanceof ListExpression;
      if (literal)
        list = ((ListExpression) list.getFirst()).getElements();
      if (list == null || list.isEmpty())
        return;
      for (final Expression element : list)
        if (!RowIndependentValues.isRowIndependent(element))
          return;
      addPredicate(predicates, prop.getPropertyName(), new InListValues(list, Collections.emptySet(),
          // IN $ids is a list of a length the plan does not know, IN [$id] one value
          literal || list.size() != 1 ? Collections.emptySet() : Collections.singleton(list.getFirst())));
      return;
    }

    if (!(expression instanceof ComparisonExpression comparison)
        || comparison.getOperator() != ComparisonExpression.Operator.EQUALS)
      return;

    final Expression left = comparison.getLeft();
    final Expression right = comparison.getRight();
    if (left instanceof PropertyAccessExpression prop && edgeVar.equals(prop.getVariableName())
        && RowIndependentValues.isRowIndependent(right))
      addPredicate(predicates, prop.getPropertyName(), right);
    else if (right instanceof PropertyAccessExpression prop && edgeVar.equals(prop.getVariableName())
        && RowIndependentValues.isRowIndependent(left))
      addPredicate(predicates, prop.getPropertyName(), left);
  }

  /**
   * Collects the bounds the top-level conjuncts of {@code expression} put on a property of {@code edgeVar}: {@code >}, {@code >=},
   * {@code <}, {@code <=} on either side and {@code STARTS WITH}, with a value that needs no row.
   */
  public static void collectWhereRangePredicates(final String edgeVar, final BooleanExpression expression,
      final Map<String, List<RangeBoundExpr>> rangePredicates) {
    if (expression == null || edgeVar == null)
      return;

    if (expression instanceof BooleanWrapperExpression wrapper)
      collectWhereRangePredicates(edgeVar, wrapper.getBooleanExpression(), rangePredicates);
    else if (expression instanceof LogicalExpression logical) {
      if (logical.getOperator() == LogicalExpression.Operator.AND) {
        collectWhereRangePredicates(edgeVar, logical.getLeft(), rangePredicates);
        collectWhereRangePredicates(edgeVar, logical.getRight(), rangePredicates);
      }
    } else if (expression instanceof StringMatchExpression match) {
      if (match.getMatchType() == StringMatchExpression.MatchType.STARTS_WITH)
        addRangeBound(edgeVar, match.getExpression(), match.getPattern(), true, true, true, rangePredicates);
    } else if (expression instanceof ComparisonExpression comparison) {
      final Expression left = comparison.getLeft();
      final Expression right = comparison.getRight();
      switch (comparison.getOperator()) {
      case GREATER_THAN, GREATER_THAN_OR_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL -> {
        final boolean greater = comparison.getOperator() == ComparisonExpression.Operator.GREATER_THAN
            || comparison.getOperator() == ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL;
        final boolean inclusive = comparison.getOperator() == ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL
            || comparison.getOperator() == ComparisonExpression.Operator.LESS_THAN_OR_EQUAL;
        // 5 < r.k bounds r.k from below, as r.k > 5 does
        if (!addRangeBound(edgeVar, left, right, greater, inclusive, false, rangePredicates))
          addRangeBound(edgeVar, right, left, !greater, inclusive, false, rangePredicates);
      }
      default -> {
        // an equality is a key, and <> bounds nothing
      }
      }
    }
  }

  private static boolean addRangeBound(final String edgeVar, final Expression property, final Expression value, final boolean lower,
      final boolean inclusive, final boolean prefix, final Map<String, List<RangeBoundExpr>> rangePredicates) {
    if (!(property instanceof PropertyAccessExpression access) || !edgeVar.equals(access.getVariableName()) || value == null
        || !RowIndependentValues.isRowIndependent(value))
      return false;
    rangePredicates.computeIfAbsent(access.getPropertyName(), k -> new ArrayList<>(2))
        .add(new RangeBoundExpr(value, lower, inclusive, prefix));
    return true;
  }

  /**
   * The seeks that answer a relationship of {@code typeNames} pinned by {@code predicates}: one per type, over the index whose leading
   * key columns, pinned by the predicates, are estimated to find the fewest edges (issue #16410). A complete key is an exact lookup, a
   * prefix walks the contiguous range of the ordered index sharing it. The other indexes the predicates seek are the alternatives of
   * the seek, as the estimate is an average over the keys and the values may not be average. A type whose indexes no equality seeks is
   * sought by a range of {@code rangePredicates} (issue #15654). Polymorphic, as node patterns are (issue #7021):
   * an index declared on a parent type is inherited by this one, and {@code MatchEdgeByIndexStep} filters an inherited index's cursor
   * back down to the type.
   * <p>
   * A type that does not exist matches nothing and needs no seek; a type that is a subtype of another type of the union is already
   * answered by that one's seek, which returns it, and is left out so its edges are not returned twice.
   *
   * @param statistics estimates the edges a key of an index finds, asked only when several indexes of a type compete
   *
   * @return the seeks, or null when no type exists or one of them has no index the predicates can seek
   */
  public static List<TypeSeek> planSeeks(final Schema schema, final List<String> typeNames, final Map<String, Object> predicates,
      final Map<String, List<RangeBoundExpr>> rangePredicates, final StatisticsProvider statistics) {
    if (typeNames == null || typeNames.isEmpty() || (predicates.isEmpty() && rangePredicates.isEmpty()))
      return null;

    final List<EdgeType> types = new ArrayList<>(typeNames.size());
    for (final String typeName : typeNames) {
      final DocumentType type = schema.getTypeOrNull(typeName);
      if (type == null)
        continue;
      if (!(type instanceof EdgeType edgeType))
        // A vertex or document type named in a relationship pattern: not a shape this seek answers
        return null;
      if (!types.contains(edgeType))
        types.add(edgeType);
    }

    final List<TypeSeek> seeks = new ArrayList<>(types.size());
    for (final EdgeType type : types) {
      if (coveredByAnother(type, types))
        continue;
      // The one to prefer first
      final List<TypeSeek> candidates = planKeySeeks(type, predicates, statistics);
      // One edge at most is not to be improved on
      if (candidates.isEmpty() || !candidates.getFirst().exact())
        candidates.addAll(planRangeSeeks(type, rangePredicates));
      if (candidates.isEmpty())
        return null;
      // Which one has the fewest entries depends on the values, and the plan is kept for others: the step asks when it runs
      final TypeSeek seek = candidates.removeFirst();
      seeks.add(candidates.isEmpty() ? seek : seek.withAlternatives(List.copyOf(candidates)));
    }
    return seeks.isEmpty() ? null : seeks;
  }

  /** The rows a set of seeks is estimated to return out of the edges of their types. */
  public static long estimateRows(final List<TypeSeek> seeks, final StatisticsProvider statistics) {
    long rows = 0;
    for (final TypeSeek seek : seeks) {
      if (seek.isRange()) {
        // A guess, a fixed share of the type, as the range of a node index is costed: the bounds are known when the plan runs
        final double selectivity = isClosed(seek.rangeBounds()) ? CLOSED_RANGE_SELECTIVITY : OPEN_RANGE_SELECTIVITY;
        rows += Math.max(1L, (long) (statistics.getCardinality(seek.edgeType()) * selectivity));
        continue;
      }
      final long keys = seek.keyCount();
      // A unique key resolves one edge per value; otherwise as many as a key holds in the index, as a node index seek is costed
      rows += seek.exact() ? keys : CostModel.saturatingCardinalityProduct(keys, statistics.estimateRowsPerKey(seek.indexName(),
          seek.propertyNames().length, statistics.getCardinality(seek.edgeType())));
    }
    return Math.max(1, rows);
  }

  private static boolean coveredByAnother(final EdgeType type, final List<EdgeType> types) {
    for (final EdgeType other : types)
      if (other != type && type.instanceOf(other.getName()))
        return true;
    return false;
  }

  /** An index the predicates seek by {@code seek}, whose key has {@code keySize} columns. */
  private record KeySeek(TypeSeek seek, TypeIndex index, int keySize) {
    /**
     * Whether {@code other} finds no fewer edges whatever the values are, as it pins the same columns or some of them, and takes no
     * fewer lookups: a column more with a list of values multiplies the keys, each looked up on its own.
     */
    boolean covers(final KeySeek other) {
      return seek.keyCount() <= other.seek.keyCount()
          && Arrays.asList(seek.propertyNames()).containsAll(Arrays.asList(other.seek.propertyNames()));
    }
  }

  /**
   * The equality and {@code IN}-list seeks of the indexes of the type, the one estimated to find the fewest edges first (issue #16410);
   * that one alone when it finds one edge at most. Left out: an index that finds no fewer edges than another whatever the values are.
   */
  private static List<TypeSeek> planKeySeeks(final EdgeType type, final Map<String, Object> predicates,
      final StatisticsProvider statistics) {
    final List<TypeSeek> seeks = new ArrayList<>(2);
    if (predicates.isEmpty())
      return seeks;

    final List<KeySeek> found = new ArrayList<>(2);
    // no key index on the last attempt of a statement whose index kept going away (issue #15397): the edges are scanned
    for (final TypeIndex index : WithoutKeyIndexes.filterReadyForQueries(type.getAllIndexes(true))) {
      try {
        if (index.getType() != Schema.INDEX_TYPE.LSM_TREE)
          continue; // a full-text or vector index does not answer an equality on its key
        final List<String> keyProps = index.getPropertyNames();
        int prefix = 0;
        while (prefix < keyProps.size() && predicates.containsKey(keyProps.get(prefix)))
          prefix++;
        if (prefix == 0)
          continue;
        // a prefix seek needs the range cursor, and an entry for every edge that holds the values
        if (prefix < keyProps.size() && (!index.supportsOrderedIterations() || !index.prefixReachesEveryRecord(prefix)))
          continue;
        found.add(new KeySeek(keySeek(type, index, keyProps, prefix, predicates), index, keyProps.size()));
      } catch (final IndexException e) {
        // dropped or rebuilt by a concurrent DDL while being read: not a candidate (issue #8918)
      }
    }
    if (found.isEmpty())
      return seeks;

    found.sort(BY_SHAPE);
    if (found.getFirst().seek().exact()) {
      seeks.add(found.getFirst().seek());
      return seeks;
    }

    // An index that covers another is before it: a longer prefix, or the same columns in a narrower index
    final List<KeySeek> candidates = new ArrayList<>(found.size());
    for (final KeySeek candidate : found) {
      boolean covered = false;
      for (int i = 0; i < candidates.size() && !covered; i++)
        covered = candidates.get(i).covers(candidate);
      if (!covered)
        candidates.add(candidate);
    }

    int best = 0;
    if (candidates.size() > 1) {
      long fewest = Long.MAX_VALUE;
      for (int i = 0; i < candidates.size(); i++) {
        final long rows = entriesRead(candidates.get(i), statistics);
        if (rows < fewest) {
          fewest = rows;
          best = i;
        }
      }
    }
    seeks.add(candidates.get(best).seek());
    for (int i = 0; i < candidates.size(); i++)
      if (i != best)
        seeks.add(candidates.get(i).seek());
    return seeks;
  }

  private static TypeSeek keySeek(final EdgeType type, final TypeIndex index, final List<String> keyProps, final int prefix,
      final Map<String, Object> predicates) {
    final String[] propertyNames = new String[prefix];
    final Object[] keyValues = new Object[prefix];
    boolean equalities = true;
    for (int i = 0; i < prefix; i++) {
      propertyNames[i] = keyProps.get(i);
      keyValues[i] = predicates.get(propertyNames[i]);
      equalities &= !(keyValues[i] instanceof InListValues);
    }
    final boolean exact = index.isUnique() && prefix == keyProps.size() && equalities;
    return new TypeSeek(type.getName(), index.getName(), propertyNames, keyValues, exact);
  }

  /** The entries a seek is estimated to read: of the type its index is declared on, which a sub-type inherits whole. */
  private static long entriesRead(final KeySeek candidate, final StatisticsProvider statistics) {
    final TypeSeek seek = candidate.seek();
    long keys = 1L;
    for (final Object value : seek.keyValues())
      // the length of a list parameter is known when the plan runs: it is taken for a handful of values, as a list of ids is
      keys = CostModel.saturatingCardinalityProduct(keys,
          value instanceof InListValues list && list.getValues().size() == 1 && list.isWholeList(list.getValues().getFirst()) ?
              WHOLE_LIST_KEYS :
              keyValuesOf(value).size());
    return CostModel.saturatingCardinalityProduct(keys, statistics.estimateRowsPerKey(seek.indexName(),
        seek.propertyNames().length, statistics.indexedRecords(candidate.index(), Long.MAX_VALUE)));
  }

  /**
   * The seeks of the ranges {@code rangePredicates} put on the leading column of the ordered indexes of the type, one per column, none
   * when they bound none. First the one to prefer when nothing tells their sizes: a column bounded on both sides, then the narrower
   * index. Left out: an index whose keys are in another order than the values, or of a kind no bound is one of, and one that does not
   * hold every edge with a value in its leading column.
   */
  private static List<TypeSeek> planRangeSeeks(final EdgeType type, final Map<String, List<RangeBoundExpr>> rangePredicates) {
    if (rangePredicates.isEmpty())
      return List.of();
    // The narrowest index of each bounded column
    final Map<String, TypeSeek> ranges = new LinkedHashMap<>();
    final Map<String, Integer> keySizes = new HashMap<>();
    TypeSeek best = null;

    for (final TypeIndex index : WithoutKeyIndexes.filterReadyForQueries(type.getAllIndexes(true))) {
      try {
        final List<String> key = index.getPropertyNamesIfExactKeyLookup();
        if (key == null || key.isEmpty() || !rangePredicates.containsKey(key.getFirst()) || !index.supportsOrderedIterations()
            || !index.prefixReachesEveryRecord(1) || SelectExecutionPlanner.keysOrderOtherThanValues(index)
            || !NodeIndexRangeScan.isRangeKey(index))
          continue;
        final String property = key.getFirst();
        final Integer keySize = keySizes.get(property);
        if (keySize != null && keySize <= key.size())
          continue;
        final TypeSeek range = new TypeSeek(type.getName(), index.getName(), new String[] { property }, new Object[0], false,
            List.copyOf(rangePredicates.get(property)), RangeOrder.ANY, List.of());
        ranges.put(property, range);
        keySizes.put(property, key.size());
        if (best == null || best.propertyNames()[0].equals(property)) {
          best = range;
          continue;
        }
        final boolean closed = isClosed(range.rangeBounds());
        final boolean bestClosed = isClosed(best.rangeBounds());
        if (closed && !bestClosed || closed == bestClosed && key.size() < keySizes.get(best.propertyNames()[0]))
          best = range;
      } catch (final IndexException e) {
        // dropped or rebuilt by a concurrent DDL while it was being read: not an index to seek any more
      }
    }
    if (best == null)
      return List.of();
    final List<TypeSeek> seeks = new ArrayList<>(ranges.size());
    seeks.add(best);
    for (final TypeSeek range : ranges.values())
      if (range != best)
        seeks.add(range);
    return seeks;
  }

  private static boolean isClosed(final List<RangeBoundExpr> bounds) {
    boolean lower = false;
    boolean upper = false;
    for (final RangeBoundExpr bound : bounds) {
      lower |= bound.lower() || bound.prefix();
      upper |= !bound.lower() || bound.prefix();
    }
    return lower && upper;
  }

  /** Keeps the value with fewer candidates for a property pinned twice: either already bounds the seek. */
  private static void addPredicate(final Map<String, Object> predicates, final String property, final Object value) {
    final Object existing = predicates.get(property);
    if (existing == null || keyValuesOf(value).size() < keyValuesOf(existing).size())
      predicates.put(property, value);
  }

  /** The candidate expressions behind a seed value: the one of an equality, the elements of an IN-list. */
  private static List<Expression> keyValuesOf(final Object value) {
    return value instanceof InListValues inList ? inList.getValues() : List.of((Expression) value);
  }

  /** An inline property value as the expression the seek evaluates: a literal, a parameter reference, or the expression itself. */
  private static Expression asExpression(final Object value) {
    if (value instanceof Expression expression)
      return expression;
    if (value instanceof CypherASTBuilder.ParameterReference parameter)
      return new ParameterExpression(parameter.getName(), "$" + parameter.getName());
    if (value == null || value instanceof Document)
      return null;
    return new LiteralExpression(value, value instanceof String text ? "'" + text + "'" : String.valueOf(value));
  }
}
