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
package com.arcadedb.query.opencypher.optimizer;

import com.arcadedb.index.columnar.ColumnarIndex;
import com.arcadedb.index.fulltext.TextTrigramAnalyzer;
import com.arcadedb.query.opencypher.ast.*;
import com.arcadedb.query.opencypher.executor.IdSeekValues;
import com.arcadedb.query.opencypher.executor.RowIndependentValues;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexRangeScan;
import com.arcadedb.query.opencypher.executor.operators.InListValues;
import com.arcadedb.query.opencypher.executor.operators.IndexNestedLoopJoin;
import com.arcadedb.query.opencypher.parser.CypherASTBuilder;
import com.arcadedb.query.opencypher.optimizer.plan.AnchorSelection;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalNode;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan;
import com.arcadedb.query.opencypher.optimizer.statistics.CostModel;
import com.arcadedb.query.opencypher.optimizer.statistics.IndexStatistics;
import com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider;
import com.arcadedb.query.opencypher.optimizer.statistics.TypeStatistics;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Selects the optimal anchor node (starting point) for query execution.
 * <p>
 * Algorithm:
 * 1. For each node in MATCH pattern:
 *    - Check for equality predicate on indexed property → PREFERRED (lowest cost)
 *    - Check for equality predicate without index → ACCEPTABLE
 *    - No predicates → FALLBACK (highest cost)
 * 2. Return node with LOWEST estimated cost
 * <p>
 * Directionality Rule:
 * - If anchor is source in (a)-[r]->(b): Use OUT direction
 * - If anchor is target in (a)-[r]->(b): Use IN direction (reverse)
 * <p>
 * Key Insight: Start from most selective node, expand outward
 */
public class AnchorSelector {
  /** The order that settles a tie between two indexes that read as many rows: by name, an index with none last */
  private static final Comparator<String> INDEX_NAME_ORDER = Comparator.nullsLast(Comparator.naturalOrder());

  private final StatisticsProvider statisticsProvider;
  private final CostModel costModel;

  public AnchorSelector(final StatisticsProvider statisticsProvider, final CostModel costModel) {
    this.statisticsProvider = statisticsProvider;
    this.costModel = costModel;
  }

  /**
   * Selects the optimal anchor node for the given logical plan.
   *
   * @param plan the logical plan to analyze
   * @return anchor selection with the best starting node
   */
  public AnchorSelection selectAnchor(final LogicalPlan plan) {
    return selectAnchor(plan, Collections.emptySet());
  }

  /**
   * Selects the optimal anchor node for the given logical plan, ignoring any node whose variable is
   * in {@code excludedVariables}.
   * <p>
   * A node belonging to a MATCH clause that is disconnected from the relationship pattern (issue
   * #5810, e.g. {@code MATCH (n)-[:E]->(m) MATCH (x)}) is joined onto the plan separately via a
   * {@code CartesianProduct} and must never seed the relationship expansion chain itself - an
   * isolated node has no incident relationship for {@code buildExpansionChain} to walk, so picking it
   * as the anchor would strand the chain.
   *
   * @param plan               the logical plan to analyze
   * @param excludedVariables  node variables to skip when choosing the anchor
   * @return anchor selection with the best starting node, or null when every node is excluded
   */
  public AnchorSelection selectAnchor(final LogicalPlan plan, final Set<String> excludedVariables) {
    if (plan.getPatternNodes().isEmpty()) {
      throw new IllegalArgumentException("Cannot select anchor from empty logical plan");
    }

    AnchorSelection bestIndexed = null;
    double lowestIndexedCost = Double.MAX_VALUE;
    AnchorSelection bestScan = null;
    double lowestScanCost = Double.MAX_VALUE;
    AnchorSelection firstUnlabelledScan = null;
    AnchorSelection firstOfRowLabels = null;

    // Evaluate each node as a potential anchor. An index-backed anchor (equality/IN-list seek or
    // range scan) is a bounded, selective seed and is always preferred over an unfiltered full scan
    // of another label - the classic index-seek-as-driver rule (issue #5306). Picking a tiny
    // unfiltered label purely because its raw count is low would seed the pattern from the wrong end
    // and force a reverse expansion, which silently returns empty over unidirectional edges or a GAV.
    // Anonymous nodes are candidates too: an inline property map on (:Person {id: $id}) is exactly as
    // selective as the same map on a named node, and the seek binds the generated variable the
    // expansion chain already uses.
    for (final LogicalNode node : plan.getPatternNodes().values()) {
      if (excludedVariables.contains(node.getVariable()))
        continue;
      final AnchorSelection candidate = evaluateNode(node, plan);

      // Which types the labels of the row name is known once the others are bound: to find this node first is to read, and to ask the
      // user for, every type (#15593)
      if (node.getRowLabels() != null && node.getLabels().isEmpty()) {
        if (firstOfRowLabels == null || candidate.useIndex() && !firstOfRowLabels.useIndex())
          firstOfRowLabels = candidate;
        continue;
      }

      // A scan of every vertex reads whatever a scan of a label reads, so it starts the pattern only when nothing else can; of two,
      // the one written first does (#15730)
      if (node.getLabels().isEmpty() && !candidate.useIndex()) {
        if (firstUnlabelledScan == null)
          firstUnlabelledScan = candidate;
      } else if (isBoundedByAnIndex(candidate)) {
        if (candidate.getEstimatedCost() < lowestIndexedCost) {
          lowestIndexedCost = candidate.getEstimatedCost();
          bestIndexed = candidate;
        }
      } else {
        // On a tie the one that reads less
        final double cost = costAsAnchor(candidate);
        if (bestScan == null || cost < lowestScanCost
            || cost == lowestScanCost && candidate.getEstimatedCost() < bestScan.getEstimatedCost()) {
          lowestScanCost = cost;
          bestScan = candidate;
        }
      }
    }

    if (bestIndexed != null)
      return bestIndexed;
    if (bestScan != null)
      return bestScan;
    return firstOfRowLabels != null && (firstUnlabelledScan == null || firstOfRowLabels.useIndex()) ? firstOfRowLabels : firstUnlabelledScan;
  }

  /**
   * Whether an index alone answers the anchor. The seek of an unlabelled node walks the types no index covers (#15730): with
   * vertices in them it is a scan of a part of the graph, to be compared with the scan of a label by its cost.
   */
  static boolean isBoundedByAnIndex(final AnchorSelection anchor) {
    return anchor.useIndex() && !(anchor.isMultiTypeSeek() && anchor.getMultiTypeSeek().walked() > 0);
  }

  /**
   * What the anchors of a pattern are compared by: the estimated cost, except for a scan, compared by the rows it hands on. Every
   * row is expanded along the pattern, which costs more than reading the vertices the filter of the scan drops, so of two scans the
   * one that keeps fewer rows starts the pattern though it may read more (#15736).
   */
  double costAsAnchor(final AnchorSelection anchor) {
    return anchor.useIndex() ? anchor.getEstimatedCost() : costModel.estimateScanCostForRows(anchor.getEstimatedCardinality());
  }

  /**
   * Evaluates a node as a potential anchor and estimates its cost.
   * Public access for use by CypherOptimizer when building multi-MATCH plans.
   *
   * @param node the node to evaluate
   * @param plan the logical plan (for context)
   * @return anchor selection with cost estimate
   */
  public AnchorSelection evaluateNodeDirect(final LogicalNode node, final LogicalPlan plan) {
    return evaluateNode(node, plan);
  }

  /**
   * Evaluates a node as a potential anchor and estimates its cost.
   *
   * @param node the node to evaluate
   * @param plan the logical plan (for context)
   * @return anchor selection with cost estimate
   */
  private AnchorSelection evaluateNode(final LogicalNode node, final LogicalPlan plan) {
    // A node the WHERE clause pins by id is fetched by RID: one lookup per id, whatever the label holds (issue #12134). One id reads
    // one record at most, which nothing else beats. A list is compared with the other access paths by the records each reads: a
    // unique key the WHERE clause also pins finds one record where the list may name thousands
    final AnchorSelection byId = evaluateIdSeek(node, plan);
    if (byId != null && byId.getEstimatedCardinality() <= 1)
      return byId;
    final AnchorSelection other = evaluateNodeAccess(node, plan);
    if (byId == null)
      return other;
    return other != null && other.useIndex() && other.getEstimatedCardinality() < byId.getEstimatedCardinality() ? other : byId;
  }

  /**
   * A node with no label (#15730): sought in the indexes of the vertex types when an equality or a list pins it to a property one of
   * them covers, with the types no index covers walked beside, else every vertex type is scanned. Which index answers is decided
   * again when the query runs; here only the cost is.
   */
  private AnchorSelection evaluateUnlabelledNode(final LogicalNode node, final LogicalPlan plan) {
    final String variable = node.getVariable();
    final Map<String, Object> pinned = new LinkedHashMap<>();
    if (node.getProperties() != null)
      for (final Map.Entry<String, Object> property : node.getProperties().entrySet())
        if (isStaticallySeekable(property.getValue()))
          pinned.put(property.getKey(), property.getValue());
    pinned.putAll(extractEqualityPredicates(variable, plan));

    StatisticsProvider.MultiTypeCover cover = pinned.isEmpty() ? null :
        statisticsProvider.coverOfEveryVertexType(
            (properties, keyTypes) -> pinned.keySet().containsAll(properties) && areSeekable(properties, keyTypes));
    long values = 1L;

    // The list is sought when no index answers the equalities, for these values or for those of another execution
    String listProperty = null;
    InListValues list = null;
    StatisticsProvider.MultiTypeCover listCover = null;
    long listValues = 0L;
    for (final Map.Entry<String, InListOperand> entry : extractInListPredicates(variable, plan).entrySet()) {
      final long count = seekValueCount(entry.getValue().elements(), Long.MAX_VALUE);
      if (listCover != null && count >= listValues)
        continue;
      final List<String> key = List.of(entry.getKey());
      final StatisticsProvider.MultiTypeCover candidate = statisticsProvider.coverOfEveryVertexType(
          (properties, keyTypes) -> key.equals(properties) && areSeekable(properties, keyTypes));
      if (candidate == null)
        continue;
      listProperty = entry.getKey();
      list = new InListValues(entry.getValue().elements(), Collections.emptySet(), wholeRightSides(entry.getValue()));
      listCover = candidate;
      listValues = count;
    }
    if (cover == null) {
      cover = listCover;
      values = listValues;
    }

    final long vertices = statisticsProvider.getReadableVertexCardinality();
    if (cover == null)
      return new AnchorSelection(variable, node, costModel.estimateScanCostForRows(vertices), vertices);

    final double found = Math.min(CostModel.saturatingMultiply(values, cover.rowsPerValue()), vertices - cover.walked());
    final double cost = CostModel.saturatingMultiply(values, cover.indexes() * CostModel.INDEX_SEEK_COST)
        + found * CostModel.INDEX_LOOKUP_COST_PER_ROW + costModel.estimateScanCostForRows(cover.walked());
    final long rows = Math.max(1L, (long) (found + cover.walked() * CostModel.SELECTIVITY_EQUALITY));
    return new AnchorSelection(variable, node, new AnchorSelection.MultiTypeSeek(pinned, listProperty, list, cover.walked()), cost, rows);
  }

  /** Whether a value can be a key of the index: the seek leaves the other key types, a temporal or a decimal, to the walk. */
  private static boolean areSeekable(final List<String> properties, final Type[] keyTypes) {
    for (int i = 0; i < properties.size(); i++)
      if (!IndexNestedLoopJoin.isSeekableKeyType(keyTypes[i]))
        return false;
    return true;
  }

  private AnchorSelection evaluateNodeAccess(final LogicalNode node, final LogicalPlan plan) {
    if (node.getLabels().isEmpty())
      return evaluateUnlabelledNode(node, plan);

    // A label disjunction with no per-root index (issue #6397) is served by NodeByLabelDisjunctionScan, which
    // visits every type any alternative accepts. Costing it here from the first label alone described a scan
    // that never runs (issue #6363), so the estimate is summed over exactly the types that scan will walk.
    if (node.isLabelDisjunction() && node.getLabels().size() > 1)
      return evaluateDisjunctionNode(node, plan);

    final String variable = node.getVariable();
    final String label = node.getFirstLabel();

    // Get type statistics
    final TypeStatistics typeStats = statisticsProvider.getTypeStatistics(label);
    final long typeCount = typeStats != null ? typeStats.getRecordCount() : 1000; // Default estimate

    // Check for equality predicates on this node's properties (inline properties)
    final Map<String, Object> properties = node.getProperties();

    // ALSO check WHERE clause for equality predicates on indexed properties
    final Map<String, Object> wherePredicates = extractEqualityPredicates(variable, plan);

    // Merge inline properties with WHERE clause predicates. Only a value the operator can resolve on
    // its own - a literal or a query parameter - can drive a seek; anything else (a nested parameter
    // field, a reference to another variable) is left to the Filter above the anchor, which evaluates
    // it with a full row in hand. Seeking with an unresolved expression would find nothing at all.
    // Insertion-ordered, as every predicate map below: two candidates of the same cost are decided by the
    // order the query writes them in, never by the hash of a property name (issue #10775).
    final Map<String, Object> allPredicates = new LinkedHashMap<>();
    if (properties != null)
      for (final Map.Entry<String, Object> property : properties.entrySet())
        if (isStaticallySeekable(property.getValue()))
          allPredicates.put(property.getKey(), property.getValue());
    allPredicates.putAll(wherePredicates);

    // ALSO check WHERE clause for IN-list predicates on indexed properties (issue #5306).
    // Membership against a constant list is a set of equality seeks, so an indexed property with an
    // IN-list is anchorable exactly like equality. Recognizing it here makes the planner start a
    // multi-hop pattern from the filtered node and expand forward, instead of anchoring on the far
    // side and reverse-traversing (which silently returns empty over unidirectional edges or a GAV).
    final Map<String, InListOperand> inListPredicates = extractInListPredicates(variable, plan);

    // `<constant> IN var.list` and ANY(x IN var.list WHERE x = <constant>) over a list property indexed BY ITEM: the constant is one
    // key of the index, as an equality's is (issue #13115)
    final Map<String, Object> membershipPredicates = extractListMembershipPredicates(variable, plan);

    // An OR whose every disjunct is an equality or IN-list on an indexed property is a union of index seeks (issue #8723).
    // Over one property that is the IN-list seek above; over several it is a seek per property, tried further down. The
    // whole WHERE is still evaluated above the anchor, so a seek that finds a superset of the matching rows is safe.
    final Map<String, SeekValues> orBranches = extractOrSeekBranches(variable, plan);

    // Check for range predicates (>, <, >=, <=, STARTS WITH) in WHERE clause
    final Map<String, List<RangePredicate>> rangePredicates = extractRangePredicates(variable, label, plan);

    // CONTAINS, STARTS WITH and ENDS WITH a TEXT index answers by the trigrams of the pattern (issue #13472)
    final Map<String, AnchorSelection.TextSearch> textPredicates = extractTextPredicates(variable, plan);

    // Every index-backed access path the predicates allow is a candidate, and the anchor is the cheapest of them
    // (issue #10775). Returning the first indexed property found made a non-unique index beat a UNIQUE one on the same
    // node depending on the property names, an equality on any index beat an IN-list on a unique one, and an equality
    // with no index at all kept an indexed range from being used. Candidates are tried in a fixed order - equality,
    // IN-list, list membership, range, OR of seeks - each in the order the query writes them, and only a strictly cheaper one
    // replaces the best so far, so a tie is decided by that order.
    AnchorSelection best = null;
    final List<AnchorSelection> ranges = new ArrayList<>(rangePredicates.size());
    // The cheapest equality or IN-list
    AnchorSelection bestSeek = null;

    if (!allPredicates.isEmpty() || !inListPredicates.isEmpty() || !rangePredicates.isEmpty() || !textPredicates.isEmpty()
        || !membershipPredicates.isEmpty()) {
      final List<IndexStatistics> indexes = statisticsProvider.getIndexesForType(label);

      for (final Map.Entry<String, Object> property : allPredicates.entrySet()) {
        final String propertyName = property.getKey();
        final Object propertyValue = property.getValue();

        // Check if there's an index on this property
        final IndexStatistics indexStats = findEqualitySeekIndex(indexes, propertyName, allPredicates.keySet());
        if (indexStats == null)
          continue;

        // INDEX SEEK
        // On a composite index the other equality predicates extend the seek key as far as they
        // reach without a gap; a key covering every column resolves a single entry, a shorter one
        // narrows the prefix range that has to be scanned (issue #5444).
        final List<Object> keyValues = collectKeyPrefixValues(indexStats, allPredicates, propertyValue);
        final double selectivity = seekSelectivity(indexStats, keyValues.size(), typeCount);
        final long estimatedRows = resolvesOneRow(indexStats, keyValues.size()) ? 1 : Math.round(typeCount * selectivity);
        final double cost = costModel.estimateIndexSeekCost(label, propertyName, selectivity);

        best = cheaper(best, new AnchorSelection(
            variable,
            node,
            true, // useIndex
            indexStats,
            propertyName,
            propertyValue, // Pass the value from WHERE clause or inline properties
            keyValues,
            cost,
            estimatedRows
        ));
      }

      // IN-list over an indexed property → multi-value index seek (one seek per list value).
      for (final Map.Entry<String, InListOperand> property : inListPredicates.entrySet()) {
        final String propertyName = property.getKey();
        final List<Expression> values = property.getValue().elements();

        final IndexStatistics indexStats = findEqualitySeekIndex(indexes, propertyName, allPredicates.keySet());
        if (indexStats == null)
          continue;

        final InListValues inListValues = new InListValues(values, Collections.emptySet(), wholeRightSides(property.getValue()));
        final List<Object> keyValues = collectKeyPrefixValues(indexStats, allPredicates, inListValues);
        final long nValues = seekValueCount(values, typeCount);
        // Per-seek selectivity: one row per value for a unique index resolved by its whole key, ~10% per key column otherwise
        final double perSeekSelectivity = seekSelectivity(indexStats, keyValues.size(), typeCount);
        final long estimatedRows = resolvesOneRow(indexStats, keyValues.size())
            ? nValues
            : Math.min(typeCount, Math.round(nValues * typeCount * perSeekSelectivity));
        // Cost of nValues independent seeks. Still far below a full scan for any sane list size.
        final double cost = nValues * costModel.estimateIndexSeekCost(label, propertyName, perSeekSelectivity);

        best = cheaper(best, new AnchorSelection(
            variable,
            node,
            true, // useIndex
            indexStats,
            propertyName,
            inListValues,
            keyValues,
            cost,
            estimatedRows
        ));
      }

      bestSeek = best;

      // List membership over a BY ITEM index: the value is one item key, so one seek of it finds the records that hold the item. The
      // WHERE stays above the anchor and runs on each record the seek yields (issue #13115)
      for (final Map.Entry<String, Object> membership : membershipPredicates.entrySet()) {
        final String propertyName = membership.getKey();
        final IndexStatistics indexStats = findByItemIndex(indexes, propertyName);
        if (indexStats == null || !statisticsProvider.isByItemKeyExact(label, propertyName))
          continue;

        final Object value = membership.getValue();
        final double selectivity = seekSelectivity(indexStats, 1, typeCount);
        final long estimatedRows = resolvesOneRow(indexStats, 1) ? 1 : Math.max(1L, Math.round(typeCount * selectivity));
        // The index is named by its own first property ("aliases by item"), which is what the cost model finds it under
        final double cost = costModel.estimateIndexSeekCost(label, indexStats.getPropertyNames().getFirst(), selectivity);

        best = cheaper(best, new AnchorSelection(variable, node, true, indexStats, propertyName, value,
            Collections.singletonList(value), cost, estimatedRows));
      }

      for (final Map.Entry<String, List<RangePredicate>> rangeEntry : rangePredicates.entrySet()) {
        final AnchorSelection range = tryRangeScan(node, label, typeCount, indexes, rangeEntry.getKey(), rangeEntry.getValue());
        if (range != null)
          ranges.add(range);
        best = cheaper(best, range);
      }

      // after the range: a prefix both can answer is cheaper in key order, and a tie keeps the earlier candidate
      for (final Map.Entry<String, AnchorSelection.TextSearch> textEntry : textPredicates.entrySet())
        best = cheaper(best, tryTextSearch(node, label, typeCount, textEntry.getKey(), textEntry.getValue()));
    }

    if (orBranches != null && orBranches.size() == 1) {
      // An IN-list as any other once it is a seek
      final AnchorSelection orSeek = trySingleOrSeek(node, label, typeCount, orBranches, allPredicates);
      bestSeek = cheaper(bestSeek, orSeek);
      best = cheaper(best, orSeek);
    } else if (orBranches != null)
      best = cheaper(best, tryUnionIndexSeek(node, label, typeCount, orBranches));

    if (best != null) {
      // The cost of a range is a fixed share of the label whatever its bounds, and that of an equality an average over the keys, so they
      // do not tell which finds the fewest rows: the plan is kept for other values. The operator is given them all, and reads the
      // one with the fewest entries when it runs (issues #16307 and #16308). One row of a unique key is not to be improved on
      if (best.isRangeScan()) {
        ranges.remove(best);
        if (bestSeek != null)
          ranges.add(bestSeek);
        return ranges.isEmpty() ? best : best.withAlternatives(ranges);
      }
      if (best == bestSeek && (best.getPropertyValue() instanceof InListValues || !resolvesOneRow(best.getIndex(), best.getKeyValues().size()))) {
        // n.p IS NOT NULL is the whole index
        ranges.removeIf(range -> range.getRangePredicates().isEmpty());
        return ranges.isEmpty() ? best : best.withAlternatives(ranges);
      }
      return best;
    }

    if (!allPredicates.isEmpty()) {
      // FILTERED SCAN - ACCEPTABLE (no index available)
      // Use first property for selectivity estimation
      final Map.Entry<String, Object> firstProperty = allPredicates.entrySet().iterator().next();
      final double selectivity = 0.1; // Assume 10% selectivity for equality without index
      final long estimatedRows = (long) (typeCount * selectivity);
      // The scan reads the whole type to keep them (#15736)
      final double cost = costModel.estimateScanCost(label);

      return new AnchorSelection(
          variable,
          node,
          false, // useIndex = false
          null, // no index
          firstProperty.getKey(),
          cost,
          estimatedRows
      );
    }

    // FULL SCAN - FALLBACK (no predicates)
    final double cost = costModel.estimateScanCost(label);

    return new AnchorSelection(
        variable,
        node,
        cost,
        typeCount
    );
  }

  /** The lookup by id of {@code node}, or null when no conjunct of the WHERE clause pins it by id (issue #12134). */
  private AnchorSelection evaluateIdSeek(final LogicalNode node, final LogicalPlan plan) {
    if (plan.getWhereFilters() == null)
      return null;
    for (final WhereClause whereClause : plan.getWhereFilters()) {
      final InListValues ids = IdSeekValues.find(whereClause.getConditionExpression(), node.getVariable());
      if (ids != null) {
        // A list parameter is costed as a handful of ids: still far below any seek of an index
        final long rows = ids.getValues().size() == 1 && ids.isWholeList(ids.getValues().getFirst()) ? 10 : ids.getValues().size();
        return new AnchorSelection(node.getVariable(), node, ids, rows * CostModel.INDEX_LOOKUP_COST_PER_ROW, rows);
      }
    }
    return null;
  }

  /** Whether one seek finds one row at most: a unique index whose every key column is bound */
  private static boolean resolvesOneRow(final IndexStatistics index, final int keyValueCount) {
    return index.isUnique() && keyValueCount == index.getPropertyNames().size();
  }

  /**
   * The share of the type one seek finds: one row for a unique index resolved by its whole key, otherwise the rows a key holds
   * in the index ({@link StatisticsProvider#estimateRowsPerKey}). A prefix of a composite unique key is a range like any other.
   * Every seek of a node is costed with it, so the cheapest candidate is the one that reads the fewest rows (issue #10775).
   */
  private double seekSelectivity(final IndexStatistics index, final int keyValueCount, final long typeCount) {
    if (resolvesOneRow(index, keyValueCount))
      return 1.0 / Math.max(1, typeCount);
    final long typeRows = Math.max(1, typeCount);
    return (double) statisticsProvider.estimateRowsPerKey(index.getIndexName(), keyValueCount, typeRows) / typeRows;
  }

  /** The candidate with the lower estimated cost; on a tie the one already held, which was written first (issue #10775). */
  private static AnchorSelection cheaper(final AnchorSelection best, final AnchorSelection candidate) {
    if (candidate == null)
      return best;
    return best == null || candidate.getEstimatedCost() < best.getEstimatedCost() ? candidate : best;
  }

  /**
   * Costs a range predicate on one property as an index range scan.
   *
   * @return the range-scan anchor, or {@code null} when no ordered, case-sensitive index leads with the property
   */
  private AnchorSelection tryRangeScan(final LogicalNode node, final String label, final long typeCount,
      final List<IndexStatistics> indexes, final String propertyName, final List<RangePredicate> predicates) {
    // A hash index cannot be read in key order, so it never serves a range (issue #8835). A range with no bound is
    // n.p IS NOT NULL, which only an index holding exactly the records whose p is not null answers (issue #12285)
    final IndexStatistics indexStats = predicates.isEmpty() ? findIsNotNullIndex(indexes, propertyName) :
        findOrderedIndexForProperty(indexes, propertyName);

    // A case-insensitive index holds its keys case-folded, so no bound of the statement is a range of it: 'AZ' bumped
    // to 'A[' and folded is 'a[', which sorts below 'azb' (issue #8666), and c.s < 'a' is a range of the folded keys
    // that holds none of the eight values the predicate accepts (issue #8699). The scan does not re-check what it
    // consumes, so the property falls back to the label scan with its filter
    if (indexStats == null || indexStats.isCaseInsensitive())
      return null;

    // INDEX RANGE SCAN - Estimate selectivity based on number of bounds
    double selectivity = costModel.estimateRangeSelectivity(); // Default 0.3 (30%)

    // Refine selectivity if we have both lower and upper bounds
    boolean hasLower = false;
    boolean hasUpper = false;
    for (final RangePredicate pred : predicates) {
      if (pred.isLowerBound())
        hasLower = true;
      if (pred.isUpperBound())
        hasUpper = true;
    }

    // Both bounds → more selective
    if (hasLower && hasUpper)
      selectivity = 0.2; // 20% for bounded range

    final long estimatedRows = (long) (typeCount * selectivity);
    final double cost = costModel.estimateIndexRangeScanCost(label, propertyName, selectivity);

    return new AnchorSelection(node.getVariable(), node, indexStats, propertyName, predicates, cost, estimatedRows);
  }

  /**
   * A search of the TEXT index on {@code propertyName} (issue #13472): the records holding every trigram of the pattern are the
   * candidates, and the predicate, which stays in the WHERE, is evaluated on each of them. Null when the type has no TEXT index on
   * the property, or when the pattern is a literal too short to hold a trigram, which the index cannot narrow.
   */
  private AnchorSelection tryTextSearch(final LogicalNode node, final String label, final long typeCount, final String propertyName,
      final AnchorSelection.TextSearch search) {
    IndexStatistics indexStats = null;
    for (final IndexStatistics candidate : statisticsProvider.getTextIndexesForType(label))
      if (candidate.getPropertyNames().size() == 1 && candidate.getPropertyNames().getFirst().equals(propertyName)) {
        indexStats = candidate;
        break;
      }
    if (indexStats == null)
      return null;

    // A parameter is known at execution only. It is costed as a pattern of two trigrams, the fewest of a pattern of four characters:
    // a search is worth planning for a pattern a few characters long, and one with a single trigram, the cheapest, is the rarer case
    int lookups = 2;
    if (search.pattern() instanceof LiteralExpression literal) {
      lookups = TextTrigramAnalyzer.distinctTrigrams((String) literal.getValue()).size();
      if (lookups == 0)
        return null;
    }

    final double selectivity = CostModel.SELECTIVITY_EQUALITY;
    final double cost = costModel.estimateTextIndexSearchCost(label, lookups, selectivity);
    // every lookup reads the postings of its trigram: past a few of them, on a small label, reading the label costs less
    if (cost >= costModel.estimateScanCost(label))
      return null;
    return new AnchorSelection(node.getVariable(), node, indexStats, propertyName, search, cost, (long) (typeCount * selectivity));
  }

  /**
   * The {@code CONTAINS}, {@code STARTS WITH} and {@code ENDS WITH} of the WHERE on a property of {@code variable} whose pattern
   * is a string literal or a parameter, the first one per property, from the conjuncts of the WHERE only: a disjunct does not
   * narrow the rows.
   */
  private Map<String, AnchorSelection.TextSearch> extractTextPredicates(final String variable, final LogicalPlan plan) {
    if (plan.getWhereFilters() == null || plan.getWhereFilters().isEmpty())
      return Map.of();
    Map<String, AnchorSelection.TextSearch> predicates = null;
    for (final WhereClause whereClause : plan.getWhereFilters()) {
      final BooleanExpression condition = whereClause.getConditionExpression();
      if (condition != null)
        predicates = extractTextPredicates(variable, condition, predicates);
    }
    return predicates != null ? predicates : Map.of();
  }

  private static Map<String, AnchorSelection.TextSearch> extractTextPredicates(final String variable,
      final BooleanExpression expression, Map<String, AnchorSelection.TextSearch> predicates) {
    if (expression instanceof StringMatchExpression match && match.getExpression() instanceof PropertyAccessExpression propAccess
        && propAccess.getVariableName().equals(variable)) {
      final Expression pattern = match.getPattern();
      if ((pattern instanceof LiteralExpression literal && literal.getValue() instanceof String) || pattern instanceof ParameterExpression) {
        if (predicates == null)
          predicates = new LinkedHashMap<>();
        predicates.putIfAbsent(propAccess.getPropertyName(), new AnchorSelection.TextSearch(match.getMatchType(), pattern));
      }
    } else if (expression instanceof LogicalExpression logical && logical.getOperator() == LogicalExpression.Operator.AND) {
      predicates = extractTextPredicates(variable, logical.getLeft(), predicates);
      if (logical.getRight() != null)
        predicates = extractTextPredicates(variable, logical.getRight(), predicates);
    }
    return predicates;
  }

  /**
   * Costs a label-disjunction anchor. When every root type the disjunction resolves to
   * ({@link com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider#getMatchingVertexRootTypes})
   * has a usable index on the pattern's equality predicate, the anchor is a union of per-root index seeks
   * (issue #6397) - all-or-nothing, since a mixed seek/scan union needs an operator that interleaves two access
   * paths, which is not implemented. Otherwise the anchor is the multi-type scan it will actually be: the record
   * count summed over every vertex type an alternative accepts, subtypes included and each counted once.
   *
   * @param node the disjunction node being evaluated as an anchor
   * @param plan the logical plan (for WHERE-clause predicates on the node's variable)
   * @return the anchor selection: a disjunction index seek when every root is indexed, otherwise a full scan
   */
  private AnchorSelection evaluateDisjunctionNode(final LogicalNode node, final LogicalPlan plan) {
    final long rows = statisticsProvider.getMatchingVertexCardinality(node.getLabels(), true);

    final AnchorSelection seek = tryDisjunctionIndexSeek(node, plan, rows);
    if (seek != null)
      return seek;

    return new AnchorSelection(node.getVariable(), node, costModel.estimateScanCostForRows(rows), rows);
  }

  /**
   * Attempts to cost a label disjunction as a union of per-root index seeks (issue #6397's suggested shape).
   * Every equality predicate on the disjunction's own variable is costed and the cheapest one is kept, a tie going to
   * the one written first - mirroring the plain (non-disjunction) branch of {@link #evaluateNode} - so which predicate
   * a disjunction with several of them seeks does not depend on hash-iteration order (issue #10775). An IN-list or a
   * range predicate on a disjunction anchor is a separate, still-unaddressed limitation the issue calls out but does
   * not ask this fix to close.
   * <p>
   * All-or-nothing per predicate: a predicate with even one non-indexed root is skipped in favour of the next
   * candidate predicate, matching the rule {@code IndexSelectionRule} enforces when it builds the operator. Only
   * when no predicate at all resolves on every root does this fall back to the ordinary scan.
   *
   * @param totalRows the disjunction's total scan cardinality, already computed by the caller
   * ({@link StatisticsProvider#getMatchingVertexCardinality}) for its own scan-fallback estimate - passed in
   * rather than recomputed here, since both calls read the same cached O(1) counters for the same labels.
   * @return the disjunction-seek anchor, or {@code null} when no equality predicate has a usable index on every
   * root
   */
  private AnchorSelection tryDisjunctionIndexSeek(final LogicalNode node, final LogicalPlan plan, final long totalRows) {
    final String variable = node.getVariable();

    final Map<String, Object> equalityPredicates = new LinkedHashMap<>();
    final Map<String, Object> properties = node.getProperties();
    if (properties != null)
      for (final Map.Entry<String, Object> property : properties.entrySet())
        if (isStaticallySeekable(property.getValue()))
          equalityPredicates.put(property.getKey(), property.getValue());
    equalityPredicates.putAll(extractEqualityPredicates(variable, plan));

    if (equalityPredicates.isEmpty())
      return null;

    final List<DocumentType> roots = statisticsProvider.getMatchingVertexRootTypes(node.getLabels(), true);
    if (roots.isEmpty())
      return null;

    AnchorSelection best = null;
    for (final Map.Entry<String, Object> predicate : equalityPredicates.entrySet()) {
      final String propertyName = predicate.getKey();
      final Object propertyValue = predicate.getValue();

      final List<AnchorSelection.DisjunctionIndexSeek> seeks = new ArrayList<>(roots.size());
      boolean allUniqueWholeKey = true;
      boolean everyRootIndexed = true;

      for (final DocumentType root : roots) {
        final String typeName = root.getName();
        final IndexStatistics indexStats = findEqualitySeekIndex(statisticsProvider.getIndexesForType(typeName), propertyName,
            equalityPredicates.keySet());
        if (indexStats == null) {
          everyRootIndexed = false;
          break; // all-or-nothing for this predicate: try the next candidate predicate instead
        }

        // Per-root prefix values (issue #6397 review): a composite index's extra columns, and therefore how far
        // the seek's prefix reaches, can differ from root to root, exactly as collectKeyPrefixValues already
        // accounts for in the single-type equality branch above.
        final List<Object> keyValues = collectKeyPrefixValues(indexStats, equalityPredicates, propertyValue);
        seeks.add(new AnchorSelection.DisjunctionIndexSeek(typeName, indexStats, keyValues));
        // Same "wholeKey" condition evaluateNode uses (issue #6397 review): a unique index only resolves to a
        // single row when every one of its key columns was pinned, not merely when the index happens to be
        // unique - a prefix seek on a composite key is still a range, however selective.
        final boolean wholeKey = keyValues.size() == indexStats.getPropertyNames().size();
        allUniqueWholeKey &= indexStats.isUnique() && wholeKey;
      }

      if (!everyRootIndexed)
        continue;

      // Each root's seek is costed with the selectivity of its own index and bound key prefix, the rule every other seek
      // follows, so two predicates whose seeks bind prefixes of different length do not tie at a flat 10%
      double totalCost = 0;
      double rangeSelectivity = 0;
      for (final AnchorSelection.DisjunctionIndexSeek seek : seeks) {
        final double selectivity = seekSelectivity(seek.index(), seek.keyValues().size(),
            statisticsProvider.getCardinality(seek.typeName()));
        totalCost += costModel.estimateIndexSeekCost(seek.typeName(), propertyName, selectivity);
        if (!resolvesOneRow(seek.index(), seek.keyValues().size()))
          rangeSelectivity = Math.max(rangeSelectivity, selectivity);
      }

      // A unique key resolves to one row per root; otherwise the least selective root seek is applied to the total scan
      // size rather than per root, since the per-root subtree counts are not otherwise collected for a disjunction's roots.
      final long estimatedRows = allUniqueWholeKey ? seeks.size() : Math.max(seeks.size(), (long) (totalRows * rangeSelectivity));

      // The cheapest predicate, not the first one indexed on every root (issue #10775)
      best = cheaper(best, new AnchorSelection(variable, node, propertyName, propertyValue, seeks, totalCost, estimatedRows));
    }

    return best;
  }

  /**
   * Returns true if an inline property value is something the seek operator can turn into a key without a row: a literal, a
   * parameter or a part of one ({@code $data.uuid}, issue #11480), see {@link RowIndependentValues#isParameterDerived}. An
   * expression that reads a row - {@code other.property} - or computes a value belongs in the Filter, and so does a null: an
   * equality with null is never true, no seek starts from it and the anchor selection cannot hold it (issue #14047).
   */
  private static boolean isStaticallySeekable(final Object value) {
    return !isNullLiteral(value) && RowIndependentValues.isSeekable(value);
  }

  /**
   * Whether {@code value} is the null literal, held raw (an inline map entry) or as a {@link LiteralExpression} wrapping it. No seek
   * starts from it: an equality with null is never true, null is a member of no list, and the anchor selection cannot hold it as a
   * key (issue #14047). The one test every equality and membership seek value goes through, so the inline-map and the WHERE paths
   * cannot disagree on it.
   */
  private static boolean isNullLiteral(final Object value) {
    return value == null || value instanceof LiteralExpression literal && literal.getValue() == null;
  }

  /**
   * The index an equality seek on {@code propertyName} reads: of the indexes that lead with it, the one whose key the query binds
   * furthest, since that is the one that narrows the candidates most. The key is built from {@code pinned}, the properties the
   * query holds equal to a value. A hash index answers an exact key only, so a composite one whose key the query cannot fill is
   * skipped: the seek would have to read it as a prefix range (issue #9236).
   * <p>
   * Taking the first index that leads with the property made {@code (tenantId, name)} shadow {@code (tenantId, id)} for a pattern
   * that binds {@code tenantId} and {@code id}: the seek read the whole tenant and filtered {@code id} row by row, and which of the
   * two won depended on the order the schema listed them in (issue #12557).
   *
   * @param indexes      list of available indexes
   * @param propertyName property to search for
   * @param pinned       the other properties the query holds equal to a value; {@code propertyName} itself counts as pinned
   * @return index statistics if found, null otherwise
   */
  private IndexStatistics findEqualitySeekIndex(final List<IndexStatistics> indexes, final String propertyName,
      final Set<String> pinned) {
    if (indexes == null)
      return null;
    IndexStatistics best = null;
    for (final IndexStatistics index : indexes) {
      if (!index.isOrdered() && !fillsKey(index, propertyName, pinned))
        continue;
      if (!leadsWithProperty(index, propertyName))
        continue;
      if (best == null || readsFewerRows(index, best, pinned))
        best = index;
    }
    return best;
  }

  /**
   * Whether an equality seek of {@code candidate} reads fewer rows than one of {@code held}, both leading with the property being
   * sought: the one that resolves a single entry (a unique index whose whole key is bound) first, then the one whose key is bound
   * over more columns, then the one that is read as an exact lookup rather than as the range of a prefix. A tie goes to the index
   * named first, so the same schema is always planned the same way whatever order it lists its indexes in.
   */
  private static boolean readsFewerRows(final IndexStatistics candidate, final IndexStatistics held, final Set<String> pinned) {
    final int candidateColumns = boundColumns(candidate, pinned);
    final int heldColumns = boundColumns(held, pinned);
    final boolean candidateSingle = resolvesOneRow(candidate, candidateColumns);
    final boolean heldSingle = resolvesOneRow(held, heldColumns);
    if (candidateSingle != heldSingle)
      return candidateSingle;
    if (candidateColumns != heldColumns)
      return candidateColumns > heldColumns;
    final boolean candidateWhole = candidateColumns == candidate.getPropertyNames().size();
    final boolean heldWhole = heldColumns == held.getPropertyNames().size();
    if (candidateWhole != heldWhole)
      return candidateWhole;
    return INDEX_NAME_ORDER.compare(candidate.getIndexName(), held.getIndexName()) < 0;
  }

  /** How many leading columns of the index key the query binds: the first one is the property being sought, and a gap ends the key. */
  private static int boundColumns(final IndexStatistics index, final Set<String> pinned) {
    final List<String> columns = index.getPropertyNames();
    int bound = 1;
    while (bound < columns.size() && pinned.contains(columns.get(bound)))
      bound++;
    return bound;
  }

  /** Same as {@link #findIndexForProperty(List, String, boolean)}, skipping the indexes that cannot be read in key order (a hash index). */
  private IndexStatistics findOrderedIndexForProperty(final List<IndexStatistics> indexes, final String propertyName) {
    return findIndexForProperty(indexes, propertyName, true);
  }

  /** The index whose whole iteration is {@code n.propertyName IS NOT NULL}, or null (issue #12285). */
  private static IndexStatistics findIsNotNullIndex(final List<IndexStatistics> indexes, final String propertyName) {
    if (indexes != null)
      for (final IndexStatistics index : indexes)
        if (index.answersIsNotNull() && index.getPropertyNames().size() == 1 && index.getPropertyNames().getFirst().equals(propertyName))
          return index;
    return null;
  }

  /**
   * Finds an index whose key starts with the given property.
   * <p>
   * A single-property index is an exact match; a composite index is usable when the property is its
   * leading column, because the entries of an ordered index whose key starts with that value form a
   * contiguous range. The seek operator turns that into a prefix scan; see
   * {@link com.arcadedb.query.opencypher.executor.operators.NodeIndexSeek} (issue #5444).
   *
   * @param indexes      list of available indexes
   * @param propertyName property to search for
   * @return index statistics if found, null otherwise
   */
  private IndexStatistics findIndexForProperty(final List<IndexStatistics> indexes, final String propertyName,
      final boolean orderedOnly) {
    if (indexes == null) {
      return null;
    }

    for (final IndexStatistics index : indexes) {
      if (orderedOnly && !index.isOrdered())
        continue;
      if (leadsWithProperty(index, propertyName))
        return index;
    }

    return null;
  }

  /** Whether the property being seeked and the pinned ones cover every column of the index key */
  private static boolean fillsKey(final IndexStatistics index, final String propertyName, final Set<String> pinned) {
    for (final String column : index.getPropertyNames())
      if (!column.equals(propertyName) && !pinned.contains(column))
        return false;
    return true;
  }

  /** A single-property index on the property, or a composite one whose leading column it is (the index prefix) */
  private static boolean leadsWithProperty(final IndexStatistics index, final String propertyName) {
    final List<String> names = index.getPropertyNames();
    return !names.isEmpty() && names.get(0).equals(propertyName);
  }

  /**
   * Returns the values, in index key order, of the equality predicates that cover a leading prefix of
   * the index key. The first element always belongs to the anchor property that selected the index;
   * the scan stops at the first key column with no equality predicate, since a hole in the key makes
   * everything after it non-contiguous in the index (issue #5444).
   * <p>
   * A returned list as long as the index key means the seek can resolve a single entry; a shorter one
   * means the operator scans the matching prefix range and the Filter above it applies the rest.
   */
  private List<Object> collectKeyPrefixValues(final IndexStatistics index, final Map<String, Object> equalityPredicates,
      final Object leadingValue) {
    final List<String> keyProperties = index.getPropertyNames();
    final List<Object> values = new ArrayList<>(keyProperties.size());
    values.add(leadingValue);

    for (int i = 1; i < keyProperties.size(); i++) {
      final Object value = equalityPredicates.get(keyProperties.get(i));
      if (value == null)
        break;
      values.add(value);
    }

    return values;
  }

  /**
   * Extracts equality predicates from WHERE clauses for a given variable.
   * Example: WHERE p.id = 500 → {"id": 500}
   *
   * @param variable the variable name to search for
   * @param plan     the logical plan containing WHERE clauses
   * @return map of property names to their equality values
   */
  private Map<String, Object> extractEqualityPredicates(final String variable, final LogicalPlan plan) {
    final Map<String, Object> predicates = new LinkedHashMap<>();

    if (plan.getWhereFilters() == null || plan.getWhereFilters().isEmpty()) {
      return predicates;
    }

    for (final WhereClause whereClause : plan.getWhereFilters())
      extractEqualityPredicatesFromExpression(variable, whereClause.getConditionExpression(), predicates);

    return predicates;
  }

  /**
   * Recursively extracts equality predicates from a boolean expression (issue #5362). Parentheses and
   * AND branches are traversed, so {@code WHERE (n.id = 1) AND (n.id = 1)} - or any equality merely
   * ANDed with other conditions - still seeds an index seek instead of degrading to a label scan.
   * <p>
   * Only AND is traversed: an OR/XOR/NOT branch is not guaranteed to hold for every returned row, so
   * its equality cannot drive the anchor. The whole WHERE clause is still evaluated by the Filter
   * operator above the anchor, so keeping the first binding for a property is always safe (a
   * contradictory {@code n.id = 1 AND n.id = 2} simply seeks 1 and is then filtered out).
   */
  private void extractEqualityPredicatesFromExpression(final String variable, final BooleanExpression expression,
      final Map<String, Object> predicates) {
    if (expression == null)
      return;

    if (expression instanceof BooleanWrapperExpression wrapper) {
      extractEqualityPredicatesFromExpression(variable, wrapper.getBooleanExpression(), predicates);
      return;
    }

    if (expression instanceof LogicalExpression logical) {
      if (logical.getOperator() == LogicalExpression.Operator.AND) {
        extractEqualityPredicatesFromExpression(variable, logical.getLeft(), predicates);
        extractEqualityPredicatesFromExpression(variable, logical.getRight(), predicates);
      } else if (logical.getOperator() == LogicalExpression.Operator.NOT) {
        // NOT (n.k <> v) holds exactly where n.k = v does, and is null with it when n.k is null: the same seek, under the
        // WHERE that stays above the anchor (issue #12281). MatchNodeStep reads the same shape for a MATCH after an UNWIND
        final ComparisonExpression inequality = logical.getNegatedInequality();
        if (inequality != null)
          seedFromEquality(variable, inequality.getLeft(), inequality.getRight(), predicates);
      }
      return;
    }

    if (!(expression instanceof ComparisonExpression comparison))
      return;

    // Only handle EQUALS comparisons
    if (comparison.getOperator() != ComparisonExpression.Operator.EQUALS)
      return;

    seedFromEquality(variable, comparison.getLeft(), comparison.getRight(), predicates);
  }

  /** The seek an equality of {@code left} and {@code right} gives the property of {@code variable} it reads, on either side. */
  private static void seedFromEquality(final String variable, final Expression left, final Expression right,
      final Map<String, Object> predicates) {
    // Check if left side is a property access on our variable
    if (left instanceof PropertyAccessExpression propAccess && propAccess.getVariableName().equals(variable))
      putSeekValue(predicates, propAccess.getPropertyName(), right);

    // Also check reverse: value = property (e.g., 500 = p.id)
    if (right instanceof PropertyAccessExpression propAccess && propAccess.getVariableName().equals(variable))
      putSeekValue(predicates, propAccess.getPropertyName(), left);
  }

  /**
   * Keeps the value side of an equality when a seek can be built from it: a literal as its value, a parameter or a part of one
   * ({@code $d.u}, issue #11480) as the expression itself, which {@code NodeIndexSeek} resolves once per execution. Anything else -
   * a value only a row can give, a computed one - is left to the Filter, see {@link RowIndependentValues#isParameterDerived}.
   */
  private static void putSeekValue(final Map<String, Object> predicates, final String property, final Expression value) {
    // an equality with a literal null is never true, so no seek starts from it: the WHERE above the anchor still decides every row
    if (isNullLiteral(value))
      return;
    if (value instanceof LiteralExpression literal)
      predicates.putIfAbsent(property, literal.getValue());
    else if (RowIndependentValues.isParameterDerived(value))
      predicates.putIfAbsent(property, value);
  }

  /**
   * Extracts IN-list predicates ({@code variable.prop IN [c1, c2, ...]}) from WHERE clauses for a
   * given variable (issue #5306). Only membership tests against a constant list (literals and/or
   * query parameters) are returned, since those are the ones that can drive a static index seek.
   * {@code NOT IN} is excluded (it is an anti-membership, not seekable).
   *
   * @param variable the variable name to search for
   * @param plan     the logical plan containing WHERE clauses
   * @return map of property names to the list of value expressions to seek
   */
  private Map<String, InListOperand> extractInListPredicates(final String variable, final LogicalPlan plan) {
    final Map<String, InListOperand> predicates = new LinkedHashMap<>();

    if (plan.getWhereFilters() == null || plan.getWhereFilters().isEmpty())
      return predicates;

    for (final WhereClause whereClause : plan.getWhereFilters())
      extractInListPredicatesFromExpression(variable, whereClause.getConditionExpression(), predicates);

    return predicates;
  }

  private void extractInListPredicatesFromExpression(final String variable, final BooleanExpression expression,
      final Map<String, InListOperand> predicates) {
    if (expression == null)
      return;

    if (expression instanceof BooleanWrapperExpression wrapper) {
      extractInListPredicatesFromExpression(variable, wrapper.getBooleanExpression(), predicates);
      return;
    }

    // Only AND lets us treat a branch as an independent, always-applied predicate. OR/XOR/NOT do not.
    if (expression instanceof LogicalExpression logical) {
      if (logical.getOperator() == LogicalExpression.Operator.AND) {
        extractInListPredicatesFromExpression(variable, logical.getLeft(), predicates);
        extractInListPredicatesFromExpression(variable, logical.getRight(), predicates);
      }
      return;
    }

    if (expression instanceof InExpression inExpr) {
      // No negated form to decline: Cypher has no NOT IN operator. The negation is written NOT x IN list and
      // parses as a TernaryLogicalExpression(NOT) around this node, which this walk has no branch for and so
      // never descends into - the predicate is not extracted at all rather than extracted and then rejected.
      if (!(inExpr.getExpression() instanceof PropertyAccessExpression propAccess))
        return;
      if (!propAccess.getVariableName().equals(variable))
        return;

      // A parenthesized list literal (x IN [a, b, c]) is unwrapped to its elements, and only constant ones (literals /
      // parameters) can seed a static anchor seek. A single parameter is allowed too (it resolves to a whole list at
      // runtime, e.g. x IN $ids), and so is a constant list expression such as x IN range(1, 3) (issue #11890).
      final InListOperand operand = seekableInListValues(inExpr);
      if (operand == null)
        return;

      predicates.putIfAbsent(propAccess.getPropertyName(), operand);
    }
  }

  /** The single-property index over {@code propertyName} keyed by item, or null: its key is one item of the list, not the list. */
  private static IndexStatistics findByItemIndex(final List<IndexStatistics> indexes, final String propertyName) {
    if (indexes == null)
      return null;
    final String byItem = propertyName + ColumnarIndex.BY_ITEM_SUFFIX;
    for (final IndexStatistics index : indexes)
      if (index.getPropertyNames().size() == 1 && index.getPropertyNames().getFirst().equals(byItem))
        return index;
    return null;
  }

  /**
   * The list properties of {@code variable} a WHERE conjunct tests for one constant item, by property (issue #13115): a literal or a
   * parameter {@code IN variable.property}, and {@code ANY(x IN variable.property WHERE x = <constant>)}, the same test written as a
   * list predicate. Only the top-level AND chain is read, so a predicate that is not always applied (under OR, XOR or NOT) is never
   * taken for one. The value is kept as {@link #putSeekValue} keeps it, and a null literal is left out: null is a member of no
   * list, and the scan says so.
   */
  private Map<String, Object> extractListMembershipPredicates(final String variable, final LogicalPlan plan) {
    final Map<String, Object> predicates = new LinkedHashMap<>();
    if (plan.getWhereFilters() != null)
      for (final WhereClause whereClause : plan.getWhereFilters())
        collectListMembership(variable, whereClause.getConditionExpression(), predicates);
    return predicates;
  }

  private void collectListMembership(final String variable, final BooleanExpression expression, final Map<String, Object> predicates) {
    if (expression instanceof BooleanWrapperExpression wrapper)
      collectListMembership(variable, wrapper.getBooleanExpression(), predicates);
    else if (expression instanceof LogicalExpression logical) {
      if (logical.getOperator() == LogicalExpression.Operator.AND) {
        collectListMembership(variable, logical.getLeft(), predicates);
        collectListMembership(variable, logical.getRight(), predicates);
      }
    } else if (expression instanceof InExpression in) {
      // x IN var.list: the right side is the property itself, one expression (a list literal or a parameter there is the IN-list seek)
      if (in.getList() != null && in.getList().size() == 1 && in.getList().getFirst() instanceof PropertyAccessExpression list
          && list.getVariableName().equals(variable))
        putSeekValue(predicates, list.getPropertyName(), in.getExpression());
    } else if (expression instanceof BooleanCoercionExpression coercion
        && coercion.getExpression() instanceof ListPredicateExpression any
        && any.getPredicateType() == ListPredicateExpression.PredicateType.ANY
        && any.getListExpression() instanceof PropertyAccessExpression list && list.getVariableName().equals(variable)) {
      // ANY(x IN var.list WHERE x = <constant>), the constant on either side of the equality
      final ComparisonExpression equality = equalityOf(any.getWhereExpression());
      if (equality == null)
        return;
      if (isItemVariable(equality.getLeft(), any.getVariable()))
        putSeekValue(predicates, list.getPropertyName(), equality.getRight());
      else if (isItemVariable(equality.getRight(), any.getVariable()))
        putSeekValue(predicates, list.getPropertyName(), equality.getLeft());
    }
  }

  private static ComparisonExpression equalityOf(final Expression expression) {
    final ComparisonExpression comparison = switch (expression) {
      case ComparisonExpressionWrapper wrapper -> wrapper.getComparison();
      case BooleanWrapperExpression wrapper when wrapper.getBooleanExpression() instanceof ComparisonExpression inner -> inner;
      case null, default -> null;
    };
    return comparison != null && comparison.getOperator() == ComparisonExpression.Operator.EQUALS ? comparison : null;
  }

  private static boolean isItemVariable(final Expression expression, final String itemVariable) {
    return expression instanceof VariableExpression variable && variable.getVariableName().equals(itemVariable);
  }

  /**
   * The values one property is sought with by an OR's disjuncts (issue #8723). {@code scalar} holds, by identity, the ones that
   * are the operand of an equality: a parameter there that resolves to a collection is one value to compare, not a list to
   * split into keys as an IN-list's is.
   */
  private static final class SeekValues {
    final List<Expression> values = new ArrayList<>();
    final Set<Expression>  scalar = Collections.newSetFromMap(new IdentityHashMap<>());
    // The elements that are the whole right side of an IN, which has to be a list (issue #10541)
    final Set<Expression>  whole  = Collections.newSetFromMap(new IdentityHashMap<>());

    InListValues toInList() {
      return new InListValues(values, scalar, whole);
    }
  }

  /**
   * What an IN predicate on one property is sought with: its elements, and whether they are the whole right side (an IN over one
   * parameter or variable, {@code x IN $ids}, which has to resolve to a list and is split into one key per item) and not the items of a
   * list literal ({@code x IN [$a, $b]}, where each is one key whatever it resolves to) (issue #10541).
   */
  private record InListOperand(List<Expression> elements, boolean wholeRightSide) {
  }

  private static Set<Expression> wholeRightSides(final InListOperand operand) {
    if (!operand.wholeRightSide())
      return Collections.emptySet();
    final Set<Expression> whole = Collections.newSetFromMap(new IdentityHashMap<>());
    whole.addAll(operand.elements());
    return whole;
  }

  /**
   * Costs an OR of index-served predicates on different properties as a union of one index seek per property, the shape
   * SQL plans for {@code WHERE x = 1 OR s = 'a'} (issue #8723). All-or-nothing: a property without an index would need a
   * scan of the whole label to answer its disjunct, so the union is then not worth it and the caller falls back.
   *
   * @return the union anchor, or {@code null} when some property has no index
   */
  private AnchorSelection tryUnionIndexSeek(final LogicalNode node, final String label, final long typeCount,
      final Map<String, SeekValues> branches) {
    final List<IndexStatistics> indexes = statisticsProvider.getIndexesForType(label);
    final List<AnchorSelection.UnionIndexSeek> seeks = new ArrayList<>(branches.size());
    double totalCost = 0;
    long estimatedRows = 0;

    for (final Map.Entry<String, SeekValues> branch : branches.entrySet()) {
      final String propertyName = branch.getKey();
      final List<Expression> values = branch.getValue().values;
      final IndexStatistics indexStats = findEqualitySeekIndex(indexes, propertyName, Set.of(propertyName));
      if (indexStats == null)
        return null;

      // Always the IN-list form: a single `x IN $xs` is one parameter that resolves to a whole list at runtime, which a plain
      // equality seek would look up as one key
      final Object value = branch.getValue().toInList();
      final double perSeekSelectivity = seekSelectivity(indexStats, 1, typeCount);
      final long nValues = seekValueCount(values, typeCount);
      totalCost += nValues * costModel.estimateIndexSeekCost(label, propertyName, perSeekSelectivity);
      estimatedRows += resolvesOneRow(indexStats, 1) ? nValues : Math.round(nValues * typeCount * perSeekSelectivity);
      seeks.add(new AnchorSelection.UnionIndexSeek(propertyName, value, indexStats, List.of(value)));
    }

    // A union of unselective seeks loads a large share of the label one random access at a time: the scan is cheaper then
    if (totalCost >= costModel.estimateScanCost(label))
      return null;

    return new AnchorSelection(node.getVariable(), node, seeks, totalCost, Math.min(typeCount, Math.max(1, estimatedRows)));
  }

  /**
   * An OR of equalities and IN-lists on one indexed property is the multi-value seek an IN-list is (issue #8723).
   */
  private AnchorSelection trySingleOrSeek(final LogicalNode node, final String label, final long typeCount,
      final Map<String, SeekValues> branches, final Map<String, Object> allPredicates) {
    final Map.Entry<String, SeekValues> only = branches.entrySet().iterator().next();
    final String propertyName = only.getKey();
    final IndexStatistics indexStats = findEqualitySeekIndex(statisticsProvider.getIndexesForType(label), propertyName,
        allPredicates.keySet());
    if (indexStats == null)
      return null;

    final InListValues inListValues = only.getValue().toInList();
    final List<Object> keyValues = collectKeyPrefixValues(indexStats, allPredicates, inListValues);
    final long nValues = seekValueCount(only.getValue().values, typeCount);
    final double perSeekSelectivity = seekSelectivity(indexStats, keyValues.size(), typeCount);
    final long estimatedRows = resolvesOneRow(indexStats, keyValues.size()) ?
        nValues :
        Math.min(typeCount, Math.round(nValues * typeCount * perSeekSelectivity));
    final double cost = nValues * costModel.estimateIndexSeekCost(label, propertyName, perSeekSelectivity);
    return new AnchorSelection(node.getVariable(), node, true, indexStats, propertyName, inListValues, keyValues, cost,
        estimatedRows);
  }

  /**
   * Finds, in the WHERE clauses, a top-level conjunct that is an OR every disjunct of which an index seek on
   * {@code variable} can serve, and returns the values each property is sought with (issue #8723). A disjunct is an
   * equality or an IN-list of literals and parameters on a property of the variable, or an AND with at least one such
   * conjunct: the rest of the AND only narrows what the seek found, and the WHERE is re-evaluated above the anchor.
   * Disjuncts on the same property are merged, so {@code x = 1 OR x = 2} comes back as one property with two values.
   *
   * @return property name to the values to seek, in the order written, or {@code null} when no conjunct qualifies
   */
  private Map<String, SeekValues> extractOrSeekBranches(final String variable, final LogicalPlan plan) {
    if (plan.getWhereFilters() == null)
      return null;
    for (final WhereClause whereClause : plan.getWhereFilters()) {
      final Map<String, SeekValues> branches = orSeekBranchesOfConjunct(variable, whereClause.getConditionExpression());
      if (branches != null)
        return branches;
    }
    return null;
  }

  private Map<String, SeekValues> orSeekBranchesOfConjunct(final String variable, final BooleanExpression expression) {
    if (expression instanceof BooleanWrapperExpression wrapper)
      return orSeekBranchesOfConjunct(variable, wrapper.getBooleanExpression());
    if (!(expression instanceof LogicalExpression logical))
      return null;
    if (logical.getOperator() == LogicalExpression.Operator.AND) {
      final Map<String, SeekValues> left = orSeekBranchesOfConjunct(variable, logical.getLeft());
      return left != null ? left : orSeekBranchesOfConjunct(variable, logical.getRight());
    }
    if (logical.getOperator() != LogicalExpression.Operator.OR)
      return null;
    final Map<String, SeekValues> branches = new LinkedHashMap<>();
    return collectSeekDisjuncts(variable, logical, branches) ? branches : null;
  }

  private boolean collectSeekDisjuncts(final String variable, final BooleanExpression expression,
      final Map<String, SeekValues> branches) {
    if (expression instanceof BooleanWrapperExpression wrapper)
      return collectSeekDisjuncts(variable, wrapper.getBooleanExpression(), branches);

    if (expression instanceof LogicalExpression logical) {
      if (logical.getOperator() == LogicalExpression.Operator.OR)
        return collectSeekDisjuncts(variable, logical.getLeft(), branches)
            && collectSeekDisjuncts(variable, logical.getRight(), branches);
      if (logical.getOperator() == LogicalExpression.Operator.AND) {
        // One seekable conjunct is enough: the seek finds a superset of the rows the AND keeps
        final Map<String, SeekValues> left = new LinkedHashMap<>();
        if (collectSeekDisjuncts(variable, logical.getLeft(), left)) {
          mergeSeekBranches(branches, left);
          return true;
        }
        final Map<String, SeekValues> right = new LinkedHashMap<>();
        if (collectSeekDisjuncts(variable, logical.getRight(), right)) {
          mergeSeekBranches(branches, right);
          return true;
        }
      }
      return false;
    }

    if (expression instanceof InExpression inExpr) {
      if (!(inExpr.getExpression() instanceof PropertyAccessExpression access) || !access.getVariableName().equals(variable))
        return false;
      final InListOperand operand = seekableInListValues(inExpr);
      if (operand == null)
        return false;
      final SeekValues target = branches.computeIfAbsent(access.getPropertyName(), k -> new SeekValues());
      target.values.addAll(operand.elements());
      if (operand.wholeRightSide())
        target.whole.addAll(operand.elements());
      return true;
    }

    if (expression instanceof ComparisonExpression comparison && comparison.getOperator() == ComparisonExpression.Operator.EQUALS) {
      final Expression left = comparison.getLeft();
      final Expression right = comparison.getRight();
      if (left instanceof PropertyAccessExpression access && access.getVariableName().equals(variable) && isConstant(right)) {
        addEquality(branches, access.getPropertyName(), right);
        return true;
      }
      if (right instanceof PropertyAccessExpression access && access.getVariableName().equals(variable) && isConstant(left)) {
        addEquality(branches, access.getPropertyName(), left);
        return true;
      }
    }
    return false;
  }

  private static void mergeSeekBranches(final Map<String, SeekValues> into, final Map<String, SeekValues> from) {
    for (final Map.Entry<String, SeekValues> entry : from.entrySet()) {
      final SeekValues target = into.computeIfAbsent(entry.getKey(), k -> new SeekValues());
      target.values.addAll(entry.getValue().values);
      target.scalar.addAll(entry.getValue().scalar);
      target.whole.addAll(entry.getValue().whole);
    }
  }

  private static void addEquality(final Map<String, SeekValues> branches, final String property, final Expression operand) {
    final SeekValues seekValues = branches.computeIfAbsent(property, k -> new SeekValues());
    seekValues.values.add(operand);
    seekValues.scalar.add(operand);
  }

  /**
   * How many keys the seek of these IN values looks up, as far as the plan can tell: one per value a caller passes or writes
   * ({@code 7}, {@code $id}, {@code $ids}, whose length only the execution knows, as the plan is cached across parameter values),
   * and for a list the statement computes ({@code range(0, 59999)}, {@code [1, 2] + [3]}) the items it yields, at most the label
   * count, since a longer list is answered by reading the label (issue #11890). Costed as one key, such a list would make a
   * long {@code range()} look as selective as a single equality, and take the anchor from a node that has one.
   */
  private static long seekValueCount(final List<Expression> values, final long typeCount) {
    final long labelCount = Math.max(1L, typeCount);
    long count = 0L;
    for (final Expression value : values) {
      if (isConstant(value))
        count++;
      else {
        final long size = computedListSize(value);
        count += size < 0L ? labelCount : Math.min(size, labelCount);
      }
    }
    return Math.max(1L, count);
  }

  /**
   * An upper bound of the items a constant list expression yields, read from its literals, or -1 when only the execution knows it
   * ({@code range($from, $to)}): a list literal, a {@code range} of integer literals, a concatenation, a {@code reverse} and a
   * comprehension (its source bounds it, a WHERE only drops items).
   */
  private static long computedListSize(final Expression expression) {
    if (expression instanceof ListExpression list)
      return list.getElements().size();
    if (expression instanceof ListComprehensionExpression comprehension)
      return computedListSize(comprehension.getListExpression());
    if (expression instanceof ArithmeticExpression arithmetic) {
      if (arithmetic.getOperator() != ArithmeticExpression.Operator.ADD)
        return -1L;
      final long left = computedListSize(arithmetic.getLeft());
      final long right = computedListSize(arithmetic.getRight());
      return left < 0L || right < 0L ? -1L : left + right;
    }
    if (expression instanceof FunctionCallExpression call) {
      final List<Expression> arguments = call.getArguments();
      if ("reverse".equals(call.getFunctionName()) && arguments.size() == 1)
        return computedListSize(arguments.get(0));
      if ("range".equals(call.getFunctionName()) && (arguments.size() == 2 || arguments.size() == 3)) {
        final long[] bounds = new long[3];
        bounds[2] = 1L;
        for (int i = 0; i < arguments.size(); i++) {
          if (!(arguments.get(i) instanceof LiteralExpression literal) || !(literal.getValue() instanceof Long
              || literal.getValue() instanceof Integer))
            return -1L;
          bounds[i] = ((Number) literal.getValue()).longValue();
        }
        final long step = bounds[2];
        if (step == 0L)
          return -1L;
        final double span = ((double) bounds[1] - bounds[0]) / step;
        return span < 0 ? 0L : (long) Math.min(Long.MAX_VALUE / 2, Math.floor(span) + 1);
      }
    }
    return -1L;
  }

  /** A value a node seek can be built from before any row exists (issue #11480), see {@link RowIndependentValues#isParameterDerived}. */
  private static boolean isConstant(final Expression expression) {
    return RowIndependentValues.isParameterDerived(expression);
  }

  /**
   * What a seek can look up for an IN predicate, or {@code null} when it cannot: the list is empty, or an element only a row can
   * evaluate.
   * <ul>
   *   <li>the items of a list literal of literals and parameters ({@code x IN [1, $a]}), one key each;</li>
   *   <li>a parameter or a part of one ({@code x IN $ids}), the whole right side, a list split into one key per item;</li>
   *   <li>a constant list expression ({@code x IN range(1, 3)}, {@code x IN [1, 2] + [3]}, {@code x IN [x IN range(1, 3) | x * 10]}),
   *   the whole right side too, evaluated once per execution as {@link InExpression#isConstantList} evaluates it for the filter,
   *   which before this scanned the label where {@code WITH range(1, 3) AS ids ... x IN ids} sought the index (issue #11890).</li>
   * </ul>
   */
  private static InListOperand seekableInListValues(final InExpression inExpr) {
    final List<Expression> list = inExpr.getList();
    if (list == null || list.isEmpty())
      return null;
    final boolean literal = list.size() == 1 && list.get(0) instanceof ListExpression;
    final List<Expression> elements = literal ? ((ListExpression) list.get(0)).getElements() : list;
    if (elements.isEmpty())
      return null;
    if (allConstant(elements))
      // x IN $ids or x IN $m.k is one expression that is not a list literal: the whole right side
      return new InListOperand(elements, !literal && list.size() == 1);
    if (list.size() == 1 && InExpression.isConstantList(list.get(0)))
      return new InListOperand(list, true);
    return null;
  }

  private static boolean allConstant(final List<Expression> elements) {
    for (final Expression element : elements)
      if (!isConstant(element))
        return false;
    return true;
  }

  /**
   * Extract range predicates (<, >, <=, >=) from WHERE clauses that can be used for index range scans.
   * Returns a map of property names to list of range predicates.
   *
   * Examples:
   * - WHERE age > 18 AND age < 65  → {age: [RangePredicate(>, 18), RangePredicate(<, 65)]}
   * - WHERE date >= $start         → {date: [RangePredicate(>=, $start)]}
   */
  private Map<String, List<RangePredicate>> extractRangePredicates(final String variable, final String label,
      final LogicalPlan plan) {
    final Map<String, List<RangePredicate>> predicates = new LinkedHashMap<>();

    if (plan.getWhereFilters() == null || plan.getWhereFilters().isEmpty()) {
      return predicates;
    }

    for (final WhereClause whereClause : plan.getWhereFilters()) {
      final BooleanExpression condition = whereClause.getConditionExpression();
      if (condition == null) {
        continue;
      }

      extractRangePredicatesFromExpression(variable, label, condition, predicates);
    }

    return predicates;
  }

  /**
   * Recursively extract range predicates from a boolean expression.
   * Handles AND/OR logic to find all range comparisons.
   */
  private void extractRangePredicatesFromExpression(final String variable,
                                                     final String label,
                                                     final BooleanExpression expression,
                                                     final Map<String, List<RangePredicate>> predicates) {
    // Handle comparison expressions
    if (expression instanceof ComparisonExpression) {
      final ComparisonExpression comparison =
              (ComparisonExpression) expression;

      // Only handle range operators: <, >, <=, >=
      final ComparisonExpression.Operator operator = comparison.getOperator();
      if (operator != ComparisonExpression.Operator.LESS_THAN &&
          operator != ComparisonExpression.Operator.GREATER_THAN &&
          operator != ComparisonExpression.Operator.LESS_THAN_OR_EQUAL &&
          operator != ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL) {
        return;
      }

      final Expression left = comparison.getLeft();
      final Expression right = comparison.getRight();

      // Pattern: property < value  (e.g., age < 65)
      if (left instanceof PropertyAccessExpression) {
        final PropertyAccessExpression propAccess =
                (PropertyAccessExpression) left;

        if (propAccess.getVariableName().equals(variable)) {
          final String propertyName = propAccess.getPropertyName();
          Object value;
          boolean isParameter = false;

          if (right instanceof LiteralExpression) {
            value = ((LiteralExpression) right).getValue();
          } else if (right instanceof ParameterExpression) {
            isParameter = true;
            value = ((ParameterExpression) right).getParameterName();
          } else if (isRangeBound(right, label, propertyName)) {
            // A field of a parameter, $d.from (issue #11480), or a function of one, datetime($from): resolved by the scan
            value = right;
          } else {
            return; // A bound only a row can give
          }

          final RangePredicate predicate = new RangePredicate(propertyName, operator, value, isParameter);
          predicates.computeIfAbsent(propertyName, k -> new ArrayList<>()).add(predicate);
        }
      }

      // Pattern: value > property  (e.g., 65 > age) - need to flip operator
      if (right instanceof PropertyAccessExpression) {
        final PropertyAccessExpression propAccess =
                (PropertyAccessExpression) right;

        if (propAccess.getVariableName().equals(variable)) {
          final String propertyName = propAccess.getPropertyName();
          Object value;
          boolean isParameter = false;

          if (left instanceof LiteralExpression) {
            value = ((LiteralExpression) left).getValue();
          } else if (left instanceof ParameterExpression) {
            isParameter = true;
            value = ((ParameterExpression) left).getParameterName();
          } else if (isRangeBound(left, label, propertyName)) {
            value = left;
          } else {
            return; // A bound only a row can give
          }

          // Flip the operator: 65 > age  becomes  age < 65
          final ComparisonExpression.Operator flippedOperator = flipOperator(operator);
          final RangePredicate predicate = new RangePredicate(propertyName, flippedOperator, value, isParameter);
          predicates.computeIfAbsent(propertyName, k -> new ArrayList<>()).add(predicate);
        }
      }
    }

    // prop STARTS WITH 'abc' is the range [abc, abd) on an ordered index (issue #8666). The predicate stays in the WHERE
    // as a filter, so what the range returns beyond it (a different collation, a non-string key) is dropped there.
    if (expression instanceof StringMatchExpression match
        && match.getMatchType() == StringMatchExpression.MatchType.STARTS_WITH
        && match.getExpression() instanceof PropertyAccessExpression propAccess
        && propAccess.getVariableName().equals(variable)) {
      final Expression pattern = match.getPattern();
      if (pattern instanceof LiteralExpression literal) {
        if (literal.getValue() instanceof String prefix && !prefix.isEmpty())
          predicates.computeIfAbsent(propAccess.getPropertyName(), k -> new ArrayList<>())
              .addAll(RangePredicate.forPrefix(propAccess.getPropertyName(), prefix, false));
      } else if (pattern instanceof ParameterExpression parameter)
        predicates.computeIfAbsent(propAccess.getPropertyName(), k -> new ArrayList<>())
            .addAll(RangePredicate.forPrefix(propAccess.getPropertyName(), parameter.getParameterName(), true));
    }

    // n.p IS NOT NULL is the whole of an index that holds one entry for every record whose p is not null and none for the
    // others: a range with no bound (issue #12285). tryRangeScan accepts it only on such an index; the condition stays in the
    // WHERE above the anchor like every range predicate.
    if (expression instanceof IsNullExpression isNull && isNull.isNot()
        && isNull.getExpression() instanceof PropertyAccessExpression propAccess && propAccess.getVariableName().equals(variable))
      predicates.computeIfAbsent(propAccess.getPropertyName(), k -> new ArrayList<>());

    // Handle AND expressions - both sides may contain range predicates
    if (expression instanceof LogicalExpression) {
      final LogicalExpression logicalExpr =
              (LogicalExpression) expression;

      if (logicalExpr.getOperator() == LogicalExpression.Operator.AND) {
        extractRangePredicatesFromExpression(variable, label, logicalExpr.getLeft(), predicates);
        if (logicalExpr.getRight() != null) {
          extractRangePredicatesFromExpression(variable, label, logicalExpr.getRight(), predicates);
        }
      }
      // Note: OR expressions are NOT handled for range index scans
      // WHERE age < 18 OR age > 65 cannot use a single range scan
    }
  }

  /**
   * Whether the scan can start or end at {@code value}: what the caller passed, or a value computed from it when the property has keys
   * such a value can bound. Any other computed bound is left to the WHERE: with no other bound, its range is the whole index.
   */
  private boolean isRangeBound(final Expression value, final String label, final String propertyName) {
    return RowIndependentValues.isParameterDerived(value) || RowIndependentValues.isRangeBound(value)
        && NodeIndexRangeScan.takesComputedBound(statisticsProvider.getPropertyType(label, propertyName));
  }

  /**
   * Flip comparison operator when value and property are reversed.
   * Examples: 65 > age becomes age < 65
   */
  private ComparisonExpression.Operator flipOperator(
          final ComparisonExpression.Operator operator) {
    switch (operator) {
      case LESS_THAN:
        return ComparisonExpression.Operator.GREATER_THAN;
      case GREATER_THAN:
        return ComparisonExpression.Operator.LESS_THAN;
      case LESS_THAN_OR_EQUAL:
        return ComparisonExpression.Operator.GREATER_THAN_OR_EQUAL;
      case GREATER_THAN_OR_EQUAL:
        return ComparisonExpression.Operator.LESS_THAN_OR_EQUAL;
      default:
        return operator;
    }
  }

  /**
   * Determines if a node should use index seek vs full scan.
   * Used for cost comparison.
   *
   * @param node  the node to evaluate
   * @param label the node's label/type
   * @return true if index seek should be used
   */
  public boolean shouldUseIndex(final LogicalNode node, final String label) {
    final Map<String, Object> properties = node.getProperties();

    if (properties == null || properties.isEmpty()) {
      return false; // No predicates, can't use index
    }

    final List<IndexStatistics> indexes = statisticsProvider.getIndexesForType(label);
    if (indexes == null || indexes.isEmpty()) {
      return false; // No indexes available
    }

    // Check if any property has an index
    for (final String propertyName : properties.keySet()) {
      if (findEqualitySeekIndex(indexes, propertyName, properties.keySet()) != null) {
        return true; // Index available for this property
      }
    }

    return false;
  }
}
