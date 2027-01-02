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
package com.arcadedb.query.opencypher.optimizer.rules;

import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.executor.operators.MultiTypeNodeSeek;
import com.arcadedb.query.opencypher.executor.operators.NodeByIdSeek;
import com.arcadedb.query.opencypher.executor.operators.NodeByLabelDisjunctionIndexSeek;
import com.arcadedb.query.opencypher.executor.operators.AllNodesScan;
import com.arcadedb.query.opencypher.executor.operators.NodeByLabelDisjunctionScan;
import com.arcadedb.query.opencypher.executor.operators.NodeByLabelScan;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexRangeScan;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexSeek;
import com.arcadedb.query.opencypher.executor.operators.NodeIndexUnionSeek;
import com.arcadedb.query.opencypher.executor.operators.NodeTextIndexSearch;
import com.arcadedb.query.opencypher.executor.operators.PhysicalOperator;
import com.arcadedb.query.opencypher.optimizer.plan.AnchorSelection;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.optimizer.statistics.CostModel;
import com.arcadedb.query.opencypher.optimizer.statistics.IndexStatistics;
import com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider;

import java.util.ArrayList;
import java.util.List;

/**
 * Optimization rule that decides between index seek and full table scan.
 * <p>
 * Decision Formula:
 * Use index if:
 * 1. index_cost < scan_cost
 * 2. AND selectivity < 0.1 (10% threshold)
 * <p>
 * Expected Speedup: 10-100x for selective queries
 * <p>
 * Example:
 * Query: MATCH (n:Person {id: 123}) RETURN n
 * Before: Full scan of 10,000 Person nodes → Cost: 10,000
 * After:  Index seek on Person.id → Cost: 5.1
 * Speedup: 1,960x faster ⚡
 */
public class IndexSelectionRule implements OptimizationRule {
  private final StatisticsProvider statisticsProvider;
  private final CostModel costModel;

  public IndexSelectionRule(final StatisticsProvider statisticsProvider, final CostModel costModel) {
    this.statisticsProvider = statisticsProvider;
    this.costModel = costModel;
  }

  @Override
  public String getRuleName() {
    return "IndexSelection";
  }

  @Override
  public int getPriority() {
    return 10; // Highest priority - run first
  }

  @Override
  public String getDescription() {
    return "Selects between index seek and full table scan based on cost estimation";
  }

  @Override
  public boolean isApplicable(final LogicalPlan logicalPlan) {
    // Always applicable - we always need to choose scan vs seek for anchor
    return !logicalPlan.getPatternNodes().isEmpty();
  }

  @Override
  public PhysicalPlan apply(final LogicalPlan logicalPlan, final PhysicalPlan physicalPlan) {
    // This rule is typically applied during anchor selection
    // For now, it's integrated into the optimizer's main flow
    // Future: Could be used to retrofit plans with better index choices

    // If physical plan already exists, don't modify
    if (physicalPlan != null) {
      return physicalPlan;
    }

    // Create initial physical plan based on anchor selection
    // This is a placeholder - actual implementation happens in CypherOptimizer
    return physicalPlan;
  }

  /**
   * Decides whether to use index seek, range scan, or full scan for a given anchor.
   *
   * @param anchor the selected anchor node
   * @return physical operator (NodeIndexSeek, NodeIndexRangeScan, or NodeByLabelScan)
   */
  public PhysicalOperator createAnchorOperator(final AnchorSelection anchor) {
    final List<String> labels = anchor.getNode().getLabels();

    // A node pinned by id is fetched by RID, whatever its labels (issue #12134): the seek checks them, a disjunction included
    if (anchor.isIdSeek())
      return new NodeByIdSeek(anchor.getVariable(), labels, anchor.getNode().isLabelDisjunction(), anchor.getIds(),
          anchor.getEstimatedCost(), anchor.getEstimatedCardinality());

    // No label: any vertex satisfies the pattern (#15730)
    if (anchor.isMultiTypeSeek()) {
      final AnchorSelection.MultiTypeSeek seek = anchor.getMultiTypeSeek();
      return new MultiTypeNodeSeek(anchor.getVariable(), seek.pinned(), seek.inList(), seek.inListProperty(), anchor.getEstimatedCost(),
          anchor.getEstimatedCardinality());
    }
    if (labels.isEmpty())
      return new AllNodesScan(anchor.getVariable(), anchor.getEstimatedCost(), anchor.getEstimatedCardinality());

    // Label disjunction (n:A|B) requires scanning each label type separately — a composite
    // type A~B would not exist in the schema, so NodeByLabelScan would return 0 rows.
    if (anchor.getNode().isLabelDisjunction() && labels.size() > 1) {
      // An equality predicate resolved by an index on every root type (issue #6397): union the per-root
      // seeks instead of the full scan below. AnchorSelector only ever produces this shape all-or-nothing,
      // so every entry here is guaranteed indexable.
      if (anchor.isDisjunctionIndexSeek()) {
        final int rootCount = anchor.getDisjunctionIndexSeeks().size();
        final List<NodeIndexSeek> perRootSeeks = new ArrayList<>(rootCount);
        for (final AnchorSelection.DisjunctionIndexSeek rootSeek : anchor.getDisjunctionIndexSeeks()) {
          final IndexStatistics index = rootSeek.index();
          perRootSeeks.add(new NodeIndexSeek(
              anchor.getVariable(),
              rootSeek.typeName(),
              anchor.getPropertyName(),
              anchor.getPropertyValue(),
              index.getIndexName(),
              index.getPropertyNames(),
              rootSeek.keyValues(),
              anchor.getEstimatedCost() / rootCount,
              // At least 1, not floored to 0 by integer division on a small total (issue #6397 review): every
              // root that reached this point has its own usable index, so its seek returns at least one row on
              // a hit, however small a slice of the anchor's total estimate that root was assigned.
              Math.max(1, anchor.getEstimatedCardinality() / rootCount)
          ));
        }
        return new NodeByLabelDisjunctionIndexSeek(
            anchor.getVariable(),
            perRootSeeks,
            anchor.getEstimatedCost(),
            anchor.getEstimatedCardinality()
        );
      }

      return new NodeByLabelDisjunctionScan(
          anchor.getVariable(),
          labels,
          anchor.getEstimatedCost(),
          anchor.getEstimatedCardinality()
      );
    }

    // For conjunction labels (n:A:B) use the composite type name
    final String labelToUse = Labels.getCompositeTypeName(labels);

    if (anchor.isUnionIndexSeek()) {
      // An OR of index-served predicates (issue #8723): one seek per disjunct, de-duplicated
      final int seekCount = anchor.getUnionIndexSeeks().size();
      final List<NodeIndexSeek> seeks = new ArrayList<>(seekCount);
      for (final AnchorSelection.UnionIndexSeek branch : anchor.getUnionIndexSeeks())
        seeks.add(new NodeIndexSeek(anchor.getVariable(), labelToUse, branch.propertyName(), branch.value(),
            branch.index().getIndexName(), branch.index().getPropertyNames(), branch.keyValues(),
            anchor.getEstimatedCost() / seekCount, Math.max(1, anchor.getEstimatedCardinality() / seekCount)));
      return new NodeIndexUnionSeek(anchor.getVariable(), seeks, anchor.getEstimatedCost(), anchor.getEstimatedCardinality());
    }

    if (anchor.isTextSearch()) {
      // CONTAINS, STARTS WITH or ENDS WITH answered by the trigrams of a TEXT index (issue #13472)
      final NodeTextIndexSearch search = new NodeTextIndexSearch(anchor.getVariable(), labelToUse, anchor.getPropertyName(),
          anchor.getTextSearch().matchType(), anchor.getTextSearch().pattern(), anchor.getIndex().getIndexName(),
          anchor.getEstimatedCost(), anchor.getEstimatedCardinality());
      // the label scan a pattern too short for a trigram falls back to keeps the partition pruning of the inline properties
      search.setPatternProperties(anchor.getNode().getProperties());
      return search;
    }

    if (anchor.useIndex()) {
      if (anchor.isRangeScan()) {
        final NodeIndexRangeScan scan = createRangeScan(anchor, labelToUse);
        for (final AnchorSelection alternative : anchor.getAlternatives())
          if (alternative.isRangeScan())
            scan.addAlternative(createRangeScan(alternative, labelToUse));
          else
            scan.setEqualityAlternative(createSeek(alternative, labelToUse));
        return scan;
      } else {
        final NodeIndexSeek seek = createSeek(anchor, labelToUse);
        if (!anchor.getAlternatives().isEmpty()) {
          final List<NodeIndexRangeScan> ranges = new ArrayList<>(anchor.getAlternatives().size());
          for (final AnchorSelection alternative : anchor.getAlternatives())
            ranges.add(createRangeScan(alternative, labelToUse));
          seek.setRangeAlternatives(ranges);
        }
        return seek;
      }
    } else {
      final NodeByLabelScan scan = new NodeByLabelScan(
          anchor.getVariable(),
          labelToUse,
          anchor.getEstimatedCost(),
          anchor.getEstimatedCardinality()
      );
      // Lets a partitioned type be read through the single bucket its pinned partition values map to
      scan.setPatternProperties(anchor.getNode().getProperties());
      return scan;
    }
  }

  private static NodeIndexSeek createSeek(final AnchorSelection seek, final String label) {
    return new NodeIndexSeek(seek.getVariable(), label, seek.getPropertyName(), seek.getPropertyValue(), seek.getIndex().getIndexName(),
        seek.getIndex().getPropertyNames(), seek.getKeyValues(), seek.getEstimatedCost(), seek.getEstimatedCardinality());
  }

  private static NodeIndexRangeScan createRangeScan(final AnchorSelection range, final String label) {
    return new NodeIndexRangeScan(range.getVariable(), label, range.getPropertyName(), range.getRangePredicates(),
        range.getIndex().getIndexName(), range.getIndex().getPropertyNames(), range.getEstimatedCost(), range.getEstimatedCardinality());
  }

  /**
   * Compares index seek cost vs full scan cost.
   *
   * @param typeName     type name
   * @param typeCount    total records in type
   * @param selectivity  estimated selectivity (0.0-1.0)
   * @return true if index is more cost-effective
   */
  public boolean shouldUseIndex(final String typeName, final long typeCount, final double selectivity) {
    final long estimatedRows = (long) (typeCount * selectivity);

    final double scanCost = costModel.estimateScanCost(typeName);
    // Compute index cost directly using formula
    final double indexCost = costModel.INDEX_SEEK_COST + (estimatedRows * costModel.INDEX_LOOKUP_COST_PER_ROW);

    // Use index if:
    // 1. It's cheaper than scan
    // 2. AND selectivity is good enough (< 10%)
    return indexCost < scanCost && selectivity < 0.1;
  }
}
