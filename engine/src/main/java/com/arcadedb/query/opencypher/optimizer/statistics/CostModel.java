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
package com.arcadedb.query.opencypher.optimizer.statistics;

import com.arcadedb.query.opencypher.ast.RelationshipPattern;

/**
 * Cost model for query optimization.
 * Provides cost estimation and selectivity estimation based on heuristics.
 *
 * Cost constants are tunable for different workloads.
 */
public class CostModel {
  // Cost constants (tunable)
  public static final double SCAN_COST_PER_ROW = 1.0;
  public static final double INDEX_SEEK_COST = 5.0;  // Fixed overhead for index lookup
  public static final double INDEX_LOOKUP_COST_PER_ROW = 0.1;
  public static final double EXPAND_COST_PER_ROW = 2.0;
  public static final double FILTER_COST_PER_ROW = 0.5;
  public static final double HASH_BUILD_COST_PER_ROW = 1.0;
  public static final double HASH_PROBE_COST_PER_ROW = 0.5;

  // Selectivity heuristics (0.0 = no rows, 1.0 = all rows)
  public static final double SELECTIVITY_EQUALITY = 0.1;      // 10% for equality (=)
  public static final double SELECTIVITY_RANGE = 0.3;         // 30% for range (<, >, <=, >=)
  public static final double SELECTIVITY_DEFAULT = 0.5;       // 50% default
  public static final double SELECTIVITY_UNIQUE_INDEX = 0.001; // 0.1% for unique index

  // Selectivity threshold for index usage decision
  public static final double INDEX_SELECTIVITY_THRESHOLD = 0.1; // 10%

  // Default average degree for graph traversals (when statistics unavailable)
  public static final double DEFAULT_AVG_DEGREE = 10.0;
  // An unbounded trail has no finite graph-independent estimate. Model enough levels to keep it
  // substantially more expensive than a fixed hop without poisoning the rest of the plan with MAX_VALUE.
  public static final int VARIABLE_LENGTH_UNBOUNDED_PLANNING_HORIZON = 8;

  private final StatisticsProvider statistics;

  public CostModel(final StatisticsProvider statistics) {
    this.statistics = statistics;
  }

  /**
   * The share of the relationships of a fixed-length hop that the property map and the {@code WHERE} of their pattern let through
   * (#15593): 1 for a pattern with neither.
   */
  public static double relationshipFilterSelectivity(final RelationshipPattern pattern) {
    double selectivity = 1.0;
    if (pattern != null) {
      if (pattern.hasProperties())
        selectivity *= Math.pow(SELECTIVITY_EQUALITY, pattern.getProperties().size());
      if (pattern.hasWhereExpression())
        selectivity *= SELECTIVITY_DEFAULT;
    }
    return selectivity;
  }

  /**
   * Estimates the cost of a full table scan.
   *
   * @param typeName the type to scan
   * @return estimated cost
   */
  public double estimateScanCost(final String typeName) {
    final long cardinality = statistics.getCardinality(typeName);
    return cardinality * SCAN_COST_PER_ROW;
  }

  /**
   * Estimates the cost of a scan whose row count is already known, for the scans that are not one type's worth of
   * records - a label disjunction visits every type any alternative accepts (issue #6363).
   *
   * @param rows the number of records the scan will visit
   * @return estimated cost
   */
  public double estimateScanCostForRows(final long rows) {
    return rows * SCAN_COST_PER_ROW;
  }

  /**
   * Estimates the cost of an index seek operation.
   *
   * @param typeName the type name
   * @param propertyName the property name
   * @param selectivity estimated selectivity of the predicate
   * @return estimated cost
   */
  public double estimateIndexSeekCost(final String typeName, final String propertyName,
                                      final double selectivity) {
    final IndexStatistics index = statistics.findIndexForProperty(typeName, propertyName);
    if (index == null) {
      return Double.MAX_VALUE; // No index available
    }

    final long typeCardinality = statistics.getCardinality(typeName);
    final long estimatedRows = (long) (typeCardinality * selectivity);

    return INDEX_SEEK_COST + (estimatedRows * INDEX_LOOKUP_COST_PER_ROW);
  }

  /**
   * Estimates the cost of an index range scan operation.
   * Range scans typically return more rows than equality seeks.
   *
   * @param typeName the type name
   * @param propertyName the property name
   * @param selectivity estimated selectivity of the range predicate
   * @return estimated cost
   */
  public double estimateIndexRangeScanCost(final String typeName, final String propertyName,
                                           final double selectivity) {
    final IndexStatistics index = statistics.findIndexForProperty(typeName, propertyName);
    if (index == null) {
      return Double.MAX_VALUE; // No index available
    }

    final long typeCardinality = statistics.getCardinality(typeName);
    final long estimatedRows = (long) (typeCardinality * selectivity);

    // Range scan has same fixed cost as seek, but typically returns more rows
    // Cost formula: INDEX_SEEK_COST + (estimatedRows * INDEX_LOOKUP_COST_PER_ROW)
    return INDEX_SEEK_COST + (estimatedRows * INDEX_LOOKUP_COST_PER_ROW);
  }

  /**
   * The cost of a search of a Cypher TEXT index (issue #13472): one lookup per distinct trigram of the pattern, each reading the
   * postings of its trigram, which a short and common trigram makes a large share of the type, then the candidates holding them
   * all. It is above an equality seek (one lookup, one key's entries) and above the range of a prefix (one walk, in key order),
   * so a key index on the property or on another predicated one is preferred. A pattern of many trigrams on a small type can cost
   * more than the scan of the label, which the planner then keeps.
   *
   * @param trigramLookups the distinct trigrams of the pattern, or an assumed count for a pattern known at execution only
   */
  public double estimateTextIndexSearchCost(final String typeName, final int trigramLookups, final double selectivity) {
    final long typeCardinality = statistics.getCardinality(typeName);
    final long postingsPerLookup = (long) (typeCardinality * SELECTIVITY_RANGE);
    final long candidates = (long) (typeCardinality * selectivity);
    return Math.max(1, trigramLookups) * (INDEX_SEEK_COST + postingsPerLookup * INDEX_LOOKUP_COST_PER_ROW)
        + candidates * INDEX_LOOKUP_COST_PER_ROW;
  }

  /**
   * Estimates the cost of filtering rows.
   *
   * @param inputCardinality number of input rows
   * @return estimated cost
   */
  public double estimateFilterCost(final long inputCardinality) {
    return inputCardinality * FILTER_COST_PER_ROW;
  }

  /**
   * Estimates the cost of expanding relationships (traversal).
   *
   * @param inputCardinality number of input vertices
   * @param avgDegree average number of edges per vertex
   * @return estimated cost
   */
  public double estimateExpandCost(final long inputCardinality, final double avgDegree) {
    return inputCardinality * avgDegree * EXPAND_COST_PER_ROW;
  }

  /**
   * Estimates the number of paths emitted per input vertex for a bounded variable-length
   * expansion. The geometric series is saturated instead of overflowing. An unbounded trail has
   * no finite graph-independent estimate, so planning accounts for the first eight levels (or two
   * levels beyond a larger declared minimum) rather than pretending it is a single hop.
   */
  public double estimateVariableLengthExpansionFactor(final double avgDegree, final int minHops,
      final int maxHops) {
    final int planningMaxHops;
    if (maxHops == Integer.MAX_VALUE) {
      final int beyondMinimum = minHops <= Integer.MAX_VALUE - 2 ? minHops + 2 : Integer.MAX_VALUE;
      planningMaxHops = Math.max(VARIABLE_LENGTH_UNBOUNDED_PLANNING_HORIZON, beyondMinimum);
    } else
      planningMaxHops = maxHops;

    if (planningMaxHops < minHops)
      return 0.0;

    final double degree = Math.max(0.0, avgDegree);
    if (degree == 0.0)
      return minHops == 0 ? 1.0 : 0.0;
    if (degree == 1.0)
      return (double) planningMaxHops - minHops + 1.0;

    final double first = Math.pow(degree, minHops);
    final double terms = (double) planningMaxHops - minHops + 1.0;
    final double ratioPower = Math.pow(degree, terms);
    final double total = degree > 1.0 ?
        first * (ratioPower - 1.0) / (degree - 1.0) :
        first * (1.0 - ratioPower) / (1.0 - degree);
    return Double.isFinite(total) ? total : Double.MAX_VALUE;
  }

  public long estimateVariableLengthCardinality(final long inputCardinality, final double avgDegree,
      final int minHops, final int maxHops) {
    return saturatingCardinality(inputCardinality,
        estimateVariableLengthExpansionFactor(avgDegree, minHops, maxHops));
  }

  public double estimateVariableLengthExpandCost(final long inputCardinality, final double avgDegree,
      final int minHops, final int maxHops) {
    return saturatingMultiply(
        saturatingMultiply(inputCardinality,
            estimateVariableLengthExpansionFactor(avgDegree, minHops, maxHops)),
        EXPAND_COST_PER_ROW);
  }

  public static long saturatingCardinality(final long cardinality, final double factor) {
    if (cardinality <= 0 || factor <= 0.0)
      return 0;
    if (!Double.isFinite(factor) || factor >= Long.MAX_VALUE / (double) cardinality)
      return Long.MAX_VALUE;
    return (long) Math.ceil(cardinality * factor);
  }

  public static long saturatingCardinalityProduct(final long left, final long right) {
    if (left <= 0 || right <= 0)
      return 0;
    if (left > Long.MAX_VALUE / right)
      return Long.MAX_VALUE;
    return left * right;
  }

  public static double saturatingAdd(final double left, final double right) {
    if (left == Double.MAX_VALUE || right == Double.MAX_VALUE || left > Double.MAX_VALUE - right)
      return Double.MAX_VALUE;
    return left + right;
  }

  public static double saturatingMultiply(final double left, final double right) {
    if (left <= 0.0 || right <= 0.0)
      return 0.0;
    if (!Double.isFinite(left) || !Double.isFinite(right) || left > Double.MAX_VALUE / right)
      return Double.MAX_VALUE;
    return left * right;
  }

  /**
   * Estimates the cost of ExpandInto (semi-join).
   * Much cheaper than ExpandAll since it just checks existence.
   *
   * @param inputCardinality number of input vertex pairs
   * @return estimated cost
   */
  public double estimateExpandIntoCost(final long inputCardinality) {
    // ExpandInto is O(m) RID scan, much cheaper than loading edges
    return inputCardinality * 1.0;
  }

  /**
   * Estimates the cost of a hash join.
   *
   * @param leftCardinality cardinality of left input
   * @param rightCardinality cardinality of right input
   * @return estimated cost
   */
  public double estimateHashJoinCost(final long leftCardinality, final long rightCardinality) {
    // Build hash table from smaller side
    final long buildCardinality = Math.min(leftCardinality, rightCardinality);
    final long probeCardinality = Math.max(leftCardinality, rightCardinality);

    return (buildCardinality * HASH_BUILD_COST_PER_ROW) +
           (probeCardinality * HASH_PROBE_COST_PER_ROW);
  }

  /**
   * Estimates the cardinality (number of output rows) after applying a filter.
   *
   * @param inputCardinality number of input rows
   * @param selectivity selectivity of the filter (0.0-1.0)
   * @return estimated output cardinality
   */
  public long estimateFilterCardinality(final long inputCardinality, final double selectivity) {
    return Math.max(1, (long) (inputCardinality * selectivity));
  }

  /**
   * Estimates selectivity of an equality predicate.
   *
   * @param typeName the type name
   * @param propertyName the property name
   * @param hasIndex true if an index exists on the property
   * @return estimated selectivity (0.0-1.0)
   */
  public double estimateEqualitySelectivity(final String typeName, final String propertyName,
                                            final boolean hasIndex) {
    if (hasIndex) {
      final IndexStatistics index = statistics.findIndexForProperty(typeName, propertyName);
      if (index != null && index.isUnique()) {
        // Unique index: 1/N selectivity
        final long cardinality = statistics.getCardinality(typeName);
        return cardinality > 0 ? (1.0 / cardinality) : SELECTIVITY_UNIQUE_INDEX;
      }
    }
    return SELECTIVITY_EQUALITY;
  }

  /**
   * Estimates selectivity of a range predicate (<, >, <=, >=).
   *
   * @return estimated selectivity (0.0-1.0)
   */
  public double estimateRangeSelectivity() {
    return SELECTIVITY_RANGE;
  }

  /**
   * Estimates selectivity of a generic predicate.
   *
   * @return estimated selectivity (0.0-1.0)
   */
  public double estimateDefaultSelectivity() {
    return SELECTIVITY_DEFAULT;
  }

  /**
   * Combines selectivities for AND predicates.
   * Assumes independence: P(A AND B) = P(A) * P(B)
   *
   * @param selectivities array of selectivities
   * @return combined selectivity
   */
  public double combineSelectivitiesAnd(final double... selectivities) {
    double result = 1.0;
    for (final double selectivity : selectivities) {
      result *= selectivity;
    }
    return result;
  }

  /**
   * Combines selectivities for OR predicates.
   * Uses union formula: P(A OR B) = P(A) + P(B) - P(A AND B)
   * Assumes independence: P(A AND B) = P(A) * P(B)
   *
   * @param selectivities array of selectivities
   * @return combined selectivity
   */
  public double combineSelectivitiesOr(final double... selectivities) {
    if (selectivities.length == 0) {
      return 1.0;
    }
    if (selectivities.length == 1) {
      return selectivities[0];
    }

    // For multiple OR predicates, use: 1 - product(1 - P(i))
    double result = 1.0;
    for (final double selectivity : selectivities) {
      result *= 1.0 - selectivity;
    }
    return 1.0 - result;
  }

  /**
   * Decides whether to use an index for a query based on cost comparison.
   *
   * @param typeName the type name
   * @param propertyName the property name
   * @param selectivity estimated selectivity
   * @return true if index should be used
   */
  public boolean shouldUseIndex(final String typeName, final String propertyName,
                                final double selectivity) {
    // Rule: Use index if selectivity < threshold AND cost is lower
    if (selectivity >= INDEX_SELECTIVITY_THRESHOLD) {
      return false; // Not selective enough
    }

    final double scanCost = estimateScanCost(typeName);
    final double indexCost = estimateIndexSeekCost(typeName, propertyName, selectivity);

    return indexCost < scanCost;
  }

  /**
   * Estimates the average degree (number of edges per vertex) for a relationship type.
   * Returns default heuristic when statistics unavailable.
   *
   * @param relationshipTypeName the relationship type name
   * @return estimated average degree
   */
  public double estimateAverageDegree(final String relationshipTypeName) {
    // TODO: Collect actual statistics for relationship types
    // For now, use default heuristic
    return DEFAULT_AVG_DEGREE;
  }

  @Override
  public String toString() {
    return "CostModel{statistics=" + statistics + '}';
  }
}
