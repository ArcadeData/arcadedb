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
package com.arcadedb.query.opencypher.optimizer.plan;

import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.StringMatchExpression;
import com.arcadedb.query.opencypher.executor.operators.InListValues;
import com.arcadedb.query.opencypher.optimizer.RangePredicate;
import com.arcadedb.query.opencypher.optimizer.statistics.IndexStatistics;

import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Result of anchor selection algorithm.
 * Identifies the best starting node for query execution.
 *
 * Supports three access patterns:
 * 1. Full scan (no index)
 * 2. Index seek (equality: property = value)
 * 3. Index range scan (range: property > value1 AND property < value2)
 */
public class AnchorSelection {
  private final String variable;
  private final LogicalNode node;
  private final boolean useIndex;
  private final boolean isRangeScan;
  private final IndexStatistics index;
  private final String propertyName;
  private final Object propertyValue;  // For equality index seek
  private final List<Object> keyValues;  // Equality values covering a leading prefix of the index key
  private final List<RangePredicate> rangePredicates;  // For range scan
  private final List<DisjunctionIndexSeek> disjunctionIndexSeeks;  // For a label-disjunction equality index seek
  private final List<UnionIndexSeek> unionIndexSeeks;  // For an OR of index-served predicates (issue #8723)
  private final TextSearch textSearch;  // For a search of a Cypher TEXT index (issue #13472)
  private final InListValues ids;  // For a lookup by id, elementId(n) = $id or IN $ids (issue #12134)
  private final MultiTypeSeek multiTypeSeek;  // For a node with no label sought in the indexes of every type (issue #15730)
  private final List<AnchorSelection> alternatives;  // The other indexes it can be served from (issues #16307 and #16308)
  private final double estimatedCost;
  private final long estimatedCardinality;

  /**
   * One root type's contribution to a label-disjunction index seek (issue #6397): the type to seek, the index on
   * it that resolves the shared equality predicate, and the equality values covering a leading prefix of that
   * index's own key (same meaning as {@link #getKeyValues()}, computed per root since a composite index's extra
   * columns - and therefore how much of its key a prefix seek can pin down - can differ from root to root).
   * {@code propertyName}/{@code propertyValue} on the enclosing {@link AnchorSelection} are shared across every
   * root - a disjunction anchor has exactly one predicate driving the seek, evaluated once against each root's own
   * index.
   */
  public record DisjunctionIndexSeek(String typeName, IndexStatistics index, List<Object> keyValues) {
  }

  /**
   * One branch of a union of index seeks (issue #8723): {@code WHERE n.x = 1 OR n.s = 'a'} is answered by one seek per
   * disjunct, each on the index of its own property, with the vertices found by several de-duplicated. {@code value} is
   * what the seek looks up ({@link InListValues} when the branch stands
   * for several values), {@code keyValues} the equality values covering a leading prefix of the index's key.
   */
  public record UnionIndexSeek(String propertyName, Object value, IndexStatistics index, List<Object> keyValues) {
  }

  /**
   * A {@code CONTAINS}, {@code STARTS WITH} or {@code ENDS WITH} a TEXT index answers by the trigrams of its pattern (issue
   * #13472).
   *
   * @param pattern the right side, a string literal or a parameter, resolved when the query runs
   */
  public record TextSearch(StringMatchExpression.MatchType matchType, Expression pattern) {
  }

  /**
   * A node with no label, pinned to values the indexes of the vertex types can answer (issue #15730). Which index answers which type
   * is decided when the query runs, see {@link com.arcadedb.query.opencypher.executor.operators.MultiTypeNodeSeek}.
   *
   * @param pinned         the properties held equal to a value, by property; empty when only a list pins the node
   * @param inListProperty the property held to a list of values, null when there is none
   * @param inList         the values of the list, null when there is none
   */
  public record MultiTypeSeek(Map<String, Object> pinned, String inListProperty, InListValues inList, long walked) {
  }

  // Constructor for full scan (no index)
  public AnchorSelection(final String variable, final LogicalNode node,
                        final double estimatedCost, final long estimatedCardinality) {
    this(variable, node, false, null, null, null, null, null, null, null, estimatedCost, estimatedCardinality);
  }

  // Constructor for equality index seek
  public AnchorSelection(final String variable, final LogicalNode node, final boolean useIndex,
                        final IndexStatistics index, final String propertyName,
                        final double estimatedCost, final long estimatedCardinality) {
    this(variable, node, useIndex, index, propertyName, null, null, null, null, null, estimatedCost, estimatedCardinality);
  }

  // Constructor for equality index seek with value
  public AnchorSelection(final String variable, final LogicalNode node, final boolean useIndex,
                        final IndexStatistics index, final String propertyName, final Object propertyValue,
                        final double estimatedCost, final long estimatedCardinality) {
    this(variable, node, useIndex, index, propertyName, propertyValue, null, null, null, null, estimatedCost, estimatedCardinality);
  }

  // Constructor for equality index seek covering a prefix of a composite key (issue #5444)
  public AnchorSelection(final String variable, final LogicalNode node, final boolean useIndex,
                        final IndexStatistics index, final String propertyName, final Object propertyValue,
                        final List<Object> keyValues,
                        final double estimatedCost, final long estimatedCardinality) {
    this(variable, node, useIndex, index, propertyName, propertyValue, keyValues, null, null, null, estimatedCost, estimatedCardinality);
  }

  // Constructor for range index scan
  public AnchorSelection(final String variable, final LogicalNode node,
                        final IndexStatistics index, final String propertyName,
                        final List<RangePredicate> rangePredicates,
                        final double estimatedCost, final long estimatedCardinality) {
    this(variable, node, true, index, propertyName, null, null, rangePredicates, null, null, estimatedCost, estimatedCardinality);
  }

  // Constructor for a label-disjunction equality index seek: one seek per root type (issue #6397)
  public AnchorSelection(final String variable, final LogicalNode node, final String propertyName,
                        final Object propertyValue, final List<DisjunctionIndexSeek> disjunctionIndexSeeks,
                        final double estimatedCost, final long estimatedCardinality) {
    this(variable, node, true, null, propertyName, propertyValue, null, null, disjunctionIndexSeeks, null, estimatedCost,
        estimatedCardinality);
  }

  // Constructor for a union of index seeks, one per disjunct of an OR (issue #8723)
  public AnchorSelection(final String variable, final LogicalNode node, final List<UnionIndexSeek> unionIndexSeeks,
                        final double estimatedCost, final long estimatedCardinality) {
    this(variable, node, true, null, null, null, null, null, null, unionIndexSeeks, estimatedCost, estimatedCardinality);
  }

  // Constructor for a search of a TEXT index (issue #13472)
  public AnchorSelection(final String variable, final LogicalNode node, final IndexStatistics index, final String propertyName,
                        final TextSearch textSearch, final double estimatedCost, final long estimatedCardinality) {
    this(variable, node, true, index, propertyName, null, null, null, null, null, textSearch, null, null, null, estimatedCost,
        estimatedCardinality);
  }

  // Constructor for a lookup by id: the records are fetched by RID (issue #12134)
  public AnchorSelection(final String variable, final LogicalNode node, final InListValues ids,
                        final double estimatedCost, final long estimatedCardinality) {
    this(variable, node, true, null, null, null, null, null, null, null, null, ids, null, null, estimatedCost, estimatedCardinality);
  }

  // Constructor for a node with no label sought in the indexes of every type (issue #15730)
  public AnchorSelection(final String variable, final LogicalNode node, final MultiTypeSeek multiTypeSeek,
                        final double estimatedCost, final long estimatedCardinality) {
    this(variable, node, true, null, null, null, null, null, null, null, null, null, multiTypeSeek, null, estimatedCost,
        estimatedCardinality);
  }

  private AnchorSelection(final String variable, final LogicalNode node, final boolean useIndex,
                         final IndexStatistics index, final String propertyName, final Object propertyValue,
                         final List<Object> keyValues, final List<RangePredicate> rangePredicates,
                         final List<DisjunctionIndexSeek> disjunctionIndexSeeks, final List<UnionIndexSeek> unionIndexSeeks,
                         final double estimatedCost, final long estimatedCardinality) {
    this(variable, node, useIndex, index, propertyName, propertyValue, keyValues, rangePredicates, disjunctionIndexSeeks,
        unionIndexSeeks, null, null, null, null, estimatedCost, estimatedCardinality);
  }

  /**
   * This range scan or equality seek, which can also be served from {@code alternatives}: ranges of other indexes the same WHERE bounds,
   * and for a range scan one equality seek too, each of which holds every row of the answer. How many entries each one holds depends on
   * the values of the execution, so the operator chooses when it runs (issues #16307 and #16308).
   */
  public AnchorSelection withAlternatives(final List<AnchorSelection> alternatives) {
    return new AnchorSelection(variable, node, useIndex, index, propertyName, propertyValue, keyValues, rangePredicates,
        disjunctionIndexSeeks, unionIndexSeeks, textSearch, ids, multiTypeSeek, alternatives, estimatedCost, estimatedCardinality);
  }

  // Main constructor
  private AnchorSelection(final String variable, final LogicalNode node, final boolean useIndex,
                         final IndexStatistics index, final String propertyName, final Object propertyValue,
                         final List<Object> keyValues, final List<RangePredicate> rangePredicates,
                         final List<DisjunctionIndexSeek> disjunctionIndexSeeks, final List<UnionIndexSeek> unionIndexSeeks,
                         final TextSearch textSearch, final InListValues ids, final MultiTypeSeek multiTypeSeek,
                         final List<AnchorSelection> alternatives,
                         final double estimatedCost, final long estimatedCardinality) {
    this.multiTypeSeek = multiTypeSeek;
    this.alternatives = alternatives == null ? List.of() : List.copyOf(alternatives);
    this.textSearch = textSearch;
    this.variable = variable;
    this.node = node;
    this.useIndex = useIndex;
    // An empty list is the whole index, the walk that answers n.p IS NOT NULL (issue #12285)
    this.isRangeScan = rangePredicates != null;
    this.index = index;
    this.propertyName = propertyName;
    this.propertyValue = propertyValue;
    this.keyValues = keyValues == null || keyValues.isEmpty() ? List.of() : List.copyOf(keyValues);
    this.rangePredicates = rangePredicates;
    this.disjunctionIndexSeeks = disjunctionIndexSeeks == null ? List.of() : List.copyOf(disjunctionIndexSeeks);
    this.unionIndexSeeks = unionIndexSeeks == null ? List.of() : List.copyOf(unionIndexSeeks);
    this.ids = ids;
    this.estimatedCost = estimatedCost;
    this.estimatedCardinality = estimatedCardinality;
  }

  /**
   * Returns the variable name of the anchor node.
   */
  public String getVariable() {
    return variable;
  }

  /**
   * Returns the logical node selected as anchor.
   */
  public LogicalNode getNode() {
    return node;
  }

  /**
   * Returns true if an index should be used for this anchor.
   */
  public boolean useIndex() {
    return useIndex;
  }

  /**
   * Returns the index to use, if useIndex() is true.
   */
  public IndexStatistics getIndex() {
    return index;
  }

  /**
   * Returns the property name used for index seek.
   */
  public String getPropertyName() {
    return propertyName;
  }

  /**
   * Returns the property value for index seek (from WHERE clause or inline properties).
   */
  public Object getPropertyValue() {
    return propertyValue;
  }

  /**
   * Returns the equality values that cover a leading prefix of the index key, in key order. The first
   * element is always {@link #getPropertyValue()}. Empty when the anchor is not an equality index seek.
   * <p>
   * A list as long as the index key lets the seek resolve a single entry; a shorter one makes it scan
   * the matching prefix range, with the remaining predicates applied by the Filter above (issue #5444).
   */
  public List<Object> getKeyValues() {
    return keyValues.isEmpty() && propertyValue != null ? List.of(propertyValue) : keyValues;
  }

  /**
   * Returns true if this is a range scan (uses range predicates).
   */
  public boolean isRangeScan() {
    return isRangeScan;
  }

  /**
   * Returns the range predicates for range scan.
   */
  public List<RangePredicate> getRangePredicates() {
    return rangePredicates;
  }

  /**
   * Returns the other index accesses this one can be served from, see {@link #withAlternatives}, empty when there is none.
   */
  public List<AnchorSelection> getAlternatives() {
    return alternatives;
  }

  /**
   * Returns true when this anchor is a label-disjunction equality index seek (issue #6397): every root type the
   * disjunction resolves to has its own usable index on {@link #getPropertyName()}, so
   * {@link com.arcadedb.query.opencypher.optimizer.rules.IndexSelectionRule} builds one seek per root instead of
   * the full {@code NodeByLabelDisjunctionScan}.
   */
  public boolean isDisjunctionIndexSeek() {
    return !disjunctionIndexSeeks.isEmpty();
  }

  /**
   * Returns the per-root-type seeks for a label-disjunction index seek. Empty unless
   * {@link #isDisjunctionIndexSeek()} is true.
   */
  public List<DisjunctionIndexSeek> getDisjunctionIndexSeeks() {
    return disjunctionIndexSeeks;
  }

  /**
   * Returns true when this anchor is a union of index seeks, one per disjunct of an OR (issue #8723): it has no single
   * index or property, {@link #getUnionIndexSeeks()} carries them.
   */
  public boolean isUnionIndexSeek() {
    return !unionIndexSeeks.isEmpty();
  }

  /**
   * Whether the anchor is a search of a TEXT index (issue #13472): an index anchor that is neither an equality seek nor a range,
   * which every reader of {@link #useIndex()} that takes a non-range index anchor for an equality has to tell apart.
   */
  public boolean isTextSearch() {
    return textSearch != null;
  }

  public TextSearch getTextSearch() {
    return textSearch;
  }

  public List<UnionIndexSeek> getUnionIndexSeeks() {
    return unionIndexSeeks;
  }

  /**
   * Returns true when this anchor is a lookup by id (issue #12134): the {@code WHERE} clause pins the node to the records
   * {@link #getIds()} names, which are fetched by RID. It has no index.
   */
  public boolean isIdSeek() {
    return ids != null;
  }

  public InListValues getIds() {
    return ids;
  }

  /**
   * Returns true when this anchor is a node with no label sought in the indexes of every vertex type (issue #15730). It has no single
   * index, {@link #getMultiTypeSeek()} says what the node is pinned to.
   */
  public boolean isMultiTypeSeek() {
    return multiTypeSeek != null;
  }

  public MultiTypeSeek getMultiTypeSeek() {
    return multiTypeSeek;
  }

  /**
   * Returns the estimated cost of accessing this anchor.
   */
  public double getEstimatedCost() {
    return estimatedCost;
  }

  /**
   * Returns the estimated cardinality (rows) from this anchor.
   */
  public long getEstimatedCardinality() {
    return estimatedCardinality;
  }

  @Override
  public String toString() {
    final StringBuilder sb = new StringBuilder("AnchorSelection{");
    sb.append("variable='").append(variable).append('\'');
    sb.append(", useIndex=").append(useIndex);
    if (useIndex) {
      // A disjunction index seek (issue #6397) has no single index - it has one per root - so it is the one
      // useIndex()==true shape with a null #index. PhysicalPlan.explain()/toString() append this object directly
      // (via appendStepChain -> AbstractExecutionStep.prettyPrint on the physical-operator wrapper step, reached
      // through EXPLAIN's per-branch UNION description), so index.getIndexName() below would NPE for this shape
      // if it were not branched around.
      if (isIdSeek()) {
        sb.append(", ids=").append(ids);
      } else if (isMultiTypeSeek()) {
        sb.append(", multiTypeSeek=").append(multiTypeSeek.pinned().keySet());
        if (multiTypeSeek.inList() != null)
          sb.append(", ").append(multiTypeSeek.inListProperty()).append(' ').append(multiTypeSeek.inList());
      } else if (isUnionIndexSeek()) {
        sb.append(", unionSeeks=").append(unionIndexSeeks);
      } else if (isDisjunctionIndexSeek()) {
        sb.append(", disjunctionSeeks=").append(disjunctionIndexSeeks);
        sb.append(", property=").append(propertyName);
        sb.append(", value=").append(propertyValue);
      } else {
        sb.append(", index=").append(index.getIndexName());
        sb.append(", property=").append(propertyName);
        if (isRangeScan) {
          sb.append(", rangeScan=").append(rangePredicates);
        } else if (textSearch != null) {
          sb.append(", textSearch=").append(textSearch.matchType()).append(' ').append(textSearch.pattern().getText());
        } else {
          sb.append(", value=").append(propertyValue);
        }
      }
    }
    sb.append(", cost=").append(String.format(Locale.ROOT, "%.2f", estimatedCost));
    sb.append(", cardinality=").append(estimatedCardinality);
    sb.append('}');
    return sb.toString();
  }
}
