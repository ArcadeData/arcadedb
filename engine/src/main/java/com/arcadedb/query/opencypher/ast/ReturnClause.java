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
package com.arcadedb.query.opencypher.ast;

import java.util.ArrayList;
import java.util.List;

/**
 * Represents a RETURN clause in a Cypher query.
 * Specifies what to return from the query.
 */
public class ReturnClause {
  private final List<ReturnItem> items;
  private final boolean distinct;

  /**
   * Create a ReturnClause from string items (backward compatibility).
   */
  public ReturnClause(final List<String> items) {
    this.distinct = false;
    this.items = new ArrayList<>();
    for (final String item : items) {
      // Parse simple items into expressions
      if (item.contains(".")) {
        final String[] parts = item.split("\\.", 2);
        this.items.add(new ReturnItem(new PropertyAccessExpression(parts[0], parts[1]), item));
      } else {
        this.items.add(new ReturnItem(new VariableExpression(item), item));
      }
    }
  }

  /**
   * Create a ReturnClause from expression items.
   */
  public ReturnClause(final List<ReturnItem> items, final boolean distinct) {
    this.items = items;
    this.distinct = distinct;
  }

  /**
   * Get items as strings (backward compatibility).
   */
  public List<String> getItems() {
    final List<String> result = new ArrayList<>();
    for (final ReturnItem item : items) {
      result.add(item.getAlias() != null ? item.getAlias() : item.getExpression().getText());
    }
    return result;
  }

  /**
   * Get return items as expressions.
   */
  public List<ReturnItem> getReturnItems() {
    return items;
  }

  /**
   * Check if this RETURN clause has the DISTINCT modifier.
   */
  public boolean isDistinct() {
    return distinct;
  }

  /**
   * Check if this is a RETURN * (return all variables).
   */
  public boolean isReturnAll() {
    return items.size() == 1 && items.get(0).isStar();
  }

  /**
   * Whether one of the items is the star, alone ({@link #isReturnAll()}) or among explicit items ({@code RETURN *, expr AS
   * alias}, issue #11556).
   */
  public boolean hasStar() {
    for (final ReturnItem item : items)
      if (item.isStar())
        return true;
    return false;
  }

  /**
   * Check if any return item is or contains an aggregation function.
   * This includes both direct aggregations (e.g., COLLECT(x)) and
   * wrapped aggregations (e.g., HEAD(COLLECT(x))).
   */
  public boolean hasAggregations() {
    for (final ReturnItem item : items) {
      if (item.getExpression().containsAggregation()) {
        return true;
      }
    }
    return false;
  }

  /**
   * Check if any return item is NOT an aggregation function.
   * Used to detect implicit GROUP BY (when RETURN has both aggregations and non-aggregations).
   * Note: This checks for items that don't contain any aggregation, including wrapped ones, and for the variables an
   * aggregating map projection groups by implicitly ({@link ImplicitGroupingKeys}): either way the projection groups.
   */
  public boolean hasNonAggregations() {
    for (final ReturnItem item : items) {
      if (!item.getExpression().containsAggregation()) {
        return true;
      }
    }
    // An aggregating map projection groups by its variable without projecting it (issue #12316)
    return !ImplicitGroupingKeys.of(items).isEmpty();
  }

  /**
   * Represents a single item in the RETURN clause.
   * Can have an optional alias (AS alias).
   */
  public static class ReturnItem {
    private final Expression expression;
    private final String alias;
    private final boolean star;
    private String originalText;
    private String expressionText;

    public ReturnItem(final Expression expression, final String alias) {
      this(expression, alias, false);
    }

    private ReturnItem(final Expression expression, final String alias, final boolean star) {
      this.expression = expression;
      this.alias = alias;
      this.star = star;
    }

    /**
     * The projection item a bare {@code WITH *} / {@code RETURN *} stands for: not a projected name but an
     * instruction to forward everything already in scope.
     * <p>
     * It is built here, and only here, so that being the star is a property of the item rather than of the name it
     * happens to carry. The parser writes it as a variable called {@code "*"}, which is also what a user gets by
     * writing the backticked variable {@code `*`} - so before issue #6334 a projection like {@code WITH n AS `*`}
     * was read as a star and forwarded the incoming scope instead of resetting it to the one name it projects,
     * while its own alias was never projected at all.
     */
    public static ReturnItem star() {
      return new ReturnItem(new VariableExpression("*"), "*", true);
    }

    /**
     * Whether this item is the {@code *} of {@code WITH *} / {@code RETURN *}, rather than a projection whose
     * output happens to be named {@code *}.
     */
    public boolean isStar() {
      return star;
    }

    public Expression getExpression() {
      return expression;
    }

    public String getAlias() {
      return alias;
    }

    public void setOriginalText(final String originalText) {
      this.originalText = originalText;
    }

    /**
     * Sets the canonical text of the projected expression, as produced by the parse tree
     * (whitespace and comments stripped). Unlike {@link #setOriginalText}, it is recorded for aliased
     * items too, and it is normalized exactly the way ORDER BY item texts are, so the two can be
     * compared to decide whether they denote the same expression.
     *
     * @see com.arcadedb.query.opencypher.rewriter.ProjectedOrderByNormalizer
     */
    public void setExpressionText(final String expressionText) {
      this.expressionText = expressionText;
    }

    public String getExpressionText() {
      return expressionText;
    }

    public String getOutputName() {
      if (alias != null)
        return alias;
      // A bare variable projects a column named after the variable, which is not always the text that wrote it:
      // backticks are quoting, not part of the name, so RETURN `my col` names the column "my col" the way Neo4j
      // does. Taking the source text here instead named it "`my col`", which no consumer can ask for by name
      // (issue #7946, found on the rewritten SHOW ... WHERE query, whose columns must be backticked because a
      // SHOW command has columns called `default` and `access`).
      if (expression instanceof VariableExpression variable)
        return variable.getVariableName();
      // An unaliased map projection, n {.a, b: 1}, is named after the variable it projects, "n", as Neo4j names it, not
      // after the text that wrote it (issue #13562). Decided here rather than in the parser so RETURN, WITH, ORDER BY
      // and the duplicate-column check all see the same name
      if (expression instanceof MapProjectionExpression projection)
        return projection.getVariableName();
      if (originalText != null)
        return originalText;
      return expression.getText();
    }
  }
}
