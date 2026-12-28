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

import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExpressionHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.utility.CollectionUtils;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Expression representing a map literal.
 * Example: {name: 'Alice', age: 30}
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class MapExpression implements Expression {
  private final Map<String, Expression> entries;
  private final String text;

  public MapExpression(final Map<String, Expression> entries, final String text) {
    this.entries = entries;
    this.text = text;
  }

  @Override
  public Object evaluate(final Result result, final CommandContext context) {
    return evaluateWith(value -> OpenCypherQueryEngine.getExpressionEvaluator().evaluate(value, result, context), context);
  }

  /**
   * Build the map, delegating every value evaluation to the supplied evaluator. Shared with
   * {@code ExpressionEvaluator}, which resolves the values through itself so aggregation overrides apply: it used
   * to carry its own copy of this loop, which skipped the single-entry fast path below and so answered the same
   * expression with a different Map implementation depending on whether it sat under an aggregation (issue #6354).
   */
  public Object evaluateWith(final SubEvaluator subEvaluator, final CommandContext context) {
    // Fast path for single-entry maps (common for duration({seconds: value}))
    if (entries.size() == 1) {
      final Map.Entry<String, Expression> entry = entries.entrySet().iterator().next();
      return CollectionUtils.singletonMap(entry.getKey(), subEvaluator.evaluate(entry.getValue()));
    }

    // Standard path for multi-entry maps
    final Map<String, Object> map = new LinkedHashMap<>();
    ExpressionHeapLimit limit = null;
    try {
      for (final Map.Entry<String, Expression> entry : entries.entrySet()) {
        final Object value = subEvaluator.evaluate(entry.getValue());
        map.put(entry.getKey(), value);
        limit = ExpressionHeapLimit.addToLiteral(limit, context, "map literal", entries.size(), value);
      }
      if (limit != null)
        limit.completeLiteral(map, map.size());
    } finally {
      if (limit != null)
        limit.release();
    }
    return map;
  }

  @Override
  public boolean isAggregation() {
    for (final Expression expr : entries.values())
      if (expr.isAggregation())
        return true;
    return false;
  }

  /**
   * An aggregate nested in an entry ({@code {c: size(collect(x))}}) makes the map an aggregation too (issue #11770).
   */
  @Override
  public boolean containsAggregation() {
    for (final Expression expr : entries.values())
      if (expr.containsAggregation())
        return true;
    return false;
  }

  @Override
  public String getText() {
    return text;
  }

  public Map<String, Expression> getEntries() {
    return entries;
  }
}
