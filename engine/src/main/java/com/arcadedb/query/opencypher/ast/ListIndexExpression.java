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

import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.function.geo.CypherPointFunction;
import com.arcadedb.query.opencypher.executor.DeletedEntityMarker;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.opencypher.temporal.CypherTemporalValue;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.utility.NumberUtils;

import java.util.Collection;
import java.util.Map;

/**
 * Expression representing list/array indexing.
 * Example: list[0], collection[i], items[index]
 *
 * Supports negative indices (Python-style): list[-1] returns the last element.
 */
public class ListIndexExpression implements PropertyReadExpression {
  private final Expression listExpression;
  private final Expression indexExpression;

  public ListIndexExpression(final Expression listExpression, final Expression indexExpression) {
    this.listExpression = listExpression;
    this.indexExpression = indexExpression;
  }

  @Override
  public Object evaluate(final Result result, final CommandContext context) {
    // Route through the shared evaluator so that aggregation overrides applied
    // by AggregationStep / GroupByAggregationStep are honored when the list or
    // index sub-expression contains an inline aggregator (issue #4100).
    final Object listValue = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(listExpression, result, context);
    if (listValue == null) {
      return null;
    }

    final Object indexValue = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(indexExpression, result, context);
    if (indexValue == null) {
      return null;
    }

    // Treat Collections and Java arrays (incl. primitive arrays from numeric-array parameters,
    // issue #4284) uniformly as Cypher lists, without copying. A byte[] (BINARY) is deliberately
    // excluded: it is one opaque value everywhere in openCypher, the same rule UNWIND already
    // applies, so indexing into one falls through to the same TypeError any other non-list scalar
    // gets (issue #8098).
    final boolean isListLike = listValue instanceof Collection || MultiValue.isSequenceArray(listValue);

    // Map/Document property access via bracket notation: map['key']
    if (indexValue instanceof String) {
      DeletedEntityMarker.checkNotDeleted(listValue);
      final String key = (String) indexValue;
      if (listValue instanceof Map)
        // a point answers its field names in any letter case, as p.X does (issue #15385)
        return CypherPointFunction.readField((Map<?, ?>) listValue, key);
      if (listValue instanceof Document)
        return ((Document) listValue).get(key);
      if (listValue instanceof Result)
        return ((Result) listValue).getProperty(key);
      // path['nodes'] on a procedure's path, which used to be a map (issue #9913)
      if (listValue instanceof TraversalPath path)
        return path.getMember(key);
      // a persisted node-valued property is a LINK: read through it as a.link.v does, rather than answer null (#9701)
      if (listValue instanceof RID rid)
        return PropertyAccessExpression.readLinkedProperty(rid, key);
      // temporal['year'] reads the field the way temporal.year does, and a name that is not a field is a type error (#13811). A native
      // temporal, a java.time Duration or Period included (a parameter, a value read off a map), is wrapped first (issue #13878)
      if (listValue instanceof CypherTemporalValue temporal)
        return temporal.getTemporalPropertyOrThrow(key);
      if (TemporalUtil.isTemporalValue(listValue) && TemporalUtil.fromCoreJavaType(listValue) instanceof CypherTemporalValue temporal)
        return temporal.getTemporalPropertyOrThrow(key);
      // a number, a string or a boolean has no properties: the caller's error, as the dot form of the access says (issue #13878)
      if (listValue instanceof Number || listValue instanceof CharSequence || listValue instanceof Boolean)
        throw new TypeMismatchException(
            "TypeError: Cannot access property '" + key + "' on a " + CypherFunctionHelper.cypherTypeName(listValue) + " value");
      // List with string index is a type error in Cypher
      if (isListLike)
        throw new TypeMismatchException("TypeError: List index must be a number, got: STRING");
      return null;
    }

    // Convert index to integer, validating the type for list indexing. Clamped, not narrowed: a list holds at most
    // Integer.MAX_VALUE elements, so a clamped index is out of range exactly when the long one is, while intValue() kept the
    // low 32 bits and wrapped [1,2,3][4294967296] round to the first element (issue #11626)
    final int index;
    if (indexValue instanceof Long || indexValue instanceof Integer)
      index = NumberUtils.saturateToInt((Number) indexValue);
    else if (indexValue instanceof Double || indexValue instanceof Float) {
      // Float indices are a type error for lists in Cypher
      if (isListLike)
        throw new TypeMismatchException("TypeError: list index must be an integer, got FLOAT");
      index = NumberUtils.saturateToInt((Number) indexValue);
    } else if (indexValue instanceof Boolean) {
      if (isListLike)
        throw new TypeMismatchException("TypeError: list index must be an integer, got BOOLEAN");
      return null;
    } else if (indexValue instanceof Number)
      index = NumberUtils.saturateToInt((Number) indexValue);
    else {
      if (isListLike)
        throw new TypeMismatchException("TypeError: list index must be an integer, got " + CypherFunctionHelper.cypherTypeName(indexValue));
      return null;
    }

    if (isListLike) {
      // O(1) access on lists and arrays - no intermediate copy, so vector embeddings stay cheap.
      final int size = MultiValue.getSize(listValue);
      if (size == 0)
        return null;
      final int actualIndex = index < 0 ? size + index : index;
      if (actualIndex < 0 || actualIndex >= size)
        return null; // Out of bounds returns null (Cypher behavior)
      return MultiValue.getValue(listValue, actualIndex);
    }

    // In Cypher, numeric indexing is only valid for lists, not for strings or other types. A byte[] is named as such, the
    // way the slice error names it, not as the LIST<ANY> it is not (issue #12780)
    throw new TypeMismatchException("TypeError: InvalidArgumentType - Cannot index into type: "
        + (listValue instanceof byte[] ? "byte[]" : CypherFunctionHelper.cypherTypeName(listValue)));
  }

  /** {@code n['v']} and {@code properties(n)['v']} read the property {@code v} of the record {@code n}. */
  @Override
  public PropertyRead propertyRead(final Result row, final CommandContext context) {
    if (context == null)
      return null;
    final Object key = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(indexExpression, row, context);
    if (!(key instanceof String name))
      return null;
    final Document record = PropertyReadExpression.recordOf(listExpression, row, context);
    return record != null ? new PropertyRead(record, name) : null;
  }

  @Override
  public boolean isAggregation() {
    return listExpression.isAggregation() || indexExpression.isAggregation();
  }

  @Override
  public boolean containsAggregation() {
    return listExpression.containsAggregation() || indexExpression.containsAggregation();
  }

  @Override
  public String getText() {
    return listExpression.getText() + "[" + indexExpression.getText() + "]";
  }

  public Expression getListExpression() {
    return listExpression;
  }

  public Expression getIndexExpression() {
    return indexExpression;
  }
}
