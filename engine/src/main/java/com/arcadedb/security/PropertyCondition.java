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
package com.arcadedb.security;

import com.arcadedb.database.Document;
import com.arcadedb.query.sql.executor.QueryOperatorEquals;
import com.arcadedb.query.sql.parser.GeOperator;
import com.arcadedb.query.sql.parser.GtOperator;
import com.arcadedb.query.sql.parser.LeOperator;
import com.arcadedb.query.sql.parser.LtOperator;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.List;

/**
 * A single-property condition of a fine-grained privilege ({@code where}), evaluated against a record. The answer is tri-state:
 * {@link #MATCH}, {@link #NO_MATCH} or {@link #UNKNOWN}. UNKNOWN is a missing or null property (except for {@code isNull} and
 * {@code isNotNull}) or a stored value that cannot be compared with the configured one; the policy treats it as "does not satisfy
 * a grant" and "satisfies a deny" (fail closed).
 * <p>
 * Equality and ordering reuse the SQL engine's own rules ({@link QueryOperatorEquals} and the {@code <}, {@code <=}, {@code >},
 * {@code >=} operators), so a condition agrees with {@code WHERE} on numeric coercion and temporal values.
 */
public final class PropertyCondition {
  public static final byte MATCH    = 1;
  public static final byte NO_MATCH = 0;
  public static final byte UNKNOWN  = -1;

  public enum Operator {
    EQ("="),
    NE("<>"),
    LT("<"),
    LE("<="),
    GT(">"),
    GE(">="),
    IN("in"),
    NOT_IN("notIn"),
    IS_NULL("isNull"),
    IS_NOT_NULL("isNotNull");

    public final String symbol;

    Operator(final String symbol) {
      this.symbol = symbol;
    }

    public static Operator fromSymbol(final String symbol) {
      if (symbol != null)
        for (final Operator op : values())
          if (op.symbol.equals(symbol))
            return op;
      throw new IllegalArgumentException("Unknown operator '" + symbol + "'");
    }
  }

  private final String     property;
  private final Operator   operator;
  private final Object     value;
  private final Object[]   values;

  public PropertyCondition(final String property, final Operator operator, final Object value) {
    if (property == null || property.isEmpty())
      throw new IllegalArgumentException("A condition needs a 'property'");
    if (operator == null)
      throw new IllegalArgumentException("A condition needs an 'operator'");
    this.property = property;
    this.operator = operator;

    switch (operator) {
    case IS_NULL, IS_NOT_NULL -> {
      if (value != null)
        throw new IllegalArgumentException("Operator '" + operator.symbol + "' takes no 'value'");
      this.value = null;
      this.values = null;
    }
    case IN, NOT_IN -> {
      this.value = null;
      if (value instanceof Object[] array)
        this.values = array.clone();
      else if (value instanceof Iterable<?> iterable) {
        final ArrayList<Object> list = new ArrayList<>();
        for (final Object o : iterable)
          list.add(o);
        this.values = list.toArray();
      } else
        throw new IllegalArgumentException("Operator '" + operator.symbol + "' needs an array 'value'");
    }
    default -> {
      if (value == null)
        throw new IllegalArgumentException("Operator '" + operator.symbol + "' needs a 'value'");
      if (value instanceof Iterable || value instanceof Object[])
        throw new IllegalArgumentException("Operator '" + operator.symbol + "' needs a scalar 'value'");
      this.value = value;
      this.values = null;
    }
    }
  }

  public static PropertyCondition fromJSON(final JSONObject json) {
    final String property = json.getString("property", null);
    if (property == null)
      throw new IllegalArgumentException("A condition needs a 'property'");
    final Operator operator = Operator.fromSymbol(json.getString("operator", null));

    final Object value;
    if (!json.has("value") || json.isNull("value"))
      value = null;
    else {
      final Object raw = json.get("value");
      if (raw instanceof JSONArray array)
        value = array.toList();
      else
        value = raw;
    }
    return new PropertyCondition(property, operator, value);
  }

  public String getProperty() {
    return property;
  }

  public Operator getOperator() {
    return operator;
  }

  /**
   * Evaluates the condition against {@code record}. The record must not be masked yet: the policy evaluates conditions before it
   * installs the hidden-property mask, so they see the stored values.
   */
  public byte evaluate(final Document record) {
    final Object actual = record.get(property);
    return evaluateValue(actual);
  }

  byte evaluateValue(final Object actual) {
    switch (operator) {
    case IS_NULL:
      return actual == null ? MATCH : NO_MATCH;
    case IS_NOT_NULL:
      return actual != null ? MATCH : NO_MATCH;
    default:
      break;
    }

    if (actual == null)
      return UNKNOWN;

    switch (operator) {
    case EQ:
      return comparable(actual, value) ? bool(QueryOperatorEquals.equals(actual, value)) : UNKNOWN;
    case NE:
      return comparable(actual, value) ? bool(!QueryOperatorEquals.equals(actual, value)) : UNKNOWN;
    case LT:
      return comparable(actual, value) ? bool(new LtOperator().execute(null, actual, value)) : UNKNOWN;
    case LE:
      return comparable(actual, value) ? bool(new LeOperator().execute(null, actual, value)) : UNKNOWN;
    case GT:
      return comparable(actual, value) ? bool(new GtOperator().execute(null, actual, value)) : UNKNOWN;
    case GE:
      return comparable(actual, value) ? bool(new GeOperator().execute(null, actual, value)) : UNKNOWN;
    case IN:
      return in(actual);
    case NOT_IN: {
      final byte in = in(actual);
      return in == UNKNOWN ? UNKNOWN : bool(in == NO_MATCH);
    }
    default:
      return UNKNOWN;
    }
  }

  private byte in(final Object actual) {
    boolean anyComparable = false;
    for (final Object candidate : values) {
      if (candidate == null || !comparable(actual, candidate))
        continue;
      anyComparable = true;
      if (QueryOperatorEquals.equals(actual, candidate))
        return MATCH;
    }
    return anyComparable || values.length == 0 ? NO_MATCH : UNKNOWN;
  }

  private static byte bool(final boolean b) {
    return b ? MATCH : NO_MATCH;
  }

  /** Two values are comparable when both are numbers, both text, both booleans, both instants, or of one class. */
  static boolean comparable(final Object a, final Object b) {
    if (a == null || b == null)
      return false;
    if (a instanceof Number && b instanceof Number)
      return true;
    if (a instanceof CharSequence && b instanceof CharSequence)
      return true;
    if (a instanceof Boolean && b instanceof Boolean)
      return true;
    if (isInstant(a) && isInstant(b))
      return true;
    return a.getClass().equals(b.getClass());
  }

  private static boolean isInstant(final Object o) {
    return o instanceof Date || o instanceof Calendar || o instanceof TemporalAccessor;
  }

  @Override
  public String toString() {
    return property + " " + operator.symbol + (values != null ? " " + List.of(values) : value != null ? " " + value : "");
  }
}
