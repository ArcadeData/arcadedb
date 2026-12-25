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
package com.arcadedb.mongo;

import de.bwaldvogel.mongo.backend.Missing;
import de.bwaldvogel.mongo.backend.Utils;
import de.bwaldvogel.mongo.backend.aggregation.Expression;
import de.bwaldvogel.mongo.bson.Document;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * An expression of an aggregation stage, evaluated once (issue #15687). The one entry the bundled library gives to its expressions,
 * {@code Expression.evaluateDocument}, evaluates the expression and then, when the answer is a document, each of its fields again as
 * an expression: a string of the data that starts with {@code $} was read as a path ({@code '$t'} became the value of {@code t}), and
 * one that reads as a variable ({@code '$$foo'}) failed the command with "undefined variable". mongod evaluates an expression once:
 * what it computes is a value.
 * <p>
 * The expression is read when the stage is made, into what it takes to evaluate it:
 * <ul>
 *   <li>a value that is no expression (a number, a string without a {@code $}, a list the library answers as it is) is itself</li>
 *   <li>the path of a field ({@code '$a.b'}) is read from the document, with the library's own reader</li>
 *   <li>a document written in the stage ({@code {a: '$x', b: {$add: [...]}}}) holds an expression per field: each is evaluated once,
 *   and a field whose value is missing is left out, at any depth</li>
 *   <li>an operator or a variable is evaluated by the library, through {@link MongoArrayIteration#once}: the one evaluation its entry
 *   is left with. A document written among the arguments of an operator ({@code {$cond: [c, {a: '$x'}, {}]}}) is evaluated by the
 *   library, which keeps a field with no value as its {@link Missing}: those are left out of what the operator answers, as the second
 *   evaluation left them out</li>
 * </ul>
 * The errors are the library's: it is still the one that evaluates the operators.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class MongoExpression {
  private static final byte CONSTANT = 0;
  private static final byte PATH     = 1;
  private static final byte FIELDS   = 2;
  private static final byte LIBRARY  = 3;
  /** A {@link #LIBRARY} one that holds a document written in the request: its answer may hold fields with no value. */
  private static final byte WRITTEN  = 4;

  private final byte              kind;
  /** The value, the path or the expression of the library, by {@link #kind}. */
  private final Object            operand;
  private final String[]          names;
  private final MongoExpression[] values;

  private MongoExpression(final byte kind, final Object operand, final String[] names, final MongoExpression[] values) {
    this.kind = kind;
    this.operand = operand;
    this.names = names;
    this.values = values;
  }

  static MongoExpression of(final Object expression) {
    if (expression instanceof String text) {
      if (!text.startsWith("$"))
        return new MongoExpression(CONSTANT, text, null, null);
      // a variable is the library's: the ones a stage binds, $$ROOT, $$NOW, and the error for one that is not defined
      return text.startsWith("$$") ?
          new MongoExpression(LIBRARY, MongoArrayIteration.once(text), null, null) :
          new MongoExpression(PATH, text.substring(1), null, null);
    }
    if (!(expression instanceof Document document))
      return new MongoExpression(CONSTANT, expression, null, null);
    if (isOperator(document))
      return new MongoExpression(holdsWrittenDocument(document.values()) ? WRITTEN : LIBRARY, MongoArrayIteration.once(document), null, null);

    final String[] names = new String[document.size()];
    final MongoExpression[] values = new MongoExpression[names.length];
    int i = 0;
    for (final Map.Entry<String, Object> entry : document.entrySet()) {
      names[i] = entry.getKey();
      values[i++] = of(entry.getValue());
    }
    return new MongoExpression(FIELDS, null, names, values);
  }

  /**
   * Whether a document of a stage is an operator and its arguments, or one the library refuses as a malformed operator, rather than a
   * document that holds an expression per field: the library takes any field whose name starts with {@code $} for an operator.
   */
  static boolean isOperator(final Document document) {
    for (final String name : document.keySet())
      if (name.startsWith("$"))
        return true;
    return false;
  }

  /**
   * Whether the arguments of an operator hold a document that is no operator, at any depth: one the library evaluates field by field.
   * The operand of a {@code $literal} is a value.
   */
  private static boolean holdsWrittenDocument(final Iterable<?> arguments) {
    for (final Object argument : arguments)
      if (argument instanceof Document document) {
        if (!isOperator(document))
          return true;
        if (!document.containsKey("$literal") && holdsWrittenDocument(document.values()))
          return true;
      } else if (argument instanceof List<?> list && holdsWrittenDocument(list))
        return true;
    return false;
  }

  /**
   * {@code value} without the fields that have no value, in the documents it holds at any depth: the same instance when there is
   * none, so that a value of the data, which holds none, is only read.
   */
  private static Object withoutMissing(final Object value) {
    if (value instanceof Document document) {
      Document result = null;
      for (final Map.Entry<String, Object> entry : document.entrySet()) {
        final Object item = entry.getValue();
        final Object kept = item instanceof Missing ? item : withoutMissing(item);
        if ((item instanceof Missing || kept != item) && result == null) { // NOPMD: identity, the same instance says nothing changed
          result = new Document();
          for (final Map.Entry<String, Object> before : document.entrySet()) {
            if (before.getKey().equals(entry.getKey()))
              break;
            result.put(before.getKey(), before.getValue());
          }
        }
        if (result != null && !(item instanceof Missing))
          result.put(entry.getKey(), kept);
      }
      return result != null ? result : document;
    }
    if (value instanceof List<?> list) {
      List<Object> result = null;
      for (int i = 0; i < list.size(); i++) {
        final Object item = list.get(i);
        final Object kept = withoutMissing(item);
        if (kept != item && result == null) // NOPMD: identity, the same instance says nothing changed
          result = new ArrayList<>(list.subList(0, i));
        if (result != null)
          result.add(kept);
      }
      return result != null ? result : list;
    }
    return value;
  }

  /** The value of the expression over {@code document}, or the library's {@link Missing} when it has none. */
  Object evaluate(final Document document) {
    switch (kind) {
    case PATH:
      return Utils.getSubdocumentValueCollectionAware(document, (String) operand);
    case FIELDS: {
      final Document result = new Document();
      for (int i = 0; i < names.length; i++) {
        final Object value = values[i].evaluate(document);
        if (!(value instanceof Missing))
          result.put(names[i], value);
      }
      return result;
    }
    case LIBRARY:
      // a list of one: the library answers a list as it is
      return ((List<?>) Expression.evaluateDocument(operand, document)).getFirst();
    case WRITTEN:
      return withoutMissing(((List<?>) Expression.evaluateDocument(operand, document)).getFirst());
    default:
      return operand;
    }
  }
}
