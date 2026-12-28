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

import com.arcadedb.database.Database;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.ErrorCode;
import de.bwaldvogel.mongo.exception.MongoServerError;
import de.bwaldvogel.mongo.exception.TypeMismatchException;

import java.util.AbstractCollection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * The limits applied while the expressions of one aggregation are evaluated: the elements the {@code $range} expressions build for
 * one document are held to {@code arcadedb.queryMaxHeapElementsAllowedPerOp}, and a {@code $redact} is answered with the value of
 * its expression as it is.
 * <p>
 * The expressions of the bundled library are an enum, which cannot be overridden, and they are evaluated inside it, also once per
 * element of a {@code $map}. So each {@code $range} of the request is rewritten to ask this class first, through the one operator
 * that hands an evaluated value to a Java object: {@code $in} calls {@code contains()} on its second operand. The operands are
 * evaluated once, into a document:
 * <pre>
 * {$range: [start, end, step]}
 *   = first({$map: {input: [{s: start, e: end, t: step}], as: V,
 *       in: {$cond: [{$in: ['$$V', limit]}, {$range: ['$$V.s', '$$V.e', '$$V.t']}, null]}}})
 * </pre>
 * One instance serves one command and is not thread-safe.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class MongoPipelineLimits {
  private static final String PREFIX = "arcadedb-";

  private final OperationHeapLimit        limit;
  private final AbstractCollection<Object> rangeCheck = new Check() {
    @Override
    public boolean contains(final Object operands) {
      addRange((Document) operands);
      return true;
    }
  };
  private final AbstractCollection<Object> redactCheck = new Check() {
    @Override
    public boolean contains(final Object answer) {
      if (!(answer instanceof String))
        throw new TypeMismatchException("Result of $redact expression should be: $$DESCEND, $$PRUNE or $$KEEP, but found " + answer);
      return true;
    }
  };
  /** The elements the ranges have built for the document being evaluated. */
  private       long                      elements;
  private       int                       rewritten;

  /** An object the rewritten expressions hand a value to: a collection with no elements, so that nothing else reads it. */
  private abstract static class Check extends AbstractCollection<Object> {
    @Override
    public Iterator<Object> iterator() {
      return Collections.emptyIterator();
    }

    @Override
    public int size() {
      return 0;
    }
  }

  MongoPipelineLimits(final Database database) {
    this.limit = MongoResultHeap.of(database, "$range");
  }

  /** The number of elements the ranges have built for the current document, for {@link #restore}. */
  long mark() {
    return elements;
  }

  /** Goes back to the count of a document whose evaluation was interrupted by the one of other documents (a {@code $lookup}). */
  void restore(final long mark) {
    elements = mark;
  }

  /** The evaluation of another document starts. */
  void nextDocument() {
    elements = 0L;
  }

  /**
   * The pipeline with its {@code $range} expressions and {@code $redact} stages rewritten: the same list when it holds none. To be
   * applied after the other rewrites of the pipeline.
   */
  List<Document> bounded(final List<Document> pipeline) {
    @SuppressWarnings("unchecked")
    final List<Document> result = (List<Document>) walk(pipeline);
    return result;
  }

  private Object walk(final Object value) {
    if (value instanceof List<?> list) {
      List<Object> result = null;
      for (int i = 0; i < list.size(); i++) {
        final Object item = list.get(i);
        final Object converted = walk(item);
        if (converted != item && result == null) // NOPMD: identity, the same instance says nothing changed
          result = new ArrayList<>(list.subList(0, i));
        if (result != null)
          result.add(converted);
      }
      return result != null ? result : list;
    }
    if (!(value instanceof Document document))
      return value;

    if (document.size() == 1) {
      final Map.Entry<String, Object> entry = document.entrySet().iterator().next();
      final Object operand = entry.getValue();
      switch (entry.getKey()) {
      case "$literal":
        // a value, never an expression
        return document;
      case "$match": {
        final Object converted = query(operand);
        return converted == operand ? document : new Document("$match", converted); // NOPMD: identity, unchanged
      }
      case "$redact":
        if (operand instanceof Document expression)
          return new Document("$redact", answerOf(walk(expression)));
        break;
      case "$range":
        if (operand instanceof List<?> operands && (operands.size() == 2 || operands.size() == 3)
            && !MongoArrayIteration.isIndexes(operands))
          return range((List<?>) walk(operands));
        break;
      default:
        break;
      }
    }

    Document result = null;
    for (final Map.Entry<String, Object> entry : document.entrySet()) {
      final Object item = entry.getValue();
      final Object converted = walk(item);
      if (converted != item && result == null) // NOPMD: identity, the same instance says nothing changed
        result = new Document(document);
      if (result != null)
        result.put(entry.getKey(), converted);
    }
    return result != null ? result : document;
  }

  /** A {@code $match} query: only the operand of an {@code $expr} is an expression, also in the branches of its logical operators. */
  private Object query(final Object value) {
    if (value instanceof List<?> branches) {
      List<Object> result = null;
      for (int i = 0; i < branches.size(); i++) {
        final Object branch = branches.get(i);
        final Object converted = query(branch);
        if (converted != branch && result == null) // NOPMD: identity, the same instance says nothing changed
          result = new ArrayList<>(branches.subList(0, i));
        if (result != null)
          result.add(converted);
      }
      return result != null ? result : branches;
    }
    if (!(value instanceof Document query))
      return value;
    Document result = null;
    for (final Map.Entry<String, Object> entry : query.entrySet()) {
      final Object operand = entry.getValue();
      final Object converted = switch (entry.getKey()) {
        case "$expr" -> walk(operand);
        case "$and", "$or", "$nor" -> query(operand);
        default -> operand;
      };
      if (converted != operand && result == null) // NOPMD: identity, the same instance says nothing changed
        result = new Document(query);
      if (result != null)
        result.put(entry.getKey(), converted);
    }
    return result != null ? result : query;
  }

  private Document range(final List<?> operands) {
    final String variable = PREFIX + "g" + rewritten++;
    final Document values = new Document("s", operands.get(0)).append("e", operands.get(1));
    final List<Object> read = new ArrayList<>(3);
    read.add("$$" + variable + ".s");
    read.add("$$" + variable + ".e");
    if (operands.size() == 3) {
      values.append("t", operands.get(2));
      read.add("$$" + variable + ".t");
    }
    return checked(values, variable, rangeCheck, "$$" + variable, new Document("$range", read));
  }

  /** The value of the expression of a {@code $redact}, which the library would evaluate again when it is a document. */
  private Document answerOf(final Object expression) {
    final String variable = PREFIX + "d" + rewritten++;
    return checked(new Document("w", expression), variable, redactCheck, "$$" + variable + ".w", "$$" + variable + ".w");
  }

  /** {@code answer} once {@code check} has accepted {@code handed}, both reading {@code values} bound to {@code variable}. */
  private static Document checked(final Document values, final String variable, final Object check, final String handed,
      final Object answer) {
    final List<Object> input = new ArrayList<>(1);
    input.add(values);
    final Document guarded = new Document("$cond",
        Arrays.asList(new Document("$in", Arrays.asList(handed, check)), answer, null));
    final Document map = new Document("$map", new Document("input", input).append("as", variable).append("in", guarded));
    return new Document("$arrayElemAt", Arrays.asList(map, 0));
  }

  /**
   * Counts the elements a {@code $range} of these operands is about to build. Operands the library refuses are left to it.
   */
  private void addRange(final Document operands) {
    final Object first = operands.get("s");
    final Object second = operands.get("e");
    final Object third = operands.containsKey("t") ? operands.get("t") : Integer.valueOf(1);
    if (!isInteger(first) || !isInteger(second) || !isInteger(third))
      return;

    final long start = ((Number) first).intValue();
    final long end = ((Number) second).intValue();
    final long step = ((Number) third).intValue();
    final long span = step > 0 ? end - start : start - end;
    if (step == 0 || span <= 0)
      return;

    final long stride = Math.abs(step);
    final long count = (span - 1) / stride + 1;
    // the library counts in 32 bits: a step past the last element that wraps around starts over and never ends
    final long beyond = step > 0 ? start + count * stride : start - count * stride;
    if (beyond > Integer.MAX_VALUE || beyond < Integer.MIN_VALUE)
      throw new MongoServerError(ErrorCode.BadValue.getValue(), ErrorCode.BadValue.getName(),
          "$range cannot step past the limits of a 32-bit integer: [" + start + ", " + end + ", " + step + "]");

    elements += count;
    limit.check(elements);
  }

  private static boolean isInteger(final Object value) {
    return value instanceof Number number && number.doubleValue() == number.intValue();
  }
}
