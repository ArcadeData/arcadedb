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
import de.bwaldvogel.mongo.bson.Document;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The library's aggregation expressions answer {@link Missing} for a field a document has not, and the encoder of a reply cannot write
 * it: the reply failed with "Unexpected missing value" and the connection was closed ({@code {$project: {w: ['$t']}}} over a
 * document without {@code t}).
 * <p>
 * What mongod answers depends on where the missing value comes from, which the value itself no longer tells once it sits in an array:
 * <ul>
 * <li>an element of an array literal and a result of {@code $map} are a null ({@code ['$t']} is {@code [null]}): an array is built
 * with one element for each expression. {@link #nullWhereAnArrayTakesMissing} tells the expression so before the library runs it,
 * so the stages that follow read the null too</li>
 * <li>an element a path through an array does not find is no element at all ({@code '$ad.x'} over {@code [{x: 1}, {y: 2}, 3]} is
 * {@code [1]}), and so it is in the set a set operator builds from such an array: {@link #withoutMissing} leaves it out of the
 * answer</li>
 * <li>a field of a document is left out of the document, by {@link #withoutMissing} as well</li>
 * </ul>
 * Two limits, both on purpose:
 * <ul>
 * <li>{@link #nullWhereAnArrayTakesMissing} reads the pipeline by the names of its keys, not by their position: a key named
 * {@code $project} or {@code $map} is taken for the stage or the operator at any depth, outside a {@code $match} and a
 * {@code $literal}. No field of a document can have such a name in an expression, so nothing else is rewritten</li>
 * <li>only the documents an aggregation answers are cleaned. A pipeline that starts with {@code $changeStream} is handed to the
 * oplog, which this server never enables: its cursor answers no document, so there is nothing to clean there. Should the oplog be
 * enabled one day, the documents of that cursor need {@link #withoutMissing} too</li>
 * </ul>
 */
final class MongoMissingValues {
  /** The stages that answer the documents they read as they are: no value of theirs is computed, so none can be missing. */
  private static final Set<String> PASS_THROUGH_STAGES = Set.of("$match", "$sort", "$limit", "$skip");

  private MongoMissingValues() {
  }

  /** Whether a stage of the pipeline computes the values it answers, which is where the library leaves a missing value in them. */
  static boolean computesValues(final List<Document> pipeline) {
    for (final Document stage : pipeline)
      if (stage.size() != 1 || !PASS_THROUGH_STAGES.contains(stage.keySet().iterator().next()))
        return true;
    return false;
  }

  /**
   * The pipeline with the expressions that build an array of one element for each of their operands (the array literal a
   * {@code $project} gives a field, and the {@code in} of a {@code $map}, which {@link MongoArrayLiterals} has made of the other
   * literals by now) answering a null for a missing one,
   * in the sub-pipelines as well. A {@code $match} holds a query and a {@code $literal} a value: neither is read.
   */
  static List<Document> nullWhereAnArrayTakesMissing(final List<Document> pipeline) {
    final List<Document> result = new ArrayList<>(pipeline.size());
    for (final Document stage : pipeline)
      result.add(nullWhereAnArrayTakesMissing(stage));
    return result;
  }

  private static Document nullWhereAnArrayTakesMissing(final Document document) {
    final Document copy = new Document();
    for (final Map.Entry<String, Object> entry : document.entrySet()) {
      final String name = entry.getKey();
      final Object value = entry.getValue();
      if ("$match".equals(name) || "$literal".equals(name))
        copy.put(name, value);
      else if ("$project".equals(name) && value instanceof Document projection) {
        final Document converted = new Document();
        for (final Map.Entry<String, Object> field : projection.entrySet())
          converted.put(field.getKey(),
              field.getValue() instanceof List<?> literal ? elementsOrNull(literal) : nullInArrays(field.getValue()));
        copy.put(name, converted);
      } else if ("$map".equals(name) && value instanceof Document map && map.containsKey("in")) {
        final Document converted = nullWhereAnArrayTakesMissing(map);
        converted.put("in", orNull(converted.get("in")));
        copy.put(name, converted);
      } else
        copy.put(name, nullInArrays(value));
    }
    return copy;
  }

  private static Object nullInArrays(final Object value) {
    if (value instanceof Document document)
      return nullWhereAnArrayTakesMissing(document);
    if (value instanceof List<?> list) {
      final List<Object> copy = new ArrayList<>(list.size());
      for (final Object element : list)
        copy.add(nullInArrays(element));
      return copy;
    }
    return value;
  }

  private static List<Object> elementsOrNull(final List<?> literal) {
    final List<Object> copy = new ArrayList<>(literal.size());
    for (final Object element : literal)
      copy.add(orNull(nullInArrays(element)));
    return copy;
  }

  /** {@code expression}, or a null when it is missing: a constant cannot be, and is left as it is. */
  private static Object orNull(final Object expression) {
    if (!(expression instanceof Document) && !(expression instanceof String text && text.startsWith("$")))
      return expression;
    final List<Object> operands = new ArrayList<>(2);
    operands.add(expression);
    operands.add(null);
    return new Document("$ifNull", operands);
  }

  /** The document as it is answered: the same instance when it holds no missing value. */
  static Document withoutMissing(final Document document) {
    return holdsMissing(document) ? (Document) cleaned(document) : document;
  }

  private static boolean holdsMissing(final Object value) {
    if (value instanceof Missing)
      return true;
    if (value instanceof Document document) {
      for (final Object member : document.values())
        if (holdsMissing(member))
          return true;
    } else if (value instanceof Collection<?> collection)
      for (final Object element : collection)
        if (holdsMissing(element))
          return true;
    return false;
  }

  private static Object cleaned(final Object value) {
    if (value instanceof Document document) {
      final Document copy = new Document();
      for (final Map.Entry<String, Object> entry : document.entrySet())
        if (!(entry.getValue() instanceof Missing))
          copy.put(entry.getKey(), cleaned(entry.getValue()));
      return copy;
    }
    if (value instanceof Collection<?> collection) {
      // a set the library builds ($setUnion) is an array of the reply as well, in the order of the set
      final List<Object> copy = new ArrayList<>(collection.size());
      for (final Object element : collection)
        if (!(element instanceof Missing))
          copy.add(cleaned(element));
      return copy;
    }
    return value;
  }
}
