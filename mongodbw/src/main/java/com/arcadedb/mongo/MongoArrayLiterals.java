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

import de.bwaldvogel.mongo.backend.aggregation.Expression;
import de.bwaldvogel.mongo.bson.Document;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The array literals of an aggregation pipeline made into expressions the bundled library evaluates (issue #15556). The library
 * answers a list it meets in an expression as it is: only the list that is the direct value of a {@code $project} field has its
 * elements evaluated. Anywhere else ({@code $addFields}, an embedded document of {@code $project}, the argument of an operator, the
 * {@code _id} of a {@code $group}, an {@code $expr}) {@code ['$t']} was answered as the text {@code ['$t']} instead of the value of
 * {@code t}.
 * <p>
 * A literal that holds anything to evaluate becomes a {@code $map} over one document per element:
 * {@code [e1, e2]} is {@code {$map: {input: [{v: e1}, {v: e2}], as: E, in: {$ifNull: ['$$E.v', null]}}}}. The library evaluates each
 * element of the input once, in the scope of the literal (the variables of an enclosing {@code $map} or {@code $reduce} included), and
 * the element is read back through the path of a document, so a string of the data that reads as a path is never evaluated a second
 * time. A missing element is a null, as mongod answers it.
 * <p>
 * What is left as it is: a list of constants (it evaluates to itself), the list that is the direct value of a {@code $project} field and
 * the {@code input} list of {@code $map}, {@code $filter} and {@code $reduce} (the library evaluates their elements itself: a missing
 * one is made a null there, which mongod answers too), the operand of {@code $literal}, the arguments of an operator the library does
 * not have ({@code $switch}, {@code $let}, {@code $zip}...: it refuses the expression as it is, and a list there may be no array literal,
 * as the {@code branches} of a {@code $switch}), the queries of a {@code $match} (only the operand of its {@code $expr} is an
 * expression), and the stages that hold no expression. The pipeline of the request is not modified: the stages that change are copies,
 * the others are the same instances. A stage, list or document that does not change is the same instance (hence the comparisons by
 * reference): a pipeline with no literal to evaluate costs a walk and no allocation.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class MongoArrayLiterals {
  /**
   * The variable of the {@code $map} a literal becomes: it is only read by its {@code in}, which no expression of a client reaches. A
   * {@code -} is no character of a variable name mongod accepts, so no pipeline a client could run on mongod binds it around a literal.
   */
  private static final String      ELEMENT               = "arcadedb-element";
  private static final String      ELEMENT_VALUE         = "$$" + ELEMENT + ".v";
  /** The operators whose {@code input} list the library evaluates element by element itself. */
  private static final Set<String> ARRAY_INPUT_OPERATORS = Set.of("$map", "$filter", "$reduce");
  /**
   * The operators of the library's expressions. A document argument of one of them is either the named arguments of {@code $map},
   * {@code $filter}, {@code $reduce}, {@code $cond}, {@code $convert} and {@code $dateToString}, whose values the library evaluates
   * each as an expression, or an expression object the library evaluates field by field: either way each value is an expression.
   */
  private static final Set<String> LIBRARY_OPERATORS     = libraryOperators();

  private MongoArrayLiterals() {
  }

  /**
   * Whether a conversion answered the instance it was given, which is how it says that nothing changed. By identity on purpose, not
   * {@code equals()}: an unchanged stage, list or document must be found unchanged without walking it.
   */
  private static boolean same(final Object converted, final Object original) {
    return converted == original; // NOPMD: identity is the point, a conversion answers the same instance when nothing changed
  }

  private static Set<String> libraryOperators() {
    final Set<String> names = new HashSet<>();
    for (final Expression operator : Expression.values())
      names.add(operator.name());
    return Set.copyOf(names);
  }

  /**
   * The pipeline with its array literals evaluated: the same list when none is to change.
   */
  static List<Document> evaluated(final List<Document> pipeline) {
    List<Document> result = null;
    for (int i = 0; i < pipeline.size(); i++) {
      final Document stage = pipeline.get(i);
      final Document converted = stage(stage);
      if (!same(converted, stage) && result == null)
        result = new ArrayList<>(pipeline.subList(0, i));
      if (result != null)
        result.add(converted);
    }
    return result != null ? result : pipeline;
  }

  private static Document stage(final Document stage) {
    // a stage of more than one name is refused by the library as it is
    if (stage.size() != 1)
      return stage;
    final Map.Entry<String, Object> entry = stage.entrySet().iterator().next();
    final Object value = entry.getValue();
    final Object converted = switch (entry.getKey()) {
      // a field of $project that is a list is evaluated element by element by the library already
      case "$project" -> value instanceof Document fields ? fields(fields, true) : value;
      case "$addFields" -> value instanceof Document fields ? fields(fields, false) : value;
      case "$group" -> value instanceof Document fields ? accumulators(fields) : value;
      case "$replaceRoot" -> value instanceof Document options ? field(options, "newRoot") : value;
      case "$sortByCount", "$redact" -> operand(value);
      case "$bucket" -> value instanceof Document options ? field(field(options, "groupBy"), "output") : value;
      case "$match" -> value instanceof Document query ? query(query) : value;
      case "$facet" -> value instanceof Document branches ? branches(branches) : value;
      case "$lookup", "$unionWith" -> value instanceof Document options ? lookup(options) : value;
      default -> value;
    };
    return same(converted, value) ? stage : new Document(entry.getKey(), converted);
  }

  /**
   * The value of an expression with its array literals evaluated: the same instance when it holds none.
   */
  static Object expression(final Object value) {
    if (value instanceof List<?> list)
      return isConstant(list) ? list : arrayOf(list);
    if (value instanceof Document document) {
      if (document.size() == 1) {
        final Map.Entry<String, Object> entry = document.entrySet().iterator().next();
        final String name = entry.getKey();
        if (name.startsWith("$")) {
          // an operator: the operand of $literal is a value, never an expression. An operator the library does not have ($switch,
          // $let, $zip...) is refused by it as it is: what its arguments mean (a list of branches, named variables) is not known here
          if ("$literal".equals(name) || !LIBRARY_OPERATORS.contains(name))
            return document;
          final Object arguments = entry.getValue();
          final Object converted = ARRAY_INPUT_OPERATORS.contains(name) && arguments instanceof Document named ?
              withInput(named) :
              "$sum".equals(name) && arguments instanceof List<?> list && list.size() == 1 && list.getFirst() instanceof List<?> values ?
                  sumOfOneList(list, values) :
                  operand(arguments);
          return same(converted, arguments) ? document : new Document(name, converted);
        }
      }
      // an expression object (or the named arguments of an operator): each field is an expression
      return fields(document, false);
    }
    return value;
  }

  /**
   * {@code {$sum: [[e1, e2]]}}: the library evaluates the elements of that one list itself, as the arguments of the {@code $sum}, so the
   * list stays a list (a literal would have its elements evaluated a second time) and only the literals it holds are rewritten. A list
   * of one list is unwrapped by the library again ({@code [[[e1, e2]]]}), down to the list whose elements it evaluates.
   */
  private static List<?> sumOfOneList(final List<?> arguments, final List<?> values) {
    final Object converted = values.size() == 1 && values.getFirst() instanceof List<?> inner ? sumOfOneList(values, inner) : operand(values);
    if (same(converted, values))
      return arguments;
    final List<Object> result = new ArrayList<>(1);
    result.add(converted);
    return result;
  }

  /**
   * The operand of an operator or of a stage: a list there is the list of its arguments, each an expression, and not an array literal.
   */
  private static Object operand(final Object value) {
    if (!(value instanceof List<?> arguments))
      return expression(value);
    List<Object> result = null;
    for (int i = 0; i < arguments.size(); i++) {
      final Object argument = arguments.get(i);
      final Object converted = expression(argument);
      if (!same(converted, argument) && result == null)
        result = new ArrayList<>(arguments.subList(0, i));
      if (result != null)
        result.add(converted);
    }
    return result != null ? result : arguments;
  }

  /**
   * @param listIsOperand whether a field that is a list is a list the library evaluates itself (the direct value of a {@code $project}
   *                      field), rather than an array literal
   */
  private static Document fields(final Document fields, final boolean listIsOperand) {
    Document result = null;
    for (final Map.Entry<String, Object> entry : fields.entrySet()) {
      final Object value = entry.getValue();
      final Object converted = listIsOperand ? operand(value) : expression(value);
      if (!same(converted, value) && result == null)
        result = copyBefore(fields, entry.getKey());
      if (result != null)
        result.put(entry.getKey(), converted);
    }
    return result != null ? result : fields;
  }

  /** The options of a stage with the expression of one of them evaluated. */
  private static Document field(final Document options, final String name) {
    if (!options.containsKey(name))
      return options;
    final Object value = options.get(name);
    final Object converted = "output".equals(name) && value instanceof Document output ? accumulators(output) : operand(value);
    if (same(converted, value))
      return options;
    final Document result = new Document(options);
    result.put(name, converted);
    return result;
  }

  /**
   * The fields of a {@code $group} or of the {@code output} of a {@code $bucket}: the {@code _id} is an expression, every other field an
   * accumulator ({@code {$push: operand}}), whose operand is an expression.
   */
  private static Document accumulators(final Document fields) {
    Document result = null;
    for (final Map.Entry<String, Object> entry : fields.entrySet()) {
      final Object value = entry.getValue();
      final Object converted;
      if ("_id".equals(entry.getKey()))
        converted = expression(value);
      else if (value instanceof Document accumulator && accumulator.size() == 1) {
        final Map.Entry<String, Object> operator = accumulator.entrySet().iterator().next();
        final Object operand = operand(operator.getValue());
        converted = same(operand, operator.getValue()) ? accumulator : new Document(operator.getKey(), operand);
      } else
        converted = value;
      if (!same(converted, value) && result == null)
        result = copyBefore(fields, entry.getKey());
      if (result != null)
        result.put(entry.getKey(), converted);
    }
    return result != null ? result : fields;
  }

  /**
   * The named arguments of {@code $map}, {@code $filter} and {@code $reduce}: the library evaluates each element of an {@code input}
   * list itself, once, so the list stays a list and a missing element is made a null, as the {@code $$this} of mongod reads it.
   */
  private static Document withInput(final Document arguments) {
    Document result = null;
    for (final Map.Entry<String, Object> entry : arguments.entrySet()) {
      final Object value = entry.getValue();
      final Object converted = "input".equals(entry.getKey()) && value instanceof List<?> list ? elementsOrNull(list) : expression(value);
      if (!same(converted, value) && result == null)
        result = copyBefore(arguments, entry.getKey());
      if (result != null)
        result.put(entry.getKey(), converted);
    }
    return result != null ? result : arguments;
  }

  private static List<?> elementsOrNull(final List<?> list) {
    if (isConstant(list))
      return list;
    final List<Object> result = new ArrayList<>(list.size());
    for (final Object element : list)
      result.add(isConstant(element) ? element : orNull(expression(element)));
    return result;
  }

  /** The array literal as a {@code $map} the library evaluates: see the class description. */
  private static Document arrayOf(final List<?> literal) {
    final List<Object> input = new ArrayList<>(literal.size());
    for (final Object element : literal)
      input.add(new Document("v", expression(element)));
    return new Document("$map", new Document("input", input).append("as", ELEMENT).append("in", orNull(ELEMENT_VALUE)));
  }

  private static Document orNull(final Object expression) {
    return new Document("$ifNull", Arrays.asList(expression, null));
  }

  /**
   * A {@code $match} query: only the operand of an {@code $expr} is an expression, at the top of the query or in a branch of its
   * logical operators. Every other part is a query, read as a query.
   */
  private static Document query(final Document query) {
    Document result = null;
    for (final Map.Entry<String, Object> entry : query.entrySet()) {
      final String name = entry.getKey();
      final Object value = entry.getValue();
      final Object converted = switch (name) {
        // the operand of $expr is one expression: a list there is an array literal
        case "$expr" -> expression(value);
        case "$and", "$or", "$nor" -> value instanceof List<?> branches ? queries(branches) : value;
        default -> value;
      };
      if (!same(converted, value) && result == null)
        result = copyBefore(query, name);
      if (result != null)
        result.put(name, converted);
    }
    return result != null ? result : query;
  }

  private static List<?> queries(final List<?> branches) {
    List<Object> result = null;
    for (int i = 0; i < branches.size(); i++) {
      final Object branch = branches.get(i);
      final Object converted = branch instanceof Document query ? query(query) : branch;
      if (!same(converted, branch) && result == null)
        result = new ArrayList<>(branches.subList(0, i));
      if (result != null)
        result.add(converted);
    }
    return result != null ? result : branches;
  }

  private static Document branches(final Document branches) {
    Document result = null;
    for (final Map.Entry<String, Object> entry : branches.entrySet()) {
      final Object value = entry.getValue();
      final Object converted = subPipeline(value);
      if (!same(converted, value) && result == null)
        result = copyBefore(branches, entry.getKey());
      if (result != null)
        result.put(entry.getKey(), converted);
    }
    return result != null ? result : branches;
  }

  /** A {@code $lookup} or {@code $unionWith}: the variables of its {@code let} are expressions, its {@code pipeline} a pipeline. */
  private static Document lookup(final Document options) {
    final Object let = options.get("let");
    final Object pipeline = options.get("pipeline");
    final Object convertedLet = let instanceof Document variables ? fields(variables, false) : let;
    final Object convertedPipeline = subPipeline(pipeline);
    if (same(convertedLet, let) && same(convertedPipeline, pipeline))
      return options;
    final Document result = new Document(options);
    if (!same(convertedLet, let))
      result.put("let", convertedLet);
    if (!same(convertedPipeline, pipeline))
      result.put("pipeline", convertedPipeline);
    return result;
  }

  /** A sub-pipeline: anything else than a list of stages is left for the library to refuse. */
  private static Object subPipeline(final Object value) {
    if (!(value instanceof List<?> stages))
      return value;
    for (final Object stage : stages)
      if (!(stage instanceof Document))
        return value;
    @SuppressWarnings("unchecked")
    final List<Document> pipeline = (List<Document>) stages;
    return evaluated(pipeline);
  }

  /** Whether a value evaluates to itself: no path, variable, operator or expression object in it. */
  private static boolean isConstant(final Object value) {
    if (value instanceof String text)
      return !text.startsWith("$");
    if (value instanceof Document)
      return false;
    if (value instanceof List<?> list) {
      for (final Object element : list)
        if (!isConstant(element))
          return false;
    }
    return true;
  }

  /** A copy of the fields of {@code document} that come before {@code name}, the first one that changes. */
  private static Document copyBefore(final Document document, final String name) {
    final Document copy = new Document();
    for (final Map.Entry<String, Object> entry : document.entrySet()) {
      if (entry.getKey().equals(name))
        break;
      copy.put(entry.getKey(), entry.getValue());
    }
    return copy;
  }
}
