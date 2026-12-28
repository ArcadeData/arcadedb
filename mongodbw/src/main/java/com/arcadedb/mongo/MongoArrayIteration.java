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

import de.bwaldvogel.mongo.bson.Document;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * The {@code $map}, {@code $filter} and {@code $reduce} of an aggregation pipeline made into expressions that read each element of
 * their input, and the accumulator of a {@code $reduce}, as the values they are (issue #15635). The bundled library evaluates what it
 * iterates a second time:
 * <ul>
 *   <li>each element of the input is evaluated as an expression, also when the input was computed: a string of the data that starts
 *   with {@code $} is read as a path ({@code '$t'} became the value of {@code t}, {@code '$5 off'} a missing field), a document of the
 *   data as an expression object, down to the strings it holds</li>
 *   <li>a variable whose value is a string that starts with {@code $} is evaluated again when it is read ({@code $$this},
 *   {@code $$value}), so even an element that got through was read as a path, and one like {@code '$$foo'} failed the command with
 *   "undefined variable"</li>
 * </ul>
 * The library's expressions are an enum, which cannot be overridden, so the operators are rewritten with what the library does
 * leave alone: it answers a list as it is, it reads the field of a variable that is a document without evaluating it
 * ({@code $$var.field}), and it never evaluates the answer of an operator. The input is computed once into a document
 * ({@code {w: input}}), the library iterates the indexes of that array, and each element is bound in a document of its own
 * ({@code {v: element}}) that the expression of the request reads through a path:
 * <pre>
 * {$map: {input: X, as: 'e', in: IN}}
 *   = first({$map: {input: [{w: X}], as: H, in:
 *       {$cond: [{$isArray: ['$$H.w']},
 *         {$map: {input: {$range: [0, {$size: '$$H.w'}]}, as: I, in:
 *           first({$map: {input: [{v: {$arrayElemAt: ['$$H.w', '$$I']}}], as: 'e', in: IN with $$e read as $$e.v}})}},
 *         {$map: {input: '$$H.w', as: 'e', in: null}}]}}})
 * </pre>
 * where {@code first(L)} is {@code {$arrayElemAt: [L, 0]}}. The last branch is the library's own answer to an input that is no
 * array: a null for a null or a missing one, its error for anything else. A {@code $filter} keeps the indexes its condition accepts
 * and reads their elements afterwards; a {@code $reduce} carries its accumulator in a document ({@code {v: value}}) and unwraps the
 * last one. A {@code $$ROOT} the expression reads is bound next to the input, where it still is the document of the stage: inside an
 * iteration the library answers it with the variables bound so far. An {@code input} that is an array literal holds expressions, not values: its elements are evaluated once, a missing one
 * as the null mongod makes of it, and the array they make is then iterated as any computed one.
 * <p>
 * The other rewrites that keep the library from evaluating a value a second time are here as well (issue #15687): the expression of
 * a stage evaluated once ({@link #once}), the variables of a {@code $lookup} read as the values they were bound to
 * ({@link #readingThroughAPath}), and the {@code $expr} of a {@code $match} made into the boolean it is taken for.
 * <p>
 * What is left as it is: the operand of {@code $literal}, the queries of a {@code $match} (only the operand of its {@code $expr} is an
 * expression), and an operator whose arguments the library refuses (a missing or unknown argument, a variable name that is no plain
 * name): it keeps refusing them with its own error. The pipeline of the request is not modified: a stage, list or document that does
 * not change is the same instance, so a pipeline that iterates no array costs a walk and no allocation.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class MongoArrayIteration {
  /**
   * The prefix of the variables the rewritten operators bind. A {@code -} is no character of a variable name mongod accepts, so no
   * pipeline a client could run on mongod binds or reads one of them.
   */
  private static final String   PREFIX = "arcadedb-";
  private static final String[] ROOT   = { "$$ROOT" };

  /** The number of operators rewritten so far: each one binds variables of its own, so nested ones never meet. */
  private int rewritten;

  private MongoArrayIteration() {
  }

  /**
   * The pipeline with every {@code $map}, {@code $filter} and {@code $reduce} reading its elements as values: the same list when it
   * holds none.
   */
  static List<Document> safe(final List<Document> pipeline) {
    @SuppressWarnings("unchecked")
    final List<Document> result = (List<Document>) new MongoArrayIteration().list(pipeline);
    return result;
  }

  /** An expression with every {@code $map}, {@code $filter} and {@code $reduce} it holds rewritten. */
  static Object safeExpression(final Object expression) {
    return new MongoArrayIteration().walk(expression);
  }

  /**
   * {@code expression} as one the library's {@code Expression.evaluateDocument} evaluates once (issue #15687): that method evaluates
   * the fields of a document it computed a second time, and leaves a list as it is, so the expression is the one of a {@code $map}
   * over an array of one item, whose answer is a list that holds the value. A {@code $$ROOT} the expression reads is bound in that
   * item: inside the iteration the library answers it with the variable of the iteration.
   */
  static Document once(final Object expression) {
    final String variable = PREFIX + "o";
    final Object in = substituted(expression, ROOT, new String[] { "$$" + variable + ".r" });
    return iteration("$map", listOf(same(in, expression) ? (Object) 0 : new Document("r", "$$ROOT")), variable, "in", in);
  }

  /**
   * The pipeline of a {@code $lookup} reading the variables of its {@code let} through a path (issue #15687): the library evaluates
   * again a variable whose value is a string that starts with {@code $} when it is read, and reads the field of one that is a
   * document as it is, so each variable is bound in a document ({@code {v: value}}), under {@link #lookupVariable a name of its own},
   * and {@code $$name} is read as the field {@code v} of it. The name is not the one of the request because the library refuses an
   * operator that binds a variable again ({@code {$map: {as: 'name', ...}}}), where mongod hides the outer one. The pipeline of a
   * {@code $lookup} nested in this one is left as it is: the library hands it the variables of its own {@code let} only. The same list
   * when the pipeline reads none of the variables.
   *
   * @param names the names of the variables
   */
  static List<Document> readingThroughAPath(final List<Document> pipeline, final Collection<String> names) {
    if (names.isEmpty())
      return pipeline;
    final String[] read = new String[names.size()];
    final String[] replacements = new String[read.length];
    int i = 0;
    for (final String name : names) {
      read[i] = "$$" + name;
      replacements[i++] = "$$" + lookupVariable(name) + ".v";
    }
    @SuppressWarnings("unchecked")
    final List<Document> result = (List<Document>) substituted(pipeline, read, replacements);
    return result;
  }

  /** The name a variable of the {@code let} of a {@code $lookup} is bound under: no name a request can bind or read. */
  static String lookupVariable(final String name) {
    return PREFIX + "l-" + name;
  }

  /**
   * Whether a conversion answered the instance it was given, which is how it says that nothing changed. By identity on purpose, not
   * {@code equals()}: an unchanged stage, list or document must be found unchanged without walking it.
   */
  private static boolean same(final Object converted, final Object original) {
    return converted == original; // NOPMD: identity is the point, a conversion answers the same instance when nothing changed
  }

  private Object walk(final Object value) {
    if (value instanceof List<?> list)
      return list(list);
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
        return same(converted, operand) ? document : new Document("$match", converted);
      }
      case "$map":
        if (operand instanceof Document arguments && isIteration(arguments, "in", "as"))
          return map(arguments);
        break;
      case "$filter":
        if (operand instanceof Document arguments && isIteration(arguments, "cond", "as"))
          return filter(arguments);
        break;
      case "$reduce":
        if (operand instanceof Document arguments && isIteration(arguments, "in", "initialValue") && arguments.containsKey("initialValue"))
          return reduce(arguments);
        break;
      default:
        break;
      }
    }
    return fields(document);
  }

  private List<?> list(final List<?> list) {
    List<Object> result = null;
    for (int i = 0; i < list.size(); i++) {
      final Object item = list.get(i);
      final Object converted = walk(item);
      if (!same(converted, item) && result == null)
        result = new ArrayList<>(list.subList(0, i));
      if (result != null)
        result.add(converted);
    }
    return result != null ? result : list;
  }

  private Document fields(final Document document) {
    Document result = null;
    for (final Map.Entry<String, Object> entry : document.entrySet()) {
      final Object value = entry.getValue();
      final Object converted = walk(value);
      if (!same(converted, value) && result == null)
        result = copyBefore(document, entry.getKey());
      if (result != null)
        result.put(entry.getKey(), converted);
    }
    return result != null ? result : document;
  }

  /**
   * A {@code $match} query: only the operand of an {@code $expr} is an expression, at the top of the query or in a branch of its
   * logical operators. Every other part is a query, whose documents are values to compare with. The expression is made into the
   * boolean a matcher takes its answer for (issue #15687): the matchers evaluate it with the library's
   * {@code Expression.evaluateDocument}, which evaluates the fields of a document a second time, so an expression that answers a
   * document of the data holding a string like {@code '$$foo'} failed the command instead of being true.
   */
  private Object query(final Object value) {
    if (!(value instanceof Document query))
      return value;
    Document result = null;
    for (final Map.Entry<String, Object> entry : query.entrySet()) {
      final String name = entry.getKey();
      final Object operand = entry.getValue();
      final Object converted = switch (name) {
        case "$expr" -> truthOf(walk(operand));
        case "$and", "$or", "$nor" -> operand instanceof List<?> branches ? queries(branches) : operand;
        default -> operand;
      };
      if (!same(converted, operand) && result == null)
        result = copyBefore(query, name);
      if (result != null)
        result.put(name, converted);
    }
    return result != null ? result : query;
  }

  /**
   * {@code {$eq: [{$toBool: [expression]}, true]}}: whether the answer of the expression is true, as the matchers take it (a null or
   * a missing value, a false and a zero are not). The comparison is there for the library's matcher, which tests the {@code $match}
   * of the pipeline of a {@code $lookup}: it refuses an {@code $expr} whose operator is not also the name of a query operator.
   */
  private static Document truthOf(final Object expression) {
    return new Document("$eq", Arrays.asList(new Document("$toBool", listOf(expression)), true));
  }

  private List<?> queries(final List<?> branches) {
    List<Object> result = null;
    for (int i = 0; i < branches.size(); i++) {
      final Object branch = branches.get(i);
      final Object converted = query(branch);
      if (!same(converted, branch) && result == null)
        result = new ArrayList<>(branches.subList(0, i));
      if (result != null)
        result.add(converted);
    }
    return result != null ? result : branches;
  }

  /**
   * Whether the arguments of a {@code $map}, {@code $filter} or {@code $reduce} are the ones the library accepts: an {@code input},
   * the expression it applies, nothing it does not know, and a variable name that is a plain one. Anything else is left for the
   * library to refuse.
   *
   * @param expression the name of the expression applied to each element ({@code in}, {@code cond})
   * @param optional   the one other argument the operator takes
   */
  private static boolean isIteration(final Document arguments, final String expression, final String optional) {
    if (!arguments.containsKey("input") || !arguments.containsKey(expression))
      return false;
    for (final String name : arguments.keySet())
      if (!"input".equals(name) && !expression.equals(name) && !optional.equals(name))
        return false;
    if ("as".equals(optional) && arguments.containsKey("as"))
      // ROOT is a name mongod refuses: here it would hide the $$ROOT that is bound next to the input
      return arguments.get("as") instanceof String name && !name.isEmpty() && name.indexOf('$') < 0 && name.indexOf('.') < 0
          && !"ROOT".equals(name);
    return true;
  }

  private Object map(final Document arguments) {
    final int id = rewritten++;
    final String element = (String) arguments.getOrDefault("as", "this");
    final String holder = PREFIX + "h" + id;
    final String index = PREFIX + "i" + id;
    final String array = "$$" + holder + ".w";

    final Object read = substituted(arguments.get("in"), new String[] { "$$" + element }, new String[] { "$$" + element + ".v" });
    final Object in = substituted(read, ROOT, new String[] { "$$" + holder + ".r" });
    final Document iterated = iteration("$map", indexes(array), index, "in", bound(array, "$$" + index, element, walk(in)));
    final Document refused = iteration("$map", array, element, "in", null);
    return overInput(arguments.get("input"), null, !same(in, read), holder, array, iterated, refused);
  }

  private Object filter(final Document arguments) {
    final int id = rewritten++;
    final String element = (String) arguments.getOrDefault("as", "this");
    final String holder = PREFIX + "h" + id;
    final String index = PREFIX + "i" + id;
    final String array = "$$" + holder + ".w";

    final Object read = substituted(arguments.get("cond"), new String[] { "$$" + element }, new String[] { "$$" + element + ".v" });
    final Object cond = substituted(read, ROOT, new String[] { "$$" + holder + ".r" });
    // the indexes the condition accepts, then their elements: what a $filter answers is iterated to be read, and a document that
    // holds an element would be evaluated by that iteration
    final Document accepted = iteration("$filter", indexes(array), index, "cond", bound(array, "$$" + index, element, walk(cond)));
    final Document iterated = iteration("$map", accepted, index, "in", elementAt(array, "$$" + index));
    final Document refused = iteration("$filter", array, element, "cond", null);
    return overInput(arguments.get("input"), null, !same(cond, read), holder, array, iterated, refused);
  }

  private Object reduce(final Document arguments) {
    final int id = rewritten++;
    final String holder = PREFIX + "h" + id;
    final String step = PREFIX + "s" + id;
    final String last = PREFIX + "r" + id;
    final String array = "$$" + holder + ".w";

    final Object read = substituted(arguments.get("in"), new String[] { "$$this", "$$value" },
        new String[] { "$$" + step + ".t", "$$" + step + ".a" });
    final Object in = substituted(read, ROOT, new String[] { "$$" + holder + ".r" });
    // each step binds the element and the accumulator in one document, and answers the next accumulator in a document as well
    final Document bindings = new Document("t", elementAt(array, "$$this")).append("a", "$$value.v");
    final Document reduced = new Document("$reduce", new Document("input", indexes(array))//
        .append("initialValue", new Document("v", "$$" + holder + ".i"))//
        .append("in", first(iteration("$map", listOf(bindings), step, "in", new Document("v", walk(in))))));
    final Document iterated = first(iteration("$map", listOf(reduced), last, "in", "$$" + last + ".v"));
    final Document refused = new Document("$reduce", new Document("input", array).append("initialValue", null).append("in", null));
    return overInput(arguments.get("input"), new Object[] { walk(arguments.get("initialValue")) }, !same(in, read), holder, array, iterated,
        refused);
  }

  /**
   * The input computed once and bound in a document, then iterated when it is an array, or handed to the library's own operator when
   * it is not.
   *
   * @param initialValue the initial value of a {@code $reduce} in an array of one, computed right after the input as the library
   *                     does; {@code null} for the other operators
   * @param readsRoot    whether the expression of the operator reads {@code $$ROOT}, which is then bound here, where it still is
   *                     the document of the stage: inside the iteration the library answers it with the variables bound so far
   */
  private Object overInput(final Object input, final Object[] initialValue, final boolean readsRoot, final String holder,
      final String array, final Document iterated, final Document refused) {
    final Document computed = new Document("w", inputArray(input));
    if (initialValue != null)
      computed.append("i", initialValue[0]);
    if (readsRoot)
      computed.append("r", "$$ROOT");
    final Document guarded = new Document("$cond", Arrays.asList(new Document("$isArray", listOf(array)), iterated, refused));
    return first(iteration("$map", listOf(computed), holder, "in", guarded));
  }

  /**
   * The input of an operator as an expression that answers the array to iterate. An array literal that holds something to evaluate
   * is evaluated element by element, once, each element in a document so that what it evaluates to is read through a path.
   */
  private Object inputArray(final Object input) {
    if (!(input instanceof List<?> literal) || isConstant(literal))
      return walk(input);
    final String element = PREFIX + "e" + rewritten++;
    final List<Object> elements = new ArrayList<>(literal.size());
    for (final Object item : literal)
      elements.add(new Document("v", walk(item)));
    return iteration("$map", elements, element, "in", new Document("$ifNull", Arrays.asList("$$" + element + ".v", null)));
  }

  /** Whether the elements of an array literal evaluate to themselves: the library reads a string with a {@code $} and a document. */
  private static boolean isConstant(final List<?> literal) {
    for (final Object item : literal)
      if (item instanceof Document || item instanceof String text && text.startsWith("$"))
        return false;
    return true;
  }

  /** {@code expression} evaluated with the element at {@code index} bound to {@code variable}, in a document. */
  private static Document bound(final String array, final String index, final String variable, final Object expression) {
    return first(iteration("$map", listOf(new Document("v", elementAt(array, index))), variable, "in", expression));
  }

  private static Document iteration(final String operator, final Object input, final String variable, final String name,
      final Object expression) {
    return new Document(operator, new Document("input", input).append("as", variable).append(name, expression));
  }

  private static Document indexes(final String array) {
    return new Document("$range", Arrays.asList(0, new Document("$size", array)));
  }

  /**
   * Whether the operands of a {@code $range} are the ones {@link #indexes} writes: the indexes of an array that is already held, not
   * a range of the request.
   */
  static boolean isIndexes(final List<?> operands) {
    return operands.size() == 2 && operands.get(1) instanceof Document size && size.get("$size") instanceof String array
        && array.startsWith("$$" + PREFIX);
  }

  private static Document elementAt(final String array, final String index) {
    return new Document("$arrayElemAt", Arrays.asList(array, index));
  }

  private static Document first(final Object array) {
    return new Document("$arrayElemAt", Arrays.asList(array, 0));
  }

  private static List<Object> listOf(final Object item) {
    final List<Object> list = new ArrayList<>(1);
    list.add(item);
    return list;
  }

  /**
   * An expression with its reads of some variables replaced: {@code $$name} and {@code $$name.path} become {@code replacement} and
   * {@code replacement.path}. The operand of a {@code $literal} is a value, and an operator that binds one of the names again hides
   * it from its own expression. In the stages of a pipeline, only the {@code $expr} of a {@code $match} is an expression, and of a
   * {@code $lookup} with a pipeline only the variables of its {@code let} are read here. The same instance when nothing is read.
   *
   * @param names        the variables as they are read, {@code $$name}
   * @param replacements what each one is read as instead
   */
  private static Object substituted(final Object expression, final String[] names, final String[] replacements) {
    if (expression instanceof String text) {
      if (text.startsWith("$$"))
        for (int i = 0; i < names.length; i++) {
          final String name = names[i];
          if (name == null || !text.startsWith(name))
            continue;
          if (text.length() == name.length())
            return replacements[i];
          if (text.charAt(name.length()) == '.')
            return replacements[i] + text.substring(name.length());
        }
      return text;
    }
    if (expression instanceof List<?> list) {
      List<Object> result = null;
      for (int i = 0; i < list.size(); i++) {
        final Object item = list.get(i);
        final Object converted = substituted(item, names, replacements);
        if (!same(converted, item) && result == null)
          result = new ArrayList<>(list.subList(0, i));
        if (result != null)
          result.add(converted);
      }
      return result != null ? result : list;
    }
    if (!(expression instanceof Document document))
      return expression;

    String[] inner = names;
    String innerExpression = null;
    if (document.size() == 1) {
      final Map.Entry<String, Object> entry = document.entrySet().iterator().next();
      if ("$literal".equals(entry.getKey()))
        return document;
      if ("$match".equals(entry.getKey())) {
        final Object converted = substitutedQuery(entry.getValue(), names, replacements);
        return same(converted, entry.getValue()) ? document : new Document("$match", converted);
      }
      if ("$lookup".equals(entry.getKey()) && entry.getValue() instanceof Document arguments && arguments.containsKey("pipeline")) {
        // the variables are evaluated where the stage is; its pipeline reads the ones the stage binds, which it replaces itself
        final Object let = arguments.get("let");
        final Object converted = substituted(let, names, replacements);
        if (same(converted, let))
          return document;
        final Document options = new Document(arguments);
        options.put("let", converted);
        return new Document(entry.getKey(), options);
      }
      if (entry.getValue() instanceof Document arguments) {
        // the expression of a nested operator that binds a name again reads its own variable
        switch (entry.getKey()) {
        case "$map" -> {
          inner = without(names, "$$" + arguments.getOrDefault("as", "this"), null);
          innerExpression = "in";
        }
        case "$filter" -> {
          inner = without(names, "$$" + arguments.getOrDefault("as", "this"), null);
          innerExpression = "cond";
        }
        case "$reduce" -> {
          inner = without(names, "$$this", "$$value");
          innerExpression = "in";
        }
        default -> {
          // any other operator binds nothing
        }
        }
        if (!same(inner, names)) {
          final Object converted = substitutedFields(arguments, names, replacements, innerExpression, inner);
          return same(converted, arguments) ? document : new Document(entry.getKey(), converted);
        }
      }
    }
    return substitutedFields(document, names, replacements, null, names);
  }

  /**
   * @param hiding      the field whose expression reads {@code hidingNames} instead of {@code names}, or {@code null}
   * @param hidingNames the names still read there: the ones bound again are null
   */
  private static Document substitutedFields(final Document document, final String[] names, final String[] replacements,
      final String hiding, final String[] hidingNames) {
    Document result = null;
    for (final Map.Entry<String, Object> entry : document.entrySet()) {
      final Object value = entry.getValue();
      final Object converted = substituted(value, entry.getKey().equals(hiding) ? hidingNames : names, replacements);
      if (!same(converted, value) && result == null)
        result = copyBefore(document, entry.getKey());
      if (result != null)
        result.put(entry.getKey(), converted);
    }
    return result != null ? result : document;
  }

  /** A {@code $match} query with the reads of its {@code $expr} replaced, at the top or in a branch of its logical operators. */
  private static Object substitutedQuery(final Object value, final String[] names, final String[] replacements) {
    if (!(value instanceof Document query))
      return value;
    Document result = null;
    for (final Map.Entry<String, Object> entry : query.entrySet()) {
      final String name = entry.getKey();
      final Object operand = entry.getValue();
      Object converted = operand;
      if ("$expr".equals(name))
        converted = substituted(operand, names, replacements);
      else if (("$and".equals(name) || "$or".equals(name) || "$nor".equals(name)) && operand instanceof List<?> branches) {
        List<Object> queries = null;
        for (int i = 0; i < branches.size(); i++) {
          final Object branch = branches.get(i);
          final Object convertedBranch = substitutedQuery(branch, names, replacements);
          if (!same(convertedBranch, branch) && queries == null)
            queries = new ArrayList<>(branches.subList(0, i));
          if (queries != null)
            queries.add(convertedBranch);
        }
        if (queries != null)
          converted = queries;
      }
      if (!same(converted, operand) && result == null)
        result = copyBefore(query, name);
      if (result != null)
        result.put(name, converted);
    }
    return result != null ? result : query;
  }

  /** The names without the ones bound again: the same array when none of them is. */
  private static String[] without(final String[] names, final String first, final String second) {
    String[] result = names;
    for (int i = 0; i < names.length; i++)
      if (names[i] != null && (names[i].equals(first) || names[i].equals(second))) {
        if (same(result, names))
          result = names.clone();
        result[i] = null;
      }
    return result;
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
