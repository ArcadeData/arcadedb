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
import de.bwaldvogel.mongo.exception.MongoServerError;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link MongoArrayIteration}: the {@code $map}, {@code $filter} and {@code $reduce} it rewrites read each element and the
 * accumulator as values (issue #15635), and answer what the library's own operators answer over data that holds nothing the
 * library evaluates a second time.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MongoArrayIterationTest {
  private static final String THIS = "$$this";

  @Test
  void aStringOfTheDataThatReadsAsAPathIsAnElementAndNotThePath() {
    final Document data = new Document("arr", list("$t", "$5 off", "plain")).append("t", 9);

    assertThat(evaluate(map("$arr", THIS), data)).isEqualTo(list("$t", "$5 off", "plain"));
    assertThat(evaluate(filter("$arr", true), data)).isEqualTo(list("$t", "$5 off", "plain"));
    assertThat(evaluate(filter("$arr", op("$ne", THIS, "plain")), data)).isEqualTo(list("$t", "$5 off"));
    assertThat(evaluate(reduce("$arr", "", op("$concat", "$$value", THIS)), data)).isEqualTo("$t$5 offplain");
    // the library read the element as the value of t
    assertThat(Expression.evaluateDocument(map("$arr", THIS), new Document("arr", list("$t")).append("t", 9))).isEqualTo(list(9));
  }

  @Test
  void aStringOfTheDataThatReadsAsAVariableIsAnElementAndNoUndefinedVariable() {
    final Document data = new Document("arr", list("$$foo", "$$ROOT"));

    assertThat(evaluate(map("$arr", THIS), data)).isEqualTo(list("$$foo", "$$ROOT"));
    assertThat(evaluate(filter("$arr", op("$eq", THIS, literal("$$foo"))), data)).isEqualTo(list("$$foo"));
    assertThat(evaluate(reduce("$arr", "", op("$concat", "$$value", THIS)), data)).isEqualTo("$$foo$$ROOT");
    assertThatThrownBy(() -> Expression.evaluateDocument(map("$arr", THIS), data)).isInstanceOfSatisfying(MongoServerError.class,
        e -> assertThat(e.getCode()).isEqualTo(17276));
  }

  @Test
  void aDocumentOfTheDataIsAnElementAndNoExpression() {
    final Document operator = new Document("$add", list(1, 2));
    final Document nested = new Document("a", "$t").append("b", new Document("c", list("$t")));
    final Document data = new Document("arr", list(operator, nested)).append("t", 9);

    assertThat(evaluate(map("$arr", THIS), data)).isEqualTo(list(operator, nested));
    assertThat(evaluate(filter("$arr", true), data)).isEqualTo(list(operator, nested));
    assertThat(((List<?>) evaluate(map("$arr", "$$this.a"), data)).get(1)).isEqualTo("$t");
    assertThat(evaluate(reduce("$arr", list(), op("$concatArrays", "$$value", op("$slice", "$arr", 1))), data)).isEqualTo(
        list(operator, operator));
    // the library evaluated the elements: the sum, and the value of t
    assertThat(Expression.evaluateDocument(map("$arr", THIS), data)).isEqualTo(
        list(3, new Document("a", 9).append("b", new Document("c", list("$t")))));
  }

  @Test
  void theAccumulatorOfAReduceIsAValue() {
    final Document data = new Document("arr", list(1, 2)).append("s", "$t").append("t", 9);

    // the accumulator is '$t' from the initial value on: the library read it as the value of t on the first step
    assertThat(evaluate(reduce("$arr", "$s", "$$value"), data)).isEqualTo("$t");
    assertThat(Expression.evaluateDocument(reduce("$arr", "$s", "$$value"), data)).isEqualTo(9);
    assertThat(evaluate(reduce(op("$slice", "$arr", 1), new Document("k", "$s"), "$$value.k"), data)).isEqualTo("$t");
    assertThat(evaluate(reduce(list(), "$s", "$$value"), data)).isEqualTo("$t");
  }

  @Test
  void theElementsOfAnArrayLiteralAreEvaluatedOnce() {
    final Document data = new Document("s", "$t").append("t", 9).append("n", 4);

    assertThat(evaluate(map(list("$s", "$n", "$missing", 1), THIS), data)).isEqualTo(list("$t", 4, null, 1));
    assertThat(evaluate(filter(list("$s", "$n", 1), op("$ne", THIS, 1)), data)).isEqualTo(list("$t", 4));
    assertThat(evaluate(reduce(list("$s", "$s"), "", op("$concat", "$$value", THIS)), data)).isEqualTo("$t$t");
    assertThat(evaluate(map(list(op("$add", "$n", 1), new Document("k", "$s")), THIS), data)).isEqualTo(list(5, new Document("k", "$t")));
  }

  @Test
  void dataThatHoldsNothingToEvaluateIsAnsweredAsTheLibraryAnswersIt() {
    final Document data = new Document("arr", list(3, 1, 2)).append("base", 10).append("empty", list()).append("none", null)//
        .append("items", list(new Document("p", 5).append("q", list(1, 2)), new Document("p", 7).append("q", list(3))))//
        .append("words", list("a", "b", "c"));

    final List<Object> expressions = new ArrayList<>();
    expressions.add(map("$arr", op("$add", THIS, "$base")));
    expressions.add(map("$arr", "x", op("$multiply", "$$x", 2)));
    expressions.add(map("$items", "$$this.p"));
    expressions.add(map("$items", "i", new Document("p", "$$i.p").append("n", op("$size", "$$i.q"))));
    expressions.add(map("$items", "i", map("$$i.q", "j", op("$add", "$$j", "$$i.p"))));
    expressions.add(map("$items", "i", filter("$$i.q", "j", op("$gt", "$$j", 1))));
    expressions.add(map("$items", "i", op("$literal", "$$i")));
    expressions.add(map(op("$concatArrays", "$arr", "$arr"), THIS));
    expressions.add(map(list(1, 2, 3), op("$add", THIS, 1)));
    expressions.add(map("$empty", THIS));
    expressions.add(map("$none", THIS));
    expressions.add(map("$missing", THIS));
    expressions.add(filter("$arr", op("$gte", THIS, 2)));
    expressions.add(filter("$items", "i", op("$gt", "$$i.p", 5)));
    expressions.add(filter("$arr", "x", op("$lt", "$$x", "$base")));
    expressions.add(filter("$empty", true));
    expressions.add(filter("$none", true));
    expressions.add(filter("$arr", null));
    expressions.add(filter(filter("$arr", op("$gt", THIS, 1)), op("$lt", THIS, 3)));
    expressions.add(op("$size", filter("$arr", op("$gt", THIS, 1))));
    expressions.add(reduce("$arr", 0, op("$add", "$$value", THIS)));
    expressions.add(reduce("$words", "", op("$concat", "$$value", THIS)));
    expressions.add(reduce("$items", 0, op("$add", "$$value", "$$this.p")));
    expressions.add(reduce("$arr", new Document("sum", 0), new Document("sum", op("$add", "$$value.sum", THIS))));
    expressions.add(reduce("$empty", 7, op("$add", "$$value", THIS)));
    expressions.add(reduce("$none", 7, op("$add", "$$value", THIS)));
    expressions.add(reduce("$arr", "$base", op("$add", "$$value", THIS)));
    expressions.add(reduce("$items", list(), op("$concatArrays", "$$value", map("$$this.q", "j", op("$multiply", "$$j", 2)))));
    expressions.add(op("$cond", op("$gt", op("$size", "$arr"), 2), map("$arr", THIS), list()));

    for (final Object expression : expressions) {
      final Object rewritten = MongoArrayIteration.safeExpression(expression);
      assertThat(rewritten).as("%s is rewritten", expression).isNotSameAs(expression);
      assertThat(Expression.evaluateDocument(rewritten, data)).as("%s", expression).isEqualTo(Expression.evaluateDocument(expression, data));
    }
  }

  @Test
  void theRootDocumentReadInAnIterationHoldsNoVariable() {
    final Document data = new Document("arr", list(1, 2)).append("base", 10);

    assertThat(evaluate(map("$arr", "$$ROOT"), data)).isEqualTo(list(data, data));
    assertThat(evaluate(map("$arr", "x", map("$arr", "y", op("$add", "$$x", "$$y", "$$ROOT.base"))), data)).isEqualTo(
        list(list(12, 13), list(13, 14)));
    assertThat(evaluate(filter("$arr", op("$eq", "$$ROOT", literal(data))), data)).isEqualTo(list(1, 2));
    assertThat(evaluate(reduce("$arr", list(), op("$concatArrays", "$$value", op("$slice", "$$ROOT.arr", 1))), data)).isEqualTo(list(1, 1));
    // the library answered the root with the variable of the iteration in it
    assertThat(((List<?>) Expression.evaluateDocument(map("$arr", "$$ROOT"), data)).getFirst()).isNotEqualTo(data);
  }

  @Test
  void anInputThatIsNoArrayIsRefusedAsTheLibraryRefusesIt() {
    final Document data = new Document("n", 5).append("s", "text");

    assertCode(map("$n", THIS), data, 16883, "input to $map must be an array not int");
    assertCode(filter("$s", true), data, 28651, "input to $filter must be an array not string");
    assertCode(reduce("$n", 0, THIS), data, 40080, "input to $reduce must be an array not int");
  }

  @Test
  void anOperatorTheLibraryRefusesIsLeftToIt() {
    final Document data = new Document("arr", list(1));

    final Document noIn = new Document("$map", new Document("input", "$arr"));
    final Document unknown = new Document("$filter", new Document("input", "$arr").append("cond", true).append("limit", 1));
    final Document noInitial = new Document("$reduce", new Document("input", "$arr").append("in", THIS));
    final Document emptyName = new Document("$map", new Document("input", "$arr").append("as", "").append("in", 1));
    final Document notNamed = new Document("$map", list(1, 2));
    final Document rootName = new Document("$map", new Document("input", "$arr").append("as", "ROOT").append("in", 1));
    for (final Document refused : list(noIn, unknown, noInitial, emptyName, notNamed, rootName))
      assertThat(MongoArrayIteration.safeExpression(refused)).isSameAs(refused);

    assertCode(noIn, data, 16882, "Missing 'in' parameter to $map");
    assertCode(unknown, data, 28647, "Unrecognized parameter to $filter: limit");
    assertCode(noInitial, data, 40079, "Missing 'initialValue' parameter to $reduce");
    assertCode(emptyName, data, 16866, "empty variable names are not allowed");
  }

  @Test
  void aLiteralAndAQueryAreNotExpressions() {
    final Document literal = new Document("f", literal(map("$arr", THIS)));
    assertThat(MongoArrayIteration.safeExpression(literal)).isSameAs(literal);

    // the operand of $literal that an expression of the operator holds is not read as the variable
    final Document data = new Document("arr", list(1));
    assertThat(evaluate(map("$arr", literal(THIS)), data)).isEqualTo(list(THIS));

    final Document query = new Document("$match", new Document("a", new Document("$eq", map("$arr", THIS))));
    final Document expr = new Document("$match",
        new Document("$or", list(new Document("$expr", op("$gt", op("$size", filter("$arr", true)), 0)), new Document("b", 1))));
    final List<Document> pipeline = list(query, new Document("$limit", 1), expr);
    final List<Document> rewritten = MongoArrayIteration.safe(pipeline);

    assertThat(rewritten.get(0)).isSameAs(query);
    assertThat(rewritten.get(1)).isSameAs(pipeline.get(1));
    assertThat(rewritten.get(2)).isNotEqualTo(expr);
    // the pipeline of the request is left as it is
    assertThat(pipeline.get(2)).isSameAs(expr);
    assertThat(expr.toString()).doesNotContain("arcadedb-");
  }

  @Test
  void aPipelineThatIteratesNoArrayIsTheSameInstance() {
    final List<Document> pipeline = list(new Document("$match", new Document("a", 1)),
        new Document("$project", new Document("f", op("$add", "$a", 1)).append("g", list("$a", 1))),
        new Document("$group", new Document("_id", "$f").append("n", new Document("$sum", 1))));

    assertThat(MongoArrayIteration.safe(pipeline)).isSameAs(pipeline);
  }

  @Test
  void theOperatorsOfASubPipelineAndOfEveryStageAreRewritten() {
    final Document lookup = new Document("$lookup",
        new Document("from", "other").append("pipeline", list(new Document("$project", new Document("m", map("$arr", THIS))))).append("as", "o"));
    final Document facet = new Document("$facet", new Document("a", list(new Document("$addFields", new Document("m", filter("$arr", true))))));
    final Document group = new Document("$group", new Document("_id", null).append("p", new Document("$push", reduce("$arr", 0, THIS))));

    for (final Document stage : list(lookup, facet, group))
      assertThat(MongoArrayIteration.safe(list(stage)).getFirst().toString()).as("%s", stage).contains("arcadedb-h0");
  }

  private static Object evaluate(final Object expression, final Document data) {
    return Expression.evaluateDocument(MongoArrayIteration.safeExpression(expression), data);
  }

  private static void assertCode(final Object expression, final Document data, final int code, final String message) {
    for (final Object candidate : list(expression, MongoArrayIteration.safeExpression(expression)))
      assertThatThrownBy(() -> Expression.evaluateDocument(candidate, data)).isInstanceOfSatisfying(MongoServerError.class, e -> {
        assertThat(e.getCode()).isEqualTo(code);
        assertThat(e.getMessageWithoutErrorCode()).isEqualTo(message);
      });
  }

  private static Document map(final Object input, final Object in) {
    return new Document("$map", new Document("input", input).append("in", in));
  }

  private static Document map(final Object input, final String as, final Object in) {
    return new Document("$map", new Document("input", input).append("as", as).append("in", in));
  }

  private static Document filter(final Object input, final Object cond) {
    return new Document("$filter", new Document("input", input).append("cond", cond));
  }

  private static Document filter(final Object input, final String as, final Object cond) {
    return new Document("$filter", new Document("input", input).append("as", as).append("cond", cond));
  }

  private static Document reduce(final Object input, final Object initialValue, final Object in) {
    return new Document("$reduce", new Document("input", input).append("initialValue", initialValue).append("in", in));
  }

  private static Document op(final String name, final Object... arguments) {
    return new Document(name, arguments.length == 1 ? arguments[0] : Arrays.asList(arguments));
  }

  private static Document literal(final Object value) {
    return new Document("$literal", value);
  }

  @SafeVarargs
  private static <T> List<T> list(final T... items) {
    return new ArrayList<>(Arrays.asList(items));
  }
}
