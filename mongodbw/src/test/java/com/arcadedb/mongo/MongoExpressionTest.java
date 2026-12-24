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
import de.bwaldvogel.mongo.exception.MongoServerError;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link MongoExpression} evaluates an expression once (issue #15687), where the library's entry evaluates the fields of a document it
 * computed a second time, and {@link MongoArrayIteration#readingThroughAPath} makes the pipeline of a {@code $lookup} read its
 * variables as the values they were bound to.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MongoExpressionTest {
  private static final Document DATA = new Document("_id", 1).append("docs", list(new Document("k", "$t").append("n", 1)))
      .append("s", "$t").append("foo", new Document("v", "$$foo").append("op", new Document("$add", list(1, 2)))).append("t", 9);

  @Test
  void aDocumentTheExpressionComputesIsAValue() {
    final Document first = new Document("$arrayElemAt", list("$docs", 0));

    assertThat(evaluate(first)).isEqualTo(new Document("k", "$t").append("n", 1));
    assertThat(evaluate("$foo")).isEqualTo(new Document("v", "$$foo").append("op", new Document("$add", list(1, 2))));
    assertThat(evaluate("$$ROOT.foo.v")).isEqualTo("$$foo");
    // the library read the string of the data as the path, and the one that reads as a variable as an undefined one
    assertThat(Expression.evaluateDocument(first, DATA)).isEqualTo(new Document("k", 9).append("n", 1));
    assertThatThrownBy(() -> Expression.evaluateDocument("$foo", DATA)).isInstanceOfSatisfying(MongoServerError.class,
        e -> assertThat(e.getCode()).isEqualTo(17276));
  }

  @Test
  void aDocumentWrittenInTheStageHoldsAnExpressionPerField() {
    final Document written = new Document("first", new Document("$arrayElemAt", list("$docs", 0))).append("plain", "x").append("none", "$nope")
        .append("deep", new Document("s", "$s").append("none", "$nope").append("sum", new Document("$add", list("$t", 1))));

    assertThat(evaluate(written)).isEqualTo(new Document("first", new Document("k", "$t").append("n", 1)).append("plain", "x")
        .append("deep", new Document("s", "$t").append("sum", 10)));
    assertThat(evaluate(new Document())).isEqualTo(new Document());
  }

  @Test
  void aValueThatIsNoExpressionIsItself() {
    assertThat(evaluate("plain")).isEqualTo("plain");
    assertThat(evaluate(5)).isEqualTo(5);
    assertThat(evaluate(null)).isNull();
    assertThat(evaluate(list("$t", 1))).isEqualTo(list("$t", 1));
    assertThat(evaluate(new Document("$literal", "$t"))).isEqualTo("$t");
    assertThat(evaluate("$$KEEP")).isEqualTo("$$KEEP");
  }

  @Test
  void aMissingValueIsTheMissingOfTheLibrary() {
    assertThat(evaluate("$nope")).isInstanceOf(Missing.class);
    assertThat(evaluate("$foo.nope")).isInstanceOf(Missing.class);
    assertThat(evaluate(new Document("$arrayElemAt", list("$docs", 7)))).isInstanceOf(Missing.class);
  }

  @Test
  void aDocumentWrittenAmongTheArgumentsOfAnOperatorHoldsNoMissingField() {
    final Document written = new Document("a", "$nope").append("s", "$s").append("deep", new Document("b", "$nope").append("t", "$t"));

    assertThat(evaluate(new Document("$cond", list(true, written, new Document())))).isEqualTo(
        new Document("s", "$t").append("deep", new Document("t", 9)));
    assertThat(evaluate(new Document("$cond", list(false, 1, new Document("a", "$nope"))))).isEqualTo(new Document());
    assertThat(evaluate(new Document("$mergeObjects", list(written, new Document("$arrayElemAt", list("$docs", 0)))))).isEqualTo(
        new Document("s", "$t").append("deep", new Document("t", 9)).append("k", "$t").append("n", 1));
    // a value of the data is answered as it is: the same instance, only read
    assertThat(evaluate(new Document("$cond", list(true, "$foo", new Document())))).isSameAs(DATA.get("foo"));
  }

  @Test
  void theRootIsTheDocumentOfTheStage() {
    assertThat(evaluate("$$ROOT")).isEqualTo(DATA);
    assertThat(evaluate(new Document("$mergeObjects", list("$$ROOT", new Document("extra", "$$ROOT.t"))))).isEqualTo(
        DATA.clone().append("extra", 9));
    // the operators the iteration rewrites bind the root next to their input: it is still the document of the stage
    final Object map = MongoArrayIteration.safeExpression(
        new Document("$map", new Document("input", list(1, 2)).append("in", new Document("$add", list("$$this", "$$ROOT.t")))));
    assertThat(evaluate(map)).isEqualTo(list(10, 11));
  }

  @Test
  void theErrorsAreTheOnesOfTheLibrary() {
    for (final Object expression : list("$$nope", new Document("$nope", 1), new Document("$add", 1).append("$subtract", 2),
        new Document("$divide", list("$t", 0)))) {
      final MongoServerError expected = catchError(() -> Expression.evaluateDocument(expression, DATA));
      assertThatThrownBy(() -> evaluate(expression)).as("%s", expression).isInstanceOfSatisfying(MongoServerError.class, e -> {
        assertThat(e.getCode()).isEqualTo(expected.getCode());
        assertThat(e.getMessageWithoutErrorCode()).isEqualTo(expected.getMessageWithoutErrorCode());
      });
    }
  }

  /** A matcher takes the answer of an {@code $expr} for a boolean: as one, the library has no document to evaluate again. */
  @Test
  void theExpressionOfAMatchIsTheBooleanItIsTakenFor() {
    final Document match = new Document("$match", new Document("a", "$foo").append("$expr", "$foo"));

    final Document rewritten = MongoArrayIteration.safe(list(match)).getFirst();

    assertThat(rewritten).isEqualTo(new Document("$match",
        new Document("a", "$foo").append("$expr", new Document("$eq", list(new Document("$toBool", list("$foo")), true)))));
    assertThat(match.get("$match")).isEqualTo(new Document("a", "$foo").append("$expr", "$foo"));
    assertThatThrownBy(() -> Expression.evaluateDocument("$foo", DATA)).isInstanceOf(MongoServerError.class);
    for (final Object expression : list("$foo", "$docs", "$s", "$t", "$nope", "$_id", 0, 1.5, "", true, false, list(), list(0),
        new Document("$gt", list("$t", 9)), new Document("$gt", list("$t", 8)), new Document("$arrayElemAt", list("$docs", 0)))) {
      final Document query = (Document) MongoArrayIteration.safe(list(new Document("$match", new Document("$expr", expression)))).getFirst()
          .get("$match");
      assertThat(Expression.evaluateDocument(query.get("$expr"), DATA)).as("%s", expression).isEqualTo(Utils.isTrue(evaluate(expression)));
    }
    final List<Object> none = new ArrayList<>();
    none.add(null);
    assertThat(Expression.evaluateDocument(new Document("$eq", list(new Document("$toBool", none), true)), DATA)).isEqualTo(false);
  }

  @Test
  void thePipelineOfALookupReadsItsVariablesThroughAPath() {
    final String bound = "$$" + MongoArrayIteration.lookupVariable("v");
    final Document nested = new Document("$lookup", new Document("from", "x").append("let", new Document("v", "$$v").append("w", "$$v.a"))
        .append("pipeline", list(new Document("$project", new Document("got", "$$v")))).append("as", "o"));
    final List<Document> pipeline = list(//
        new Document("$match", new Document("k", "$$v").append("$expr", new Document("$eq", list("$k", "$$v")))
            .append("$or", list(new Document("j", "$$v"), new Document("$expr", "$$v.a")))),//
        new Document("$project", new Document("got", "$$v").append("path", "$$v.a.b").append("other", "$$value").append("text", "$$v x")
            .append("literal", new Document("$literal", "$$v"))
            .append("hidden", new Document("$map", new Document("input", "$$v").append("as", "v").append("in", "$$v")))),//
        nested, new Document("$facet", new Document("f", list(new Document("$group", new Document("_id", "$$v"))))));

    final List<Document> read = MongoArrayIteration.readingThroughAPath(pipeline, List.of("v"));

    assertThat(read).containsExactly(//
        new Document("$match", new Document("k", "$$v").append("$expr", new Document("$eq", list("$k", bound + ".v")))
            .append("$or", list(new Document("j", "$$v"), new Document("$expr", bound + ".v.a")))),//
        new Document("$project", new Document("got", bound + ".v").append("path", bound + ".v.a.b").append("other", "$$value")
            .append("text", "$$v x").append("literal", new Document("$literal", "$$v"))
            .append("hidden", new Document("$map", new Document("input", bound + ".v").append("as", "v").append("in", "$$v")))),//
        new Document("$lookup", new Document("from", "x").append("let", new Document("v", bound + ".v").append("w", bound + ".v.a"))
            .append("pipeline", list(new Document("$project", new Document("got", "$$v")))).append("as", "o")),//
        new Document("$facet", new Document("f", list(new Document("$group", new Document("_id", bound + ".v"))))));
    // the pipeline of the request is not modified, and one that reads no variable is the same list
    assertThat(pipeline.get(1).toString()).doesNotContain("arcadedb-");
    assertThat(MongoArrayIteration.readingThroughAPath(pipeline, List.of("w"))).isSameAs(pipeline);
    assertThat(MongoArrayIteration.readingThroughAPath(pipeline, List.of())).isSameAs(pipeline);
  }

  private static Object evaluate(final Object expression) {
    return MongoExpression.of(expression).evaluate(DATA);
  }

  private static MongoServerError catchError(final Runnable action) {
    try {
      action.run();
    } catch (final MongoServerError e) {
      return e;
    }
    throw new AssertionError("no error");
  }

  @SafeVarargs
  private static <T> List<T> list(final T... items) {
    return new ArrayList<>(Arrays.asList(items));
  }
}
