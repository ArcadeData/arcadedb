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
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What {@link MongoArrayLiterals} does to a pipeline before the library runs it (issue #15556), on the pipeline itself: the answers of
 * the server are in {@link Issue15556MongoArrayLiteralTest}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MongoArrayLiteralsTest {

  @Test
  void aPipelineWithNothingToEvaluateIsTheSameInstance() {
    final List<Document> pipeline = List.of(new Document("$match", new Document("a", new Document("$in", List.of("$x", "y")))),
        new Document("$project", new Document("w", List.of("$t", 1)).append("c", List.of(1, List.of("x")))),
        new Document("$addFields", new Document("c", List.of(1, "x")).append("l", new Document("$literal", List.of("$t")))),
        new Document("$sort", new Document("a", 1)));

    assertThat(MongoArrayLiterals.evaluated(pipeline)).isSameAs(pipeline);
  }

  @Test
  void aStageThatChangesIsACopyAndTheOthersAreTheSameInstances() {
    final Document match = new Document("$match", new Document("a", 1));
    final Document addFields = new Document("$addFields", new Document("w", List.of("$t")));
    final List<Document> pipeline = List.of(match, addFields);

    final List<Document> evaluated = MongoArrayLiterals.evaluated(pipeline);

    assertThat(evaluated.get(0)).isSameAs(match);
    assertThat(evaluated.get(1)).isEqualTo(new Document("$addFields", new Document("w", literal("$t"))));
    // the request is left as it is
    assertThat(addFields.get("$addFields")).isEqualTo(new Document("w", List.of("$t")));
  }

  @Test
  void theDirectListOfAProjectStaysAListAndItsLiteralsAreEvaluated() {
    final List<Document> pipeline = List.of(new Document("$project", new Document("w", List.of(List.of("$t"), "$s"))));

    assertThat(MongoArrayLiterals.evaluated(pipeline)).containsExactly(
        new Document("$project", new Document("w", List.of(literal("$t"), "$s"))));
  }

  @Test
  void theInputListOfAMapStaysAListWithItsMissingElementsNull() {
    final List<Document> pipeline = List.of(new Document("$project",
        new Document("m", new Document("$map", new Document("input", List.of("$t", 2)).append("in", List.of("$$this"))))));

    assertThat(MongoArrayLiterals.evaluated(pipeline)).containsExactly(new Document("$project", new Document("m",
        new Document("$map", new Document("input", List.of(orNull("$t"), 2)).append("in", literal("$$this"))))));
  }

  @Test
  void onlyTheExprOfAMatchIsAnExpression() {
    final Document query = new Document("$or",
        List.of(new Document("a", List.of("$t")), new Document("$expr", new Document("$in", List.of(3, List.of("$t"))))));

    assertThat(MongoArrayLiterals.evaluated(List.of(new Document("$match", query)))).containsExactly(new Document("$match",
        new Document("$or",
            List.of(new Document("a", List.of("$t")), new Document("$expr", new Document("$in", List.of(3, literal("$t"))))))));
    // the operand of $expr is one expression: a list there is an array literal
    assertThat(MongoArrayLiterals.evaluated(List.of(new Document("$match", new Document("$expr", List.of("$t")))))).containsExactly(
        new Document("$match", new Document("$expr", literal("$t"))));
  }

  @Test
  void theOneListOfASumStaysAList() {
    // the library evaluates the elements of {$sum: [[...]]} itself: a literal there would evaluate them twice
    final List<Document> pipeline = List.of(new Document("$project", new Document("n", new Document("$sum", List.of(List.of("$a", "$b"))))));

    assertThat(MongoArrayLiterals.evaluated(pipeline)).isSameAs(pipeline);
    assertThat(MongoArrayLiterals.evaluated(
        List.of(new Document("$project", new Document("n", new Document("$sum", List.of(List.of("$a", List.of("$b"))))))))).containsExactly(
        new Document("$project", new Document("n", new Document("$sum", List.of(List.of("$a", literal("$b")))))));
  }

  @Test
  void theListsOfOneListOfASumStayLists() {
    // the library unwraps a list of one list again and again, and evaluates the elements of the innermost one itself
    final List<Document> pipeline = List.of(
        new Document("$project", new Document("n", new Document("$sum", List.of(List.of(List.of("$a")))))),
        new Document("$project", new Document("n", new Document("$sum", List.of(List.of(List.of("$a", 1)))))));

    assertThat(MongoArrayLiterals.evaluated(pipeline)).isSameAs(pipeline);
    assertThat(MongoArrayLiterals.evaluated(
        List.of(new Document("$project", new Document("n", new Document("$sum", List.of(List.of(List.of("$a", List.of("$b")))))))))).containsExactly(
        new Document("$project", new Document("n", new Document("$sum", List.of(List.of(List.of("$a", literal("$b"))))))));
  }

  @Test
  void theSubPipelinesAndTheVariablesOfALookupAreEvaluated() {
    final Document addFields = new Document("$addFields", new Document("w", List.of("$t")));
    final Document evaluatedAddFields = new Document("$addFields", new Document("w", literal("$t")));
    final List<Document> pipeline = List.of(new Document("$facet", new Document("f", List.of(addFields))), new Document("$lookup",
        new Document("from", "other").append("let", new Document("v", List.of("$t"))).append("pipeline", List.of(addFields))
            .append("as", "j")));

    assertThat(MongoArrayLiterals.evaluated(pipeline)).containsExactly(
        new Document("$facet", new Document("f", List.of(evaluatedAddFields))), new Document("$lookup",
            new Document("from", "other").append("let", new Document("v", literal("$t"))).append("pipeline", List.of(evaluatedAddFields))
                .append("as", "j")));
  }

  @Test
  void theArgumentsOfAnOperatorTheLibraryHasNotAreLeftAsTheyAre() {
    // the branches of a $switch are a list of branches and no array literal: the library refuses the operator as it is
    final List<Document> pipeline = List.of(new Document("$project", new Document("s",
        new Document("$switch", new Document("branches", List.of(new Document("case", true).append("then", List.of("$t"))))
            .append("default", List.of("$t")))).append("l",
        new Document("$let", new Document("vars", new Document("v", List.of("$t"))).append("in", List.of("$$v")))).append("z",
        new Document("$zip", new Document("inputs", List.of("$a", List.of("$t")))))), new Document("$unionWith", "other"));

    assertThat(MongoArrayLiterals.evaluated(pipeline)).isSameAs(pipeline);
  }

  @Test
  void theOperandOfAnAccumulatorIsAnExpression() {
    final List<Document> pipeline = List.of(new Document("$group",
            new Document("_id", List.of("$s")).append("p", new Document("$push", new Document("$concatArrays", List.of(List.of("$s")))))
                .append("n", new Document("$sum", 1))),
        new Document("$bucket", new Document("groupBy", "$a").append("boundaries", List.of(1, 4))
            .append("output", new Document("p", new Document("$addToSet", new Document("$concatArrays", List.of(List.of("$s"))))))));

    assertThat(MongoArrayLiterals.evaluated(pipeline)).containsExactly(new Document("$group",
            new Document("_id", literal("$s")).append("p", new Document("$push", new Document("$concatArrays", List.of(literal("$s")))))
                .append("n", new Document("$sum", 1))),
        new Document("$bucket", new Document("groupBy", "$a").append("boundaries", List.of(1, 4))
            .append("output", new Document("p", new Document("$addToSet", new Document("$concatArrays", List.of(literal("$s"))))))));
  }

  /** The {@code $map} a one-element literal becomes. */
  private static Document literal(final Object element) {
    return new Document("$map", new Document("input", List.of(new Document("v", element))).append("as", "arcadedb-element")
        .append("in", orNull("$$arcadedb-element.v")));
  }

  private static Document orNull(final Object expression) {
    return new Document("$ifNull", Arrays.asList(expression, null));
  }
}
