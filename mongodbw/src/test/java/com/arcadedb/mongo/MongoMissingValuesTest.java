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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What {@link MongoMissingValues} does to a pipeline before the library runs it and to a document before it is answered (issue
 * #15097), on the values themselves: the answers of the server are in {@link MongoAggregateMissingValueTest}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MongoMissingValuesTest {

  @Test
  void aMissingElementOfASetIsLeftOutAndTheSetIsAnsweredAsAList() {
    final Set<Object> set = new LinkedHashSet<>(Arrays.asList(2, Missing.getInstance(), 1));

    final Document answered = MongoMissingValues.withoutMissing(new Document("u", set));

    assertThat(answered.get("u")).isInstanceOf(List.class).isEqualTo(List.of(2, 1));
  }

  @Test
  void aMissingElementOfAListIsLeftOutAtAnyDepthAndANullIsKept() {
    final Document document = new Document("a", Arrays.asList(1, Missing.getInstance(), null,
        new Document("b", Missing.getInstance()).append("c", Arrays.asList(Missing.getInstance()))));

    assertThat(MongoMissingValues.withoutMissing(document)).isEqualTo(
        new Document("a", Arrays.asList(1, null, new Document("c", List.of()))));
  }

  @Test
  void aDocumentThatHoldsNoMissingValueIsAnsweredAsItIs() {
    final Document document = new Document("a", Arrays.asList(1, null, new Document("b", 2)));

    assertThat(MongoMissingValues.withoutMissing(document)).isSameAs(document);
  }

  @Test
  void onlyAPipelineOfStagesThatComputeNothingIsNotScanned() {
    assertThat(MongoMissingValues.computesValues(List.of())).isFalse();
    assertThat(MongoMissingValues.computesValues(
        List.of(new Document("$match", new Document("a", 1)), new Document("$sort", new Document("a", 1)), new Document("$skip", 1),
            new Document("$limit", 2)))).isFalse();
    assertThat(MongoMissingValues.computesValues(List.of(new Document("$match", new Document()), new Document("$project", new Document("a", 1)))))
        .isTrue();
    // a stage of two names is no stage: it is not taken for one that computes nothing because one of its names is
    assertThat(MongoMissingValues.computesValues(List.of(new Document("$match", new Document()).append("$project", new Document("a", 1)))))
        .isTrue();
  }

  @Test
  void theElementsOfAnArrayLiteralAndTheResultOfAMapAreNullWhenMissing() {
    final List<Document> pipeline = List.of(new Document("$project",
        new Document("w", Arrays.asList("$t", 1, "text", null, new Document("$toUpper", "$s"))).append("s", 1)
            .append("m", new Document("$map", new Document("input", "$items").append("in", "$$this.a")))));

    assertThat(MongoMissingValues.nullWhereAnArrayTakesMissing(pipeline)).containsExactly(new Document("$project",
        new Document("w", Arrays.asList(orNull("$t"), 1, "text", null, orNull(new Document("$toUpper", "$s")))).append("s", 1)
            .append("m", new Document("$map", new Document("input", "$items").append("in", orNull("$$this.a"))))));
  }

  @Test
  void theSubPipelinesAreReadAsWell() {
    final Document project = new Document("$project", new Document("w", List.of("$t")));
    final Document converted = new Document("$project", new Document("w", List.of(orNull("$t"))));

    assertThat(MongoMissingValues.nullWhereAnArrayTakesMissing(List.of(new Document("$facet", new Document("f", List.of(project))),
        new Document("$lookup", new Document("from", "other").append("pipeline", List.of(project)))))).containsExactly(
        new Document("$facet", new Document("f", List.of(converted))),
        new Document("$lookup", new Document("from", "other").append("pipeline", List.of(converted))));
  }

  @Test
  void aQueryAndALiteralAreLeftAsTheyAre() {
    final Document match = new Document("$match", new Document("$project", new Document("w", List.of("$t"))));
    final Document literal = new Document("$addFields",
        new Document("l", new Document("$literal", new Document("$map", new Document("input", List.of(1)).append("in", "$t")))));

    final List<Document> converted = MongoMissingValues.nullWhereAnArrayTakesMissing(List.of(match, literal));

    assertThat(converted).containsExactly(match, literal);
    assertThat(converted.getFirst().get("$match")).isSameAs(match.get("$match"));
  }

  private static Document orNull(final Object expression) {
    final List<Object> operands = new ArrayList<>(2);
    operands.add(expression);
    operands.add(null);
    return new Document("$ifNull", operands);
  }
}
