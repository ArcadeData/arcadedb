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

import com.arcadedb.GlobalConfiguration;
import com.mongodb.MongoClient;
import com.mongodb.MongoClientOptions;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoCollection;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * An array literal of an aggregation expression is evaluated element by element wherever it stands (issue #15556): the bundled library
 * evaluated only the one that is the direct value of a {@code $project} field, and answered every other one as the text of its
 * expressions ({@code {$addFields: {w: ['$t']}}} answered {@code w: ['$t']}). Each expectation is what mongod answers: an element is
 * evaluated once, and a missing one is a null.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15556MongoArrayLiteralTest extends BaseMongoServerTest {
  private MongoClient               client;
  private MongoCollection<Document> collection;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("MongoDB:com.arcadedb.mongo.MongoDBProtocolPlugin");
  }

  @BeforeEach
  @Override
  public void beginTest() {
    super.beginTest();
    getDatabase(0);
    client = new MongoClient(new ServerAddress("localhost", getServerMongoPort()),
        MongoCredential.createPlainCredential("root", getDatabaseName(), DEFAULT_PASSWORD_FOR_TESTS.toCharArray()),
        MongoClientOptions.builder().serverSelectionTimeout(5000).build());
    collection = client.getDatabase(getDatabaseName()).getCollection("docs");
    // the field t is present, missing and null
    collection.insertMany(
        List.of(Document.parse("{_id: 1, t: 3, s: 'a'}"), Document.parse("{_id: 2, s: 'b'}"), Document.parse("{_id: 3, t: null}")));
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    if (client != null)
      client.close();
    super.endTest();
  }

  @Test
  void anArrayLiteralOfAddFieldsIsEvaluated() {
    assertThat(run("{$addFields: {w: ['$t']}}")).containsExactly(Document.parse("{_id: 1, t: 3, s: 'a', w: [3]}"),
        Document.parse("{_id: 2, s: 'b', w: [null]}"), Document.parse("{_id: 3, t: null, w: [null]}"));
  }

  @Test
  void anArrayLiteralInAnEmbeddedDocumentOfProjectIsEvaluated() {
    assertThat(run("{$project: {v: {x: ['$s']}}}")).containsExactly(Document.parse("{_id: 1, v: {x: ['a']}}"),
        Document.parse("{_id: 2, v: {x: ['b']}}"), Document.parse("{_id: 3, v: {x: [null]}}"));
  }

  @Test
  void anArrayLiteralInAnEmbeddedDocumentOfAddFieldsIsEvaluated() {
    assertThat(run("{$addFields: {v: {x: ['$s', 1]}}}", "{$project: {_id: 0, v: 1}}")).containsExactly(
        Document.parse("{v: {x: ['a', 1]}}"), Document.parse("{v: {x: ['b', 1]}}"), Document.parse("{v: {x: [null, 1]}}"));
  }

  @Test
  void anArrayLiteralInAnArrayLiteralIsEvaluated() {
    assertThat(run("{$addFields: {w: [['$t'], '$s']}}", "{$project: {_id: 0, w: 1}}")).containsExactly(
        Document.parse("{w: [[3], 'a']}"), Document.parse("{w: [[null], 'b']}"), Document.parse("{w: [[null], null]}"));
    // the direct literal of a $project, which the library evaluates itself, evaluates the literals it holds as well
    assertThat(run("{$project: {_id: 0, w: [['$t'], 1]}}")).containsExactly(Document.parse("{w: [[3], 1]}"),
        Document.parse("{w: [[null], 1]}"), Document.parse("{w: [[null], 1]}"));
  }

  @Test
  void anArrayLiteralThatIsTheArgumentOfAnOperatorIsEvaluated() {
    assertThat(run("{$project: {_id: 0, c: {$concatArrays: [['$t'], [1]]}}}")).containsExactly(Document.parse("{c: [3, 1]}"),
        Document.parse("{c: [null, 1]}"), Document.parse("{c: [null, 1]}"));
    assertThat(run("{$project: {_id: 0, i: {$in: [3, ['$t', 7]]}}}")).containsExactly(Document.parse("{i: true}"),
        Document.parse("{i: false}"), Document.parse("{i: false}"));
    assertThat(run("{$project: {_id: 0, c: {$cond: {if: {$eq: ['$s', 'a']}, then: ['$t'], else: []}}}}")).containsExactly(
        Document.parse("{c: [3]}"), Document.parse("{c: []}"), Document.parse("{c: []}"));
  }

  @Test
  void anArrayLiteralInTheExpressionOfAReduceIsEvaluated() {
    assertThat(run("{$project: {_id: 0, r: {$reduce: {input: [1, 2], initialValue: [], in: {$concatArrays: ['$$value', ['$$this']]}}}}}"))
        .containsExactly(Document.parse("{r: [1, 2]}"), Document.parse("{r: [1, 2]}"), Document.parse("{r: [1, 2]}"));
  }

  @Test
  void aMissingElementOfTheInputOfAMapIsNull() {
    assertThat(run("{$project: {_id: 0, m: {$map: {input: ['$t', '$s'], in: '$$this'}}}}")).containsExactly(
        Document.parse("{m: [3, 'a']}"), Document.parse("{m: [null, 'b']}"), Document.parse("{m: [null, null]}"));
  }

  @Test
  void anArrayLiteralOfAGroupIsEvaluated() {
    assertThat(run("{$group: {_id: ['$s'], n: {$sum: 1}}}")).containsExactlyInAnyOrder(Document.parse("{_id: ['a'], n: 1}"),
        Document.parse("{_id: ['b'], n: 1}"), Document.parse("{_id: [null], n: 1}"));
    assertThat(run("{$group: {_id: null, p: {$push: {$concatArrays: [['$s']]}}}}")).containsExactly(
        Document.parse("{_id: null, p: [['a'], ['b'], [null]]}"));
  }

  @Test
  void anArrayLiteralOfABucketAndOfAReplaceRootIsEvaluated() {
    assertThat(run("{$bucket: {groupBy: '$_id', boundaries: [1, 4], output: {p: {$push: {$concatArrays: [['$s']]}}}}}")).containsExactly(
        Document.parse("{_id: 1, p: [['a'], ['b'], [null]]}"));
    assertThat(run("{$replaceRoot: {newRoot: {w: ['$t']}}}")).containsExactly(Document.parse("{w: [3]}"), Document.parse("{w: [null]}"),
        Document.parse("{w: [null]}"));
  }

  @Test
  void anArrayLiteralOfTheVariablesOfALookupIsEvaluated() {
    assertThat(run("{$lookup: {from: 'docs', let: {k: ['$s']}, pipeline: [{$match: {$expr: {$eq: [['$s'], '$$k']}}}, {$project: {_id: 1}}],"
        + " as: 'j'}}", "{$project: {j: 1}}")).containsExactly(Document.parse("{_id: 1, j: [{_id: 1}]}"),
        Document.parse("{_id: 2, j: [{_id: 2}]}"), Document.parse("{_id: 3, j: [{_id: 3}]}"));
  }

  @Test
  void anArrayLiteralOfAnExprIsEvaluated() {
    assertThat(run("{$match: {$expr: {$in: [3, ['$t']]}}}")).containsExactly(Document.parse("{_id: 1, t: 3, s: 'a'}"));
    assertThat(run("{$match: {$or: [{$expr: {$in: ['b', ['$s']]}}, {_id: 3}]}}", "{$project: {_id: 1}}")).containsExactly(
        Document.parse("{_id: 2}"), Document.parse("{_id: 3}"));
  }

  @Test
  void anArrayLiteralOfASubPipelineIsEvaluated() {
    assertThat(run("{$facet: {f: [{$sort: {_id: 1}}, {$project: {_id: 0, w: {$concatArrays: [['$t']]}}}]}}")).containsExactly(
        Document.parse("{f: [{w: [3]}, {w: [null]}, {w: [null]}]}"));
  }

  @Test
  void anElementIsEvaluatedOnce() {
    // a string of the document that reads as a path is the value of the element, not the path it names
    collection.insertOne(Document.parse("{_id: 4, t: 9, s: '$t'}"));

    assertThat(run("{$match: {_id: 4}}", "{$addFields: {w: ['$s'], c: {$concatArrays: [['$s']]}, n: {$sum: [['$s', '$t']]}}}",
        "{$project: {_id: 0, w: 1, c: 1, n: 1}}")).containsExactly(Document.parse("{w: ['$t'], c: ['$t'], n: 9}"));
    // the library unwraps every list of one list of a $sum down to the list whose elements it evaluates: none of them is a literal
    assertThat(run("{$match: {_id: 4}}", "{$project: {_id: 0, a: {$sum: [[['$s']]]}, b: {$sum: [[['$s', 1]]]}}}")).containsExactly(
        Document.parse("{a: 0, b: 1}"));
  }

  @Test
  void theVariableOfAMapOfTheClientIsNotTheOneOfALiteral() {
    assertThat(run("{$match: {_id: 1}}", "{$project: {_id: 0, m: {$map: {input: [1], as: 'arcadedbArrayElement', in: ['$t', '$$arcadedbArrayElement']}}}}"))
        .containsExactly(Document.parse("{m: [[3, 1]]}"));
    assertThat(run("{$project: {_id: 0, n: {$sum: [['$t', 1]]}}}")).containsExactly(Document.parse("{n: 4}"), Document.parse("{n: 1}"),
        Document.parse("{n: 1}"));
  }

  @Test
  void aLiteralAndAConstantArrayAreLeftAsTheyAre() {
    assertThat(run("{$match: {_id: 1}}", "{$addFields: {l: {$literal: ['$t']}, c: [1, 'x', [2]]}}", "{$project: {_id: 0, l: 1, c: 1}}"))
        .containsExactly(Document.parse("{l: ['$t'], c: [1, 'x', [2]]}"));
  }

  @Test
  void anOperatorTheLibraryHasNotIsRefusedAsBefore() {
    // the branches of a $switch are no array literal: the expression reaches the library as the client wrote it, which refuses it
    final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class,
        () -> run("{$project: {_id: 0, w: {$switch: {branches: [{case: true, then: ['$t']}], default: []}}}}"));

    assertThat(refused).isNotNull();
    assertThat(refused.getErrorCode()).isEqualTo(168);
    assertThat(refused.getErrorMessage()).contains("$switch");
  }

  @Test
  void anIterationOverAnArrayLiteralReadsTheTextsOfTheDataAsValues() {
    // the $map a literal becomes is rewritten as the ones of the client are (issue #15635): a text of the data stays a text
    collection.insertOne(new Document("_id", 4).append("s", "$t").append("t", 9));

    assertThat(run("{$match: {_id: 4}}", "{$addFields: {w: ['$s']}}",
        "{$project: {_id: 0, m: {$map: {input: '$w', in: ['$$this', '$t']}}}}")).containsExactly(new Document("m",
        List.of(List.of("$t", 9))));
    assertThat(run("{$match: {_id: 4}}",
        "{$project: {_id: 0, f: {$filter: {input: ['$s', '$t'], cond: {$in: ['$$this', ['$s']]}}}}}")).containsExactly(
        new Document("f", List.of("$t")));
  }

  private List<Document> run(final String... stages) {
    final List<Document> pipeline = new ArrayList<>();
    pipeline.add(Document.parse("{$sort: {_id: 1}}"));
    for (final String stage : stages)
      pipeline.add(Document.parse(stage));
    return collection.aggregate(pipeline).into(new ArrayList<>());
  }
}
