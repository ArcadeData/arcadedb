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

/**
 * An aggregation expression over a field a document has not answered the library's {@code Missing} inside an array, which the reply
 * could not encode: the server logged "Unexpected missing value" and closed the connection ({@code {$project: {w: ['$t']}}}).
 * MongoDB 7.0 answers a null for that element. Every expectation is the answer of mongod 7.0.14.
 */
class MongoAggregateMissingValueTest extends BaseMongoServerTest {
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
    collection.insertMany(List.of(Document.parse("{_id: 1, t: 3, s: 'a'}"), Document.parse("{_id: 2, s: 'b'}"), Document.parse("{_id: 3, t: null}")));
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
  void aMissingFieldInAnArrayLiteralIsNull() {
    assertThat(run("{$project: {w: ['$t'], s: 1}}")).containsExactly(Document.parse("{_id: 1, s: 'a', w: [3]}"), Document.parse("{_id: 2, s: 'b', w: [null]}"),
        Document.parse("{_id: 3, w: [null]}"));
  }

  @Test
  void aMissingFieldInAnEmbeddedLiteralIsLeftOut() {
    assertThat(run("{$project: {_id: 0, e: {x: '$t', y: '$s'}}}")).containsExactly(Document.parse("{e: {x: 3, y: 'a'}}"), Document.parse("{e: {y: 'b'}}"),
        Document.parse("{e: {x: null}}"));
  }

  @Test
  void aSetOperatorOverAPathThroughAnArrayHoldsNoMissingElement() {
    collection.insertOne(Document.parse("{_id: 4, arr: [2]}"));

    // the library answers a set that holds the missing element of the path, which is no element of the reply
    assertThat(run("{$match: {_id: 4}}", "{$project: {_id: 0, u: {$setUnion: '$arr.0'}}}")).containsExactly(Document.parse("{u: []}"));
    assertThat(run("{$match: {_id: 4}}", "{$project: {_id: 0, u: {$setUnion: ['$arr.0', [7, 5]]}}}")).containsExactly(
        Document.parse("{u: [5, 7]}"));
  }

  @Test
  void aPathThroughAnArrayLeavesOutTheElementsThatHaveNotTheField() {
    collection.insertOne(Document.parse("{_id: 4, arr: [2], ad: [{x: 1}, {y: 2}, 3]}"));

    assertThat(run("{$match: {_id: 4}}", "{$project: {_id: 0, f: '$ad.x', g: '$arr.0'}}")).containsExactly(Document.parse("{f: [1], g: []}"));
  }

  @Test
  void anArrayLiteralOverAPathThroughAnArrayHoldsTheArrayOfThePath() {
    collection.insertOne(Document.parse("{_id: 4, arr: [2]}"));

    // the path answers an array, which is no missing value: only its own missing elements are left out
    assertThat(run("{$match: {_id: 4}}", "{$project: {_id: 0, w: ['$arr.0', '$t']}}")).containsExactly(Document.parse("{w: [[], null]}"));
  }

  @Test
  void aMissingResultOfAMapIsNull() {
    collection.insertOne(Document.parse("{_id: 5, items: [{a: 1}, {b: 2}, {a: null}]}"));

    assertThat(run("{$match: {_id: 5}}", "{$project: {_id: 0, m: {$map: {input: '$items', in: '$$this.a'}}}}")).containsExactly(
        Document.parse("{m: [1, null, null]}"));
  }

  @Test
  void theNullOfAnArrayLiteralIsWhatTheNextStageReads() {
    // the element is null as soon as the array is built, not only in the reply: the stage after it tests a null
    assertThat(run("{$project: {w: ['$t']}}", "{$unwind: '$w'}", "{$match: {w: null}}", "{$sort: {_id: 1}}")).containsExactly(
        Document.parse("{_id: 2, w: null}"), Document.parse("{_id: 3, w: null}"));
  }

  @Test
  void aMissingFieldInAnArrayLiteralOfASubPipelineIsNull() {
    assertThat(run("{$sort: {_id: 1}}", "{$facet: {f: [{$project: {_id: 0, w: ['$t']}}]}}")).containsExactly(
        Document.parse("{f: [{w: [3]}, {w: [null]}, {w: [null]}]}"));
  }

  @Test
  void theConnectionStillAnswersAfterwards() {
    run("{$project: {w: ['$t']}}");

    assertThat(collection.countDocuments()).isEqualTo(3);
  }

  private List<Document> run(final String... stages) {
    final List<Document> pipeline = new ArrayList<>();
    for (final String stage : stages)
      pipeline.add(Document.parse(stage));
    return collection.aggregate(pipeline).into(new ArrayList<>());
  }
}
