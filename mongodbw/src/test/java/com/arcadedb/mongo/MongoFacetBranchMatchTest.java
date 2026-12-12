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

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * The {@code $match} of a {@code $facet} branch selects as a top-level one does, which is as MongoDB 7.0 does: it was run by the
 * library's own matcher, and {@code {a: {}}} selected every document. Every expectation is the answer of mongod 7.0.14.
 */
class MongoFacetBranchMatchTest extends BaseMongoServerTest {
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
    collection.insertMany(List.of(Document.parse("{_id: 1, a: {}}"), Document.parse("{_id: 2, a: null}"), Document.parse("{_id: 3, a: 7}"),
        Document.parse("{_id: 4}"), Document.parse("{_id: 5, a: [[1], 2]}")));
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
  void theBranchesOfAFacetSelectAsATopLevelMatchDoes() {
    final Document answer = collection.aggregate(List.of(Document.parse("{$facet: {" //
        + "f1: [{$match: {a: {}}}, {$project: {_id: 1}}], f2: [{$match: {a: null}}, {$project: {_id: 1}}],"
        + "f3: [{$match: {'a.0.0': 1}}, {$project: {_id: 1}}], c: [{$match: {a: {$gt: 5}}}, {$count: 'n'}],"
        + "all: [{$sort: {_id: -1}}, {$limit: 2}, {$project: {_id: 1}}]}}"))).first();

    assertThat(answer.get("f1")).isEqualTo(List.of(Document.parse("{_id: 1}")));
    assertThat(answer.get("f2")).isEqualTo(List.of(Document.parse("{_id: 2}"), Document.parse("{_id: 4}")));
    assertThat(answer.get("f3")).isEqualTo(List.of(Document.parse("{_id: 5}")));
    assertThat(answer.get("c")).isEqualTo(List.of(Document.parse("{n: 1}")));
    assertThat(answer.get("all")).isEqualTo(List.of(Document.parse("{_id: 5}"), Document.parse("{_id: 4}")));
  }

  @Test
  void aFacetSeesTheDocumentsTheStagesBeforeItAnswer() {
    final Document answer = collection.aggregate(List.of(Document.parse("{$limit: 3}"),
        Document.parse("{$facet: {f1: [{$match: {a: {}}}, {$project: {_id: 1}}], n: [{$count: 'n'}]}}"))).first();

    assertThat(answer.get("f1")).isEqualTo(List.of(Document.parse("{_id: 1}")));
    assertThat(answer.get("n")).isEqualTo(List.of(Document.parse("{n: 3}")));
  }

  @Test
  void aMalformedMatchInABranchIsRefused() {
    final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class,
        () -> collection.aggregate(List.of(Document.parse("{$facet: {f1: [{$match: {$bogus: 1}}]}}"))).first());

    assertThat(refused).isNotNull();
    assertThat(refused.getErrorCode()).isEqualTo(2);
  }
}
