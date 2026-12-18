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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The {@code $sort} stage of an aggregation orders as {@code find().sort()} does, which is as MongoDB 7.0 does: an array by its
 * smallest element (largest when descending), an empty array before null, a missing value as null, the BSON order of the types. The
 * stage was run by the library, which placed an array by its first element. Every expectation is the answer of mongod 7.0.14.
 */
class MongoAggregateSortOrderTest extends BaseMongoServerTest {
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
    collection.insertMany(List.of(Document.parse("{_id: 1, a: [3, 1], m: ['a', [2]]}"), Document.parse("{_id: 2, a: 2, m: [{}, 5]}"),
        Document.parse("{_id: 3, a: null, m: [{}, []]}"), Document.parse("{_id: 4, m: [7, [0, 9]]}"), Document.parse("{_id: 5, a: 'x'}"),
        Document.parse("{_id: 6, a: []}"), Document.parse("{_id: 7, a: [[1], 5]}"), Document.parse("{_id: 8, a: true}"),
        Document.parse("{_id: 9, a: {k: 1}}"), Document.parse("{_id: 10, a: [2, 9]}")));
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
  void anArrayIsPlacedByItsSmallestElementAscendingAndLargestDescending() {
    assertThat(sorted("{a: 1, _id: 1}")).containsExactly(6, 3, 4, 1, 2, 10, 7, 5, 9, 8);
    assertThat(sorted("{a: -1, _id: 1}")).containsExactly(8, 7, 9, 5, 10, 1, 2, 3, 4, 6);
  }

  @Test
  void theSortOfAnAggregationIsTheOneOfFind() {
    for (final String sort : new String[] { "{a: 1, _id: 1}", "{a: -1, _id: 1}", "{'m.1': 1, _id: 1}", "{'m.1': -1, _id: 1}", "{m: 1, _id: -1}" }) {
      final List<Integer> found = new ArrayList<>();
      for (final Document d : collection.find().sort(Document.parse(sort)))
        found.add(d.getInteger("_id"));
      assertThat(sorted(sort)).as(sort).isEqualTo(found);
    }
  }

  @Test
  void aSortBeforeALimitKeepsTheFirstOfTheOrder() {
    final List<Integer> ids = new ArrayList<>();
    for (final Document d : collection.aggregate(List.of(Document.parse("{$sort: {a: 1, _id: 1}}"), Document.parse("{$limit: 4}"))))
      ids.add(d.getInteger("_id"));

    assertThat(ids).containsExactly(6, 3, 4, 1);
  }

  @Test
  void aSortAfterAMatchOrdersWhatTheMatchKeeps() {
    final List<Integer> ids = new ArrayList<>();
    for (final Document d : collection.aggregate(
        List.of(Document.parse("{$match: {_id: {$nin: [6, 2]}}}"), Document.parse("{$sort: {a: 1, _id: 1}}"), Document.parse("{$limit: 5}"))))
      ids.add(d.getInteger("_id"));

    assertThat(ids).containsExactly(3, 4, 1, 10, 7);
  }

  @Test
  void aSortAfterAGroupOrdersTheGroups() {
    final List<Integer> ids = new ArrayList<>();
    for (final Document d : collection.aggregate(
        List.of(Document.parse("{$group: {_id: '$_id', a: {$first: '$a'}}}"), Document.parse("{$sort: {a: -1, _id: 1}}"))))
      ids.add(d.getInteger("_id"));

    assertThat(ids).containsExactly(8, 7, 9, 5, 10, 1, 2, 3, 4, 6);
  }

  @Test
  void aSortThatIsNoOrderIsRefusedAsMongodRefusesIt() {
    // refused when the pipeline is parsed, so with the error of the stage itself and not as a failure of the plan that runs it
    assertThatThrownBy(() -> sorted("{a: 0}")).isInstanceOfSatisfying(MongoCommandException.class, e -> {
      assertThat(e.getErrorCode()).isEqualTo(15975);
      assertThat(e.getErrorMessage()).startsWith("$sort key ordering must be 1 (for ascending) or -1 (for descending)");
    });
    assertThatThrownBy(() -> sorted("{a: 'up'}")).isInstanceOfSatisfying(MongoCommandException.class, e -> {
      assertThat(e.getErrorCode()).isEqualTo(15974);
      assertThat(e.getErrorMessage()).startsWith("Illegal key in $sort specification");
    });
    // the same for a sort that is not the first stage
    assertThatThrownBy(() -> collection.aggregate(List.of(Document.parse("{$match: {_id: 1}}"), Document.parse("{$sort: {a: 2}}")))
        .first()).isInstanceOfSatisfying(MongoCommandException.class, e -> assertThat(e.getErrorCode()).isEqualTo(15975));
  }

  private List<Integer> sorted(final String sort) {
    final List<Integer> ids = new ArrayList<>();
    for (final Document d : collection.aggregate(List.of(Document.parse("{$sort: " + sort + "}"))))
      ids.add(d.getInteger("_id"));
    return ids;
  }
}
