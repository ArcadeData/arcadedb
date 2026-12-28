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
import com.mongodb.MongoException;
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
 * An array that a path reaches by the position of an element of another array ({@code m.0} on {@code {m: [[2]]}}) is one value for a
 * filter and for a sort key, and a scalar reached that way has no field below it, as in MongoDB 7.0: the array is not searched for
 * its elements, and {@code 'm.0.x': null} does not select {@code {m: [1]}}. A document of an object-form {@code $elemMatch} that is an
 * array is read as {@code {"0": ..., "1": ...}}. Every expectation is the answer of mongod 7.0.14 to the same command.
 */
class MongoPositionalArrayPathTest extends BaseMongoServerTest {
  private MongoClient client;
  private int         collections;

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
  }

  @AfterEach
  @Override
  public void endTest() {
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    if (client != null)
      client.close();
    super.endTest();
  }

  private static final String[] NESTED = { "{_id: 1, m: [[2]]}", "{_id: 2, m: [[2], [3, [4]]]}", "{_id: 3, m: [1]}", "{_id: 4, m: [{y: 1}]}",
      "{_id: 5, m: [{x: null}]}", "{_id: 6, m: []}", "{_id: 7, m: [[]]}" };

  @Test
  void anArrayReachedByPositionOffersNoElement() {
    final MongoCollection<Document> c = collection(NESTED);

    assertThat(ids(c, "{'m.0': 2}")).isEmpty();
    assertThat(ids(c, "{'m.0': {$gt: 1}}")).isEmpty();
    assertThat(ids(c, "{'m.1': {$all: [3]}}")).isEmpty();
    assertThat(ids(c, "{'m.0': {$type: 'int'}}")).containsExactly(3);
    // the array itself is the value
    assertThat(ids(c, "{'m.0': [2]}")).containsExactly(1, 2);
    assertThat(ids(c, "{'m.0': {$in: [[2]]}}")).containsExactly(1, 2);
    assertThat(ids(c, "{'m.0': {$type: 'array'}}")).containsExactly(1, 2, 7);
    assertThat(ids(c, "{'m.0': {$size: 1}}")).containsExactly(1, 2);
    assertThat(ids(c, "{'m.0': {$ne: 2}}")).containsExactly(1, 2, 3, 4, 5, 6, 7);
    // a deeper position still reaches through the arrays
    assertThat(ids(c, "{'m.1.0': 3}")).containsExactly(2);
  }

  @Test
  void aScalarReachedByPositionHasNoFieldBelowIt() {
    final MongoCollection<Document> c = collection(NESTED);

    assertThat(ids(c, "{'m.0.x': null}")).containsExactly(4, 5);
    assertThat(ids(c, "{'m.0.y': 1}")).containsExactly(4);
  }

  @Test
  void anArrayElementOfAnObjectFormElemMatchIsReadByPosition() {
    final MongoCollection<Document> c = collection(NESTED);

    // an element that is an array has no field y: null
    assertThat(ids(c, "{m: {$elemMatch: {y: null}}}")).containsExactly(1, 2, 5, 7);
    assertThat(ids(c, "{m: {$elemMatch: {y: 1}}}")).containsExactly(4);
    assertThat(ids(c, "{m: {$elemMatch: {'0': 2}}}")).containsExactly(1, 2);

    // the array element is the object of its positions and nothing else: a field of a document it holds is under the position
    final MongoCollection<Document> holding = collection("{_id: 1, m: [[{y: 1}]]}", "{_id: 2, m: [[5, {y: 1}]]}", "{_id: 3, m: [{y: 1}]}");
    assertThat(ids(holding, "{m: {$elemMatch: {y: 1}}}")).containsExactly(3);
    assertThat(ids(holding, "{m: {$elemMatch: {'0.y': 1}}}")).containsExactly(1);
    assertThat(ids(holding, "{m: {$elemMatch: {'1.y': 1}}}")).containsExactly(2);
    assertThat(ids(holding, "{m: {$elemMatch: {'0': 5, '1.y': {$gt: 0}}}}")).containsExactly(2);
    assertThat(ids(holding, "{m: {$elemMatch: {'2': null}}}")).containsExactly(1, 2, 3);
    // the name of a position has no leading zero
    assertThat(ids(holding, "{m: {$elemMatch: {'00': 5}}}")).isEmpty();
  }

  @Test
  void aSortKeyReachedByPositionIsTheArrayItself() {
    final MongoCollection<Document> c = collection("{_id: 1, m: ['a', [2]]}", "{_id: 2, m: [{}, 5]}", "{_id: 3, m: [{}, []]}", "{_id: 4}",
        "{_id: 5, m: [[3], []]}", "{_id: 6, m: [7, [0, 9]]}");

    // an empty array is below null, an array is above a number and compares element by element
    assertThat(sorted(c, "{'m.1': 1, _id: 1}")).containsExactly(3, 5, 4, 2, 6, 1);
    assertThat(sorted(c, "{'m.1': -1, _id: 1}")).containsExactly(1, 6, 2, 4, 3, 5);
    assertThat(sorted(c, "{'m.0': 1, _id: 1}")).containsExactly(4, 6, 1, 2, 3, 5);
  }

  /** The array a path ends on by position is the key and is not expanded, but it is still an array: parallel to another one expanded. */
  @Test
  void aSortKeyReachedByPositionIsAParallelArrayToAnotherOneExpanded() {
    final MongoCollection<Document> parallel = collection("{_id: 1, m: [[2]], n: [9, 1]}", "{_id: 2, m: [[1]], n: 3}");
    assertThatThrownBy(() -> sorted(parallel, "{'m.0': 1, n: 1}")).isInstanceOf(MongoException.class)
        .hasMessageContaining("parallel arrays");

    // a scalar there is no array: the sort keys the array of m by its position, and n by its value
    final MongoCollection<Document> scalar = collection("{_id: 1, m: [[2]], n: 5}", "{_id: 2, m: [[1]], n: 7}");
    assertThat(sorted(scalar, "{'m.0': 1, n: 1}")).containsExactly(2, 1);
  }

  /**
   * A position reads an array as each of its elements does: two keys through two different arrays are parallel arrays whatever the
   * positions hold, and two keys through the same array are not. Read off mongod r7.0.14's BtreeKeyGenerator (_getKeysWithArray),
   * which collects the array each sort field meets first, by position or not, and refuses two different ones.
   */
  @Test
  void sortKeysReachedByPositionAreParallelOnlyOverDifferentArrays() {
    final MongoCollection<Document> nested = collection("{_id: 1, m: [[1]], n: [[2]]}");
    assertThatThrownBy(() -> sorted(nested, "{'m.0': 1, 'n.0': 1}")).isInstanceOf(MongoException.class)
        .hasMessageContaining("parallel arrays");

    final MongoCollection<Document> scalars = collection("{_id: 1, m: [1], n: [2]}");
    assertThatThrownBy(() -> sorted(scalars, "{'m.0': 1, 'n.0': 1}")).isInstanceOf(MongoException.class)
        .hasMessageContaining("parallel arrays");
    assertThatThrownBy(() -> sorted(scalars, "{'m.0': 1, n: 1}")).isInstanceOf(MongoException.class)
        .hasMessageContaining("parallel arrays");

    // two positions of the same array
    final MongoCollection<Document> same = collection("{_id: 1, m: [1, 5]}", "{_id: 2, m: [1, 3]}", "{_id: 3, m: [0, [9]]}",
        "{_id: 4, m: [1, []]}");
    assertThat(sorted(same, "{'m.0': 1, 'm.1': 1}")).containsExactly(3, 4, 2, 1);
    assertThat(sorted(same, "{'m.0': -1, 'm.1': -1}")).containsExactly(1, 2, 4, 3);

    // the array and one of its positions: m offers each element, m.0 the element at the position, a nested array as it is
    final MongoCollection<Document> both = collection("{_id: 1, m: [[2]]}", "{_id: 2, m: [[1]]}", "{_id: 3, m: [3, 0]}");
    assertThat(sorted(both, "{m: 1, 'm.0': 1}")).containsExactly(3, 2, 1);
    assertThat(sorted(both, "{'m.0': 1, m: 1}")).containsExactly(3, 2, 1);

    // a position below a position goes through the nested array, and two of them through the same one
    final MongoCollection<Document> deep = collection("{_id: 1, m: [[5, 1]]}", "{_id: 2, m: [[4, 2]]}", "{_id: 3, m: [[4, 1]]}");
    assertThat(sorted(deep, "{'m.0.0': 1, 'm.0.1': 1}")).containsExactly(3, 2, 1);
  }

  private static List<Integer> ids(final MongoCollection<Document> c, final String filter) {
    final List<Integer> ids = new ArrayList<>();
    for (final Document d : c.find(Document.parse(filter)).sort(new Document("_id", 1)))
      ids.add(d.getInteger("_id"));
    assertThat(c.countDocuments(Document.parse(filter))).as(filter).isEqualTo(ids.size());
    return ids;
  }

  private static List<Integer> sorted(final MongoCollection<Document> c, final String sort) {
    final List<Integer> ids = new ArrayList<>();
    for (final Document d : c.find().sort(Document.parse(sort)))
      ids.add(d.getInteger("_id"));
    return ids;
  }

  private MongoCollection<Document> collection(final String... documents) {
    final MongoCollection<Document> collection = client.getDatabase(getDatabaseName()).getCollection("c" + (collections++));
    final List<Document> list = new ArrayList<>();
    for (final String document : documents)
      list.add(Document.parse(document));
    collection.insertMany(list);
    return collection;
  }
}
