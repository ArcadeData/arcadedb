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
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * The stages of an aggregation that name another collection ({@code $lookup}, {@code $graphLookup}) read it through the database
 * wrapper. Every expectation is the answer of a MongoDB 7.0 server to the same data and the same pipeline.
 * <p>
 * The stages that would write a collection ({@code $out}, {@code $merge}) and the {@code renameCollection} command are refused with
 * the code {@code mongod} gives what it does not have, and change nothing.
 */
class MongoLookupStageTest extends BaseMongoServerTest {
  private static final int NOT_IMPLEMENTED = 238;

  private MongoClient   client;
  private MongoDatabase mongoDatabase;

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
    mongoDatabase = client.getDatabase(getDatabaseName());

    insert("orders", "{_id: 1, item: 'a'}", "{_id: 2, item: 'b'}", "{_id: 3, item: null}", "{_id: 4}", "{_id: 5, item: ['a', 'c']}");
    insert("inventory", "{_id: 1, sku: 'a', stock: 10}", "{_id: 2, sku: 'a', stock: 20}", "{_id: 3, sku: null, stock: 30}",
        "{_id: 4, stock: 40}", "{_id: 5, sku: 'c', stock: 50}");
    insert("tree", "{_id: 1, name: 'root', parent: null}", "{_id: 2, name: 'a', parent: 'root'}", "{_id: 3, name: 'b', parent: 'a'}",
        "{_id: 4, name: 'x', parent: 'zzz'}");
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
  void lookupJoinsOnLocalAndForeignField() {
    final List<Document> joined = aggregate("orders", "{$lookup: {from: 'inventory', localField: 'item', foreignField: 'sku', as: 'j'}}",
        "{$sort: {_id: 1}}");

    assertThat(joined).hasSize(5);
    assertThat(joinedIds(joined, "j")).containsExactly(List.of(1, 2), List.of(), List.of(3, 4), List.of(3, 4), List.of(1, 2, 5));
  }

  @Test
  void lookupWithAPipelineJoinsTheDocumentsItSelects() {
    final List<Document> joined = aggregate("orders", "{$lookup: {from: 'inventory', pipeline: [{$match: {sku: 'a'}}], as: 'j'}}",
        "{$sort: {_id: 1}}");

    assertThat(joinedIds(joined, "j")).hasSize(5).allSatisfy(ids -> assertThat(ids).containsExactly(1, 2));
  }

  @Test
  void lookupReplacesTheLocalFieldWhenItIsTheOutputField() {
    final List<Document> joined = aggregate("orders", "{$lookup: {from: 'inventory', localField: 'item', foreignField: 'sku', as: 'item'}}",
        "{$sort: {_id: 1}}");

    assertThat(joinedIds(joined, "item")).containsExactly(List.of(1, 2), List.of(), List.of(3, 4), List.of(3, 4), List.of(1, 2, 5));
  }

  @Test
  void lookupFromACollectionThatDoesNotExistJoinsNothing() {
    final List<Document> joined = aggregate("orders", "{$lookup: {from: 'nonexistent', localField: 'item', foreignField: 'sku', as: 'j'}}");

    assertThat(joined).hasSize(5).allSatisfy(document -> assertThat(document.get("j", List.class)).isEmpty());
  }

  @Test
  void graphLookupWalksTheCollectionItNames() {
    final List<Document> walked = aggregate("tree", "{$match: {name: 'b'}}",
        "{$graphLookup: {from: 'tree', startWith: '$parent', connectFromField: 'parent', connectToField: 'name', as: 'chain'}}");

    assertThat(walked).hasSize(1);
    final List<String> names = walked.getFirst().getList("chain", Document.class).stream().map(d -> d.getString("name")).sorted()
        .collect(Collectors.toList());
    assertThat(names).containsExactly("a", "root");
  }

  @Test
  void aStageThatWritesACollectionIsRefusedAndChangesNothing() {
    for (final String stage : List.of("{$out: 'copy'}", "{$merge: {into: 'copy'}}")) {
      final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class, () -> aggregate("orders", stage));

      assertThat(refused).as(stage).isNotNull();
      assertThat(refused.getErrorCode()).as(stage).isEqualTo(NOT_IMPLEMENTED);
    }
    assertThat(getServerDatabase(0, getDatabaseName()).getSchema().existsType("copy")).isFalse();
    assertThat(mongoDatabase.getCollection("orders").countDocuments()).isEqualTo(5);
  }

  @Test
  void renameCollectionIsRefusedWithoutDroppingTheTarget() {
    final Document rename = new Document("renameCollection", getDatabaseName() + ".orders").append("to", getDatabaseName() + ".inventory")
        .append("dropTarget", true);

    final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class,
        () -> client.getDatabase("admin").runCommand(rename));

    assertThat(refused).isNotNull();
    assertThat(refused.getErrorCode()).isEqualTo(NOT_IMPLEMENTED);
    assertThat(mongoDatabase.getCollection("orders").countDocuments()).isEqualTo(5);
    assertThat(mongoDatabase.getCollection("inventory").countDocuments()).isEqualTo(5);
  }

  private void insert(final String collection, final String... documents) {
    mongoDatabase.createCollection(collection);
    final MongoCollection<Document> target = mongoDatabase.getCollection(collection);
    for (final String document : documents)
      target.insertOne(Document.parse(document));
  }

  private List<Document> aggregate(final String collection, final String... stages) {
    final List<Document> pipeline = new ArrayList<>();
    for (final String stage : stages)
      pipeline.add(Document.parse(stage));
    return mongoDatabase.getCollection(collection).aggregate(pipeline).into(new ArrayList<>());
  }

  /** The {@code _id}s of the documents joined into {@code field}, in the order of the joined documents, one list per answered row. */
  private static List<List<Object>> joinedIds(final List<Document> rows, final String field) {
    final List<List<Object>> ids = new ArrayList<>();
    for (final Document row : rows) {
      final List<Object> rowIds = new ArrayList<>();
      for (final Document joined : row.getList(field, Document.class))
        rowIds.add(joined.get("_id"));
      ids.add(rowIds);
    }
    return ids;
  }
}
