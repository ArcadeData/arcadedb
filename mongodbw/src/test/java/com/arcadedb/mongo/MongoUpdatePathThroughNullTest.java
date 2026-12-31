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
import com.mongodb.MongoWriteException;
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
 * An update path that goes through a stored {@code null} is refused, as {@code mongod} 7.0 refuses it ({@code PathNotViable}, code
 * 28, "Cannot create field 'x' in element {t: null}"): a null is a value, not a missing field, and the update used to replace it with a
 * new embedded document. A path through a field that is missing creates the embedded documents, as before.
 */
class MongoUpdatePathThroughNullTest extends BaseMongoServerTest {
  private static final int PATH_NOT_VIABLE = 28;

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
    client.getDatabase(getDatabaseName()).createCollection("doc");
    collection = client.getDatabase(getDatabaseName()).getCollection("doc");
    collection.insertOne(Document.parse("{_id: 1, t: null, n: {x: null}, arr: [null, 1], s: 'str'}"));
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
  void aPathThroughAStoredNullIsRefusedAndNothingChanges() {
    for (final String update : new String[] { "{$set: {'t.x': 1}}", "{$set: {'t.x.y': 1}}", "{$set: {'n.x.y': 1}}", "{$inc: {'t.x': 1}}",
        "{$inc: {'n.x.y': 1}}", "{$set: {'arr.0.x': 1}}" }) {
      final MongoWriteException refused = catchThrowableOfType(MongoWriteException.class,
          () -> collection.updateOne(new Document("_id", 1), Document.parse(update)));

      assertThat(refused).as(update).isNotNull();
      assertThat(refused.getError().getCode()).as(update).isEqualTo(PATH_NOT_VIABLE);
    }
    assertThat(collection.find(new Document("_id", 1)).first().toJson())
        .isEqualTo(Document.parse("{_id: 1, t: null, n: {x: null}, arr: [null, 1], s: 'str'}").toJson());
  }

  @Test
  void aPathThroughAMissingFieldOrAnElementPastTheEndCreatesTheEmbeddedDocuments() {
    collection.updateOne(new Document("_id", 1), Document.parse("{$set: {'m.x': 1, 'arr.2.x': 2}, $unset: {'t.x': 1}}"));

    final Document stored = collection.find(new Document("_id", 1)).first();
    assertThat(stored.get("m", Document.class).get("x")).isEqualTo(1);
    final List<?> arr = stored.get("arr", List.class);
    assertThat(arr).hasSize(3);
    assertThat(((Document) arr.get(2)).get("x")).isEqualTo(2);
    assertThat(stored).containsEntry("t", null);
  }

  /** The nulls that fill an array up to an element the same update sets are not stored values, whatever the order of the paths. */
  @Test
  void aPathThroughAnElementTheSameUpdateFilledIsNotRefused() {
    collection.updateOne(new Document("_id", 1), Document.parse("{$set: {'arr.5': 1, 'arr.3.x': 2}, $inc: {'arr.2.y': 3}}"));

    final List<?> arr = collection.find(new Document("_id", 1)).first().get("arr", List.class);
    assertThat(arr).hasSize(6);
    assertThat(((Document) arr.get(2)).get("y")).isEqualTo(3);
    assertThat(((Document) arr.get(3)).get("x")).isEqualTo(2);
    assertThat(arr.get(4)).isNull();
    assertThat(arr.get(5)).isEqualTo(1);
  }

  @Test
  void aNullIsStillReplacedWhenThePathEndsAtIt() {
    collection.updateOne(new Document("_id", 1), Document.parse("{$set: {t: {x: 1}, 'n.x': 5}}"));

    final Document stored = collection.find(new Document("_id", 1)).first();
    assertThat(stored.get("t", Document.class).get("x")).isEqualTo(1);
    assertThat(stored.get("n", Document.class).get("x")).isEqualTo(5);
  }
}
