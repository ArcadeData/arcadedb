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
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An update statement with {@code multi: true} and a replacement document (no operators) is a parse error in MongoDB 7.0 (code 9,
 * a write error of the statement). It was applied to every match, emptying each of the documents it selected. The Java driver
 * refuses to send it, so the command is sent by hand.
 */
class MongoUpdateMultiReplacementTest extends BaseMongoServerTest {
  private MongoClient   client;
  private MongoDatabase database;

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
    database = client.getDatabase(getDatabaseName());
    database.createCollection("doc");
    database.getCollection("doc").insertMany(List.of(Document.parse("{_id: 1, a: 1}"), Document.parse("{_id: 2, a: 2}")));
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
  void aReplacementWithMultiIsRefusedAndChangesNothing() {
    final Document reply = database.runCommand(Document.parse("{update: 'doc', updates: [{q: {}, u: {b: 1}, multi: true}]}"));

    final List<?> errors = (List<?>) reply.get("writeErrors");
    assertThat(errors).hasSize(1);
    assertThat(((Document) errors.get(0)).get("code")).isEqualTo(9);
    assertThat(reply.get("n")).isEqualTo(0);
    assertThat(database.getCollection("doc").find().sort(new Document("_id", 1)).into(new java.util.ArrayList<>()))
        .containsExactly(Document.parse("{_id: 1, a: 1}"), Document.parse("{_id: 2, a: 2}"));
  }

  @Test
  void aReplacementWithoutMultiAndOperatorsWithMultiStillWork() {
    assertThat(database.runCommand(Document.parse("{update: 'doc', updates: [{q: {_id: 1}, u: {b: 1}}]}")).get("n")).isEqualTo(1);
    assertThat(database.runCommand(Document.parse("{update: 'doc', updates: [{q: {}, u: {$set: {c: 3}}, multi: true}]}")).get("n")).isEqualTo(2);

    assertThat(database.getCollection("doc").find(new Document("_id", 1)).first()).isEqualTo(Document.parse("{_id: 1, b: 1, c: 3}"));
    assertThat(database.getCollection("doc").find(new Document("_id", 2)).first()).isEqualTo(Document.parse("{_id: 2, a: 2, c: 3}"));
  }

  /** A refused statement reads and writes no record: the _id index a valid upsert would prepare is not prepared for it. */
  @Test
  void aRefusedReplacementUpsertDoesNotPrepareTheIdIndexOfACollectionHoldingRecords() {
    final com.arcadedb.database.Database arcade = getServerDatabase(0, getDatabaseName());
    arcade.getSchema().createDocumentType("raw");
    arcade.transaction(() -> {
      arcade.newDocument("raw").set("_id", 1).set("a", 1).save();
      arcade.newDocument("raw").set("_id", 2).set("a", 2).save();
    });
    assertThat(MongoKeys.hasIdKeyIndex(arcade.getSchema().getType("raw"))).isFalse();

    final Document reply = database.runCommand(
        Document.parse("{update: 'raw', updates: [{q: {_id: 999}, u: {b: 1}, multi: true, upsert: true}]}"));

    final List<?> errors = (List<?>) reply.get("writeErrors");
    assertThat(errors).hasSize(1);
    assertThat(((Document) errors.get(0)).get("index")).isEqualTo(0);
    assertThat(((Document) errors.get(0)).get("code")).isEqualTo(9);
    assertThat(MongoKeys.hasIdKeyIndex(arcade.getSchema().getType("raw"))).as("no index was prepared").isFalse();
    arcade.iterateType("raw", false).forEachRemaining(record -> assertThat(record.asDocument().has(MongoKeys.ID_KEY)).as("no key written").isFalse());

    // a valid upsert of the same collection still prepares it
    assertThat(database.runCommand(Document.parse("{update: 'raw', updates: [{q: {_id: 999}, u: {b: 1}, upsert: true}]}")).get("n")).isEqualTo(1);
    assertThat(MongoKeys.hasIdKeyIndex(arcade.getSchema().getType("raw"))).isTrue();
  }
}
