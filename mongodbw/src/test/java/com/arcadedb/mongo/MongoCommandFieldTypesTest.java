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
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * A field of a command of the wrong BSON type is a client's mistake, answered with the code MongoDB 7.0 answers it with (14,
 * TypeMismatch, and the few others below), not as an uncoded error with a stack trace in the log, and never read as another value (a
 * number named the collection of an {@code insert}). Every expectation is the answer of mongod to the same command.
 */
class MongoCommandFieldTypesTest extends BaseMongoServerTest {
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
    database.getCollection("doc").insertOne(Document.parse("{_id: 1, a: 1}"));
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
  void aFieldOfTheWrongTypeIsATypeMismatch() {
    final String[] commands = { "{find: 'doc', filter: 's'}", "{find: 'doc', filter: null}", "{find: 'doc', sort: 5}", "{find: 'doc', projection: []}",
        "{find: 'doc', skip: 's'}", "{find: 'doc', limit: []}", "{find: 'doc', batchSize: {}}", "{find: 'doc', singleBatch: 5}",
        "{find: 'doc', singleBatch: null}", "{find: 'doc', allowDiskUse: 's'}", "{aggregate: 'doc', pipeline: [], cursor: 's'}",
        "{aggregate: 'doc', pipeline: [], cursor: {}, allowDiskUse: 5}", "{insert: 'doc', documents: 's'}", "{insert: 'doc', documents: [1]}",
        "{insert: 'doc', documents: [{_id: 5}], ordered: 's'}", "{update: 'doc', updates: 5}", "{update: 'doc', updates: [{q: {}, u: {$set: {a: 1}}}], ordered: []}",
        "{delete: 'doc', deletes: {a: 1}}", "{delete: 'doc', deletes: [{q: {_id: 9}, limit: 1}], ordered: 5}",
        // the nulls mongod refuses: a document and an optional boolean have no null
        "{find: 'doc', sort: null}", "{find: 'doc', projection: null}", "{find: 'doc', noCursorTimeout: null}", "{find: 'doc', allowDiskUse: null}",
        "{find: 'doc', allowPartialResults: 's'}", "{find: 'doc', allowPartialResults: null}", "{aggregate: 'doc', pipeline: [], cursor: null}",
        "{aggregate: 'doc', pipeline: [], cursor: {}, allowDiskUse: null}",
        // a flag is a boolean or a number, the order of a batch a boolean only
        "{aggregate: 'doc', pipeline: [], cursor: {}, bypassDocumentValidation: 's'}", "{insert: 'doc', documents: [{_id: 5}], bypassDocumentValidation: 's'}",
        "{update: 'doc', updates: [{q: {}, u: {$set: {a: 1}}}], bypassDocumentValidation: []}", "{insert: 'doc', documents: [{_id: 5}], ordered: 1}",
        "{update: 'doc', updates: [1]}", "{delete: 'doc', deletes: [1]}", "{count: 'doc', query: 's'}" };
    for (final String command : commands)
      assertCode(command, 14);
    // nothing was written by a refused command
    assertThat(database.getCollection("doc").countDocuments()).isEqualTo(1);
  }

  @Test
  void otherMistakesHaveTheirOwnCodes() {
    final MongoCommandException nullBatch = assertCode("{insert: 'doc', documents: null}", 10065);
    assertThat(nullBatch.getErrorMessage()).isEqualTo("invalid parameter: expected an object (documents)");
    assertCode("{update: 'doc', updates: null}", 10065);
    assertCode("{delete: 'doc', deletes: null}", 10065);
    assertCode("{insert: 'doc'}", 40414);
    assertCode("{update: 'doc'}", 40414);
    assertCode("{delete: 'doc'}", 40414);
    assertCode("{insert: 'doc', documents: []}", 16);
    assertCode("{update: 'doc', updates: []}", 16);
    assertCode("{delete: 'doc', deletes: []}", 16);
    assertCode("{find: 5}", 2);
    assertCode("{find: null}", 2);
    assertCode("{insert: 5, documents: [{_id: 1}]}", 2);
    assertCode("{update: 5, updates: [{q: {}, u: {$set: {a: 1}}}]}", 2);
    assertCode("{delete: 5, deletes: [{q: {_id: 9}, limit: 1}]}", 2);
    assertCode("{create: 5}", 2);
    assertCode("{createIndexes: 5, indexes: [{key: {a: 1}, name: 'a_1'}]}", 2);
    assertCode("{killCursors: 5, cursors: [NumberLong(1)]}", 2);
    assertCode("{count: 5}", 73);
    // a number never named a collection: insert: 5 used to create the collection "5"
    assertThat(getServerDatabase(0, getDatabaseName()).getSchema().existsType("5")).isFalse();
  }

  @Test
  void aNullIsTheFieldNotGivenWhereMongodReadsItSo() {
    assertThat(database.runCommand(Document.parse("{find: 'doc', skip: null, limit: null, batchSize: null}")).get("ok")).isEqualTo(1.0);
    assertThat(database.runCommand(Document.parse("{insert: 'doc', documents: [{_id: 7}], ordered: null}")).get("n")).isEqualTo(1);
    assertThat(database.runCommand(Document.parse("{insert: 'doc', documents: [{_id: 8}], bypassDocumentValidation: null}")).get("n")).isEqualTo(1);
    assertThat(database.runCommand(Document.parse("{update: 'doc', updates: [{q: {_id: 7}, u: {$set: {a: 2}}}], ordered: null}")).get("n")).isEqualTo(1);
    assertThat(database.runCommand(Document.parse("{delete: 'doc', deletes: [{q: {_id: 7}, limit: 1}], ordered: null}")).get("n")).isEqualTo(1);
    assertThat(database.runCommand(Document.parse("{count: 'doc', query: null}")).get("n")).isEqualTo(2);
  }

  @Test
  void aFieldOfTheRightTypeIsStillAccepted() {
    assertThat(database.runCommand(Document.parse(
        "{find: 'doc', filter: {}, sort: {a: 1}, projection: {a: 1}, skip: 0, limit: NumberLong(5), batchSize: 5.0, singleBatch: true,"
            + " noCursorTimeout: false, allowDiskUse: true, allowPartialResults: false}")).get("ok")).isEqualTo(1.0);
    assertThat(database.runCommand(Document.parse("{insert: 'doc', documents: [{_id: 20}], ordered: false, bypassDocumentValidation: 1}")).get("n"))
        .isEqualTo(1);
    assertThat(database.runCommand(Document.parse("{aggregate: 'doc', pipeline: [], cursor: {}, allowDiskUse: false, bypassDocumentValidation: true}"))
        .get("ok")).isEqualTo(1.0);
  }

  private MongoCommandException assertCode(final String command, final int code) {
    final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class, () -> database.runCommand(Document.parse(command)));

    assertThat(refused).as(command).isNotNull();
    assertThat(refused.getErrorCode()).as(command).isEqualTo(code);
    return refused;
  }
}
