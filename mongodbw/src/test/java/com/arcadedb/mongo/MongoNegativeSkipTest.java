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

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * A negative {@code skip} of a {@code find} or a {@code count} is refused with code 51024 as MongoDB 7.0 refuses it; it was ignored
 * and every document came back. (A negative {@code limit} of a find is the legacy spelling of one batch here, which the existing
 * tests pin.)
 */
class MongoNegativeSkipTest extends BaseMongoServerTest {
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
    database.getCollection("doc").insertMany(List.of(Document.parse("{_id: 1}"), Document.parse("{_id: 2}"), Document.parse("{_id: 3}")));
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
  void aNegativeSkipIsRefused() {
    // -4294967296 and -4294967295 are 0 and 1 once narrowed to an int: the check is on the int64 the client sent
    for (final String command : new String[] { "{find: 'doc', skip: -1}", "{find: 'doc', skip: {$numberLong: '-3'}}", "{count: 'doc', skip: -1}",
        "{find: 'doc', skip: {$numberLong: '-4294967296'}}", "{find: 'doc', skip: {$numberLong: '-4294967295'}}",
        "{count: 'doc', skip: {$numberLong: '-4294967296'}}" }) {
      final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class, () -> database.runCommand(Document.parse(command)));

      assertThat(refused).as(command).isNotNull();
      assertThat(refused.getErrorCode()).as(command).isEqualTo(51024);
    }
  }

  @Test
  void aSkipOfZeroOrMoreStillSkips() {
    assertThat(database.getCollection("doc").find().sort(new Document("_id", 1)).skip(2).into(new ArrayList<>())).extracting(d -> d.get("_id"))
        .containsExactly(3);
    assertThat(database.runCommand(Document.parse("{count: 'doc', skip: 1}")).get("n")).isEqualTo(2);
  }

  @Test
  void aSkipPastTheIntRangeSkipsEveryDocument() {
    // 2147483648 is negative once narrowed to an int: it is a valid skip, past the last document, and not a refusal
    for (final String skip : new String[] { "{$numberLong: '2147483648'}", "{$numberLong: '4294967297'}" }) {
      final Document found = database.runCommand(Document.parse("{find: 'doc', sort: {_id: 1}, skip: " + skip + "}"));

      assertThat(found.get("cursor", Document.class).getList("firstBatch", Document.class)).as(skip).isEmpty();
      assertThat(database.runCommand(Document.parse("{count: 'doc', skip: " + skip + "}")).get("n")).as(skip).isEqualTo(0);
    }
  }

  @Test
  void aSkipThatIsNotANumberIsATypeMismatch() {
    for (final String command : new String[] { "{find: 'doc', skip: 'a'}", "{count: 'doc', skip: 'a'}" }) {
      final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class, () -> database.runCommand(Document.parse(command)));

      assertThat(refused).as(command).isNotNull();
      assertThat(refused.getErrorCode()).as(command).isEqualTo(14);
    }
  }
}
