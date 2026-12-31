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
import com.mongodb.MongoException;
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
 * What a find projection may hold as the value of a field, as MongoDB 7.0 answers it: a number or a boolean is a flag, a string, a
 * null or an object is an expression ({@code {a: '$b'}} computes a field) that this plugin does not compute, so it is refused, where
 * it used to be read as an inclusion (a string) or an exclusion (a null) and answered another projection. An inclusion mixed with an
 * exclusion, and an empty field name, are refused with the codes of mongod.
 */
class MongoProjectionFlagsTest extends BaseMongoServerTest {
  private static final int BAD_VALUE = 2;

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
    collection.insertOne(Document.parse("{_id: 1, a: 1, b: 2, s: 'x', n: {c: 1}}"));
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
  void anExpressionIsRefusedInsteadOfBeingReadAsAFlag() {
    for (final String projection : new String[] { "{a: 'x'}", "{a: '$b'}", "{a: '$$ROOT'}", "{a: null}", "{_id: 'x'}", "{'n.c': '$b'}",
        "{a: 1, b: '$a'}" }) {
      final MongoException refused = catchThrowableOfType(MongoException.class, () -> find(projection));

      assertThat(refused).as(projection).isNotNull();
      assertThat(refused.getCode()).as(projection).isEqualTo(BAD_VALUE);
    }
  }

  @Test
  void numbersAndBooleansAreFlags() {
    assertThat(find("{a: 1}").getFirst().keySet()).containsExactly("_id", "a");
    assertThat(find("{a: true}").getFirst().keySet()).containsExactly("_id", "a");
    assertThat(find("{a: 2.5}").getFirst().keySet()).containsExactly("_id", "a");
    assertThat(find("{a: -1}").getFirst().keySet()).containsExactly("_id", "a");
    assertThat(find("{a: 0}").getFirst().keySet()).containsExactly("_id", "b", "s", "n");
    assertThat(find("{a: false, _id: 0}").getFirst().keySet()).containsExactly("b", "s", "n");
    assertThat(find("{_id: 0, a: 1}").getFirst().keySet()).containsExactly("a");
  }

  @Test
  void anInclusionMixedWithAnExclusionIsRefusedWithTheCodeOfMongod() {
    assertThat(catchThrowableOfType(MongoException.class, () -> find("{a: 1, b: 0}")).getCode()).isEqualTo(31254);
    assertThat(catchThrowableOfType(MongoException.class, () -> find("{a: 0, b: 1}")).getCode()).isEqualTo(31253);
  }

  @Test
  void anEmptyFieldNameIsRefusedWithTheCodeOfMongod() {
    assertThat(catchThrowableOfType(MongoException.class, () -> find("{'': 1}")).getCode()).isEqualTo(40352);
    assertThat(catchThrowableOfType(MongoException.class, () -> find("{'a.': 1}")).getCode()).isEqualTo(40353);
    assertThat(catchThrowableOfType(MongoException.class, () -> find("{'.a': 1}")).getCode()).isEqualTo(15998);
    assertThat(catchThrowableOfType(MongoException.class, () -> find("{'a..b': 1}")).getCode()).isEqualTo(15998);
  }

  @Test
  void aPathEndingWithADotIsRefusedBeforeItsEmptyNames() {
    // mongod checks the whole path first: these hold an empty name before the last one, and still answer the trailing dot
    for (final String projection : new String[] { "{'.': 1}", "{'a..': 1}", "{'.a.': 1}", "{'..': 1}" })
      assertThat(catchThrowableOfType(MongoException.class, () -> find(projection)).getCode()).as(projection).isEqualTo(40353);
  }

  private List<Document> find(final String projection) {
    return collection.find().projection(Document.parse(projection)).into(new ArrayList<>());
  }
}
