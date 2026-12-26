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
import com.arcadedb.query.sql.executor.ResultSet;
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

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * The update paths and the {@code _id} changes MongoDB 7.0 refuses, and this plugin stored: a path with an empty field name (code 56),
 * a path whose first field starts with a dollar sign (52), a positional operator it does not apply (2), and a {@code $set} of the
 * {@code _id} to the same number of another BSON type, 1 to 1L or 1.0 (66, ImmutableField).
 */
class MongoUpdatePathNamesTest extends BaseMongoServerTest {
  private static final String STORED = "{_id: 1, a: 1, n: {b: 1}}";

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
    collection.insertOne(Document.parse(STORED));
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
  void anEmptyFieldNameIsRefusedByEveryOperator() {
    for (final String update : new String[] { "{$set: {'': 5}}", "{$set: {'.a': 5}}", "{$set: {'a.': 5}}", "{$set: {'a..b': 5}}", "{$unset: {'': 1}}",
        "{$unset: {'a..b': 1}}", "{$inc: {'': 1}}" })
      assertRefused(update, 56);
    assertUnchanged();
  }

  @Test
  void aFirstFieldWithADollarPrefixIsRefused() {
    for (final String update : new String[] { "{$set: {'$a': 5}}", "{$set: {'$a.b': 5}}", "{$inc: {'$a': 1}}" })
      assertRefused(update, 52);
    assertUnchanged();
  }

  @Test
  void aPositionalOperatorIsRefused() {
    for (final String update : new String[] { "{$set: {'a.$': 5}}", "{$set: {'a.$[]': 5}}", "{$set: {'a.$[x]': 5}}" })
      assertRefused(update, 2);
    assertUnchanged();
  }

  @Test
  void theIdKeepsItsTypeWhenAnOperatorSetsIt() {
    assertRefused("{$set: {_id: {$numberLong: '1'}}}", 66);
    assertRefused("{$set: {_id: 1.0}}", 66);
    assertRefused("{$set: {_id: 2}}", 66);
    assertUnchanged();

    collection.updateOne(new Document("_id", 1), Document.parse("{$set: {_id: 1, a: 2}}"));
    assertThat(collection.find().first().get("a")).isEqualTo(2);
  }

  @Test
  void anOperatorOtherThanSetIsRefusedWithoutConvertingItsOperand() {
    // the operand of $unset is not read: it cannot answer BadValue before the immutable field is refused
    assertRefused("{$unset: {_id: {$bson: 'x'}}}", 66);
    assertRefused("{$unset: {_id: ''}}", 66);
    assertUnchanged();
  }

  @Test
  void anIdStoredAsAShortOrAByteMayBeSetToItsOwnBsonValue() {
    getServerDatabase(0, getDatabaseName()).transaction(() -> {
      getServerDatabase(0, getDatabaseName()).newDocument("doc").set("_id", (short) 5).set("tag", "short").save();
      getServerDatabase(0, getDatabaseName()).newDocument("doc").set("_id", (byte) 6).set("tag", "byte").save();
    });

    // the translator answers both as int32, so a client that sends the _id back sends an int32
    assertThat(collection.find(new Document("tag", "short")).first().get("_id")).isEqualTo(5);
    collection.updateOne(new Document("tag", "short"), Document.parse("{$set: {_id: 5, a: 2}}"));
    collection.updateOne(new Document("tag", "byte"), Document.parse("{$set: {_id: 6, a: 2}}"));
    assertThat(collection.find(new Document("tag", "short")).first().get("a")).isEqualTo(2);
    assertThat(collection.find(new Document("tag", "byte")).first().get("a")).isEqualTo(2);
    // the _id is set to the value it has: the stored one is left as it is, not rewritten as the int32 the client sent
    assertThat(storedId("short")).isEqualTo((short) 5);
    assertThat(storedId("byte")).isEqualTo((byte) 6);

    // a change of the BSON type is still refused
    final MongoWriteException refused = catchThrowableOfType(MongoWriteException.class,
        () -> collection.updateOne(new Document("tag", "short"), Document.parse("{$set: {_id: {$numberLong: '5'}}}")));
    assertThat(refused).isNotNull();
    assertThat(refused.getError().getCode()).isEqualTo(66);
  }

  @Test
  void anIdStoredAsADecimalMayBeSetToTheBsonValueItIsReadAs() {
    // 40 digits: beyond a Decimal128, the translator answers it as a double
    final BigDecimal wide = new BigDecimal("1234567890123456789012345678901234567891");
    final BigDecimal decimal = new BigDecimal("7.25");
    getServerDatabase(0, getDatabaseName()).transaction(() -> {
      getServerDatabase(0, getDatabaseName()).newDocument("doc").set("_id", wide).set("tag", "wide").save();
      getServerDatabase(0, getDatabaseName()).newDocument("doc").set("_id", decimal).set("tag", "decimal").save();
    });

    for (final String tag : new String[] { "wide", "decimal" }) {
      // a client that sends the _id back sends what it read
      final Object read = collection.find(new Document("tag", tag)).first().get("_id");
      collection.updateOne(new Document("tag", tag), new Document("$set", new Document("_id", read).append("a", 2)));
      assertThat(collection.find(new Document("tag", tag)).first().get("a")).as(tag).isEqualTo(2);
    }
    assertThat(collection.find(new Document("tag", "wide")).first().get("_id")).isInstanceOf(Double.class);
    // the stored _id keeps every digit: it is not rewritten as the double the client sent
    assertThat(storedId("wide")).isEqualTo(wide);
    assertThat(storedId("decimal")).isEqualTo(decimal);

    // a change of the BSON type is still refused
    final MongoWriteException refused = catchThrowableOfType(MongoWriteException.class,
        () -> collection.updateOne(new Document("tag", "decimal"), Document.parse("{$set: {_id: 7.25}}")));
    assertThat(refused).isNotNull();
    assertThat(refused.getError().getCode()).isEqualTo(66);
  }

  @Test
  void twoLongIdsThatRoundToTheSameDoubleAreNotTheSameId() {
    // 2^53 and 2^53 + 1: one double, two values
    final long stored = 9007199254740992L;
    collection.insertOne(new Document("_id", stored).append("tag", "big"));

    final MongoWriteException set = catchThrowableOfType(MongoWriteException.class,
        () -> collection.updateOne(new Document("tag", "big"), new Document("$set", new Document("_id", stored + 1).append("a", 2))));
    assertThat(set).isNotNull();
    assertThat(set.getError().getCode()).isEqualTo(66);

    final MongoWriteException replaced = catchThrowableOfType(MongoWriteException.class,
        () -> collection.replaceOne(new Document("tag", "big"), new Document("_id", stored + 1).append("tag", "big")));
    assertThat(replaced).isNotNull();
    assertThat(replaced.getError().getCode()).isEqualTo(66);

    // refused whole: neither the _id nor the other field of the $set was written
    assertThat(collection.find(new Document("tag", "big")).first().get("_id")).isEqualTo(stored);
    assertThat(collection.find(new Document("tag", "big")).first().containsKey("a")).isFalse();

    // its own value is still accepted
    collection.updateOne(new Document("tag", "big"), new Document("$set", new Document("_id", stored).append("a", 2)));
    assertThat(collection.find(new Document("tag", "big")).first().get("a")).isEqualTo(2);
    assertThat(storedId("big")).isEqualTo(stored);
  }

  @Test
  void anIdStoredAsAFloatMayBeSetToTheDoubleItIsReadAs() {
    getServerDatabase(0, getDatabaseName()).transaction(
        () -> getServerDatabase(0, getDatabaseName()).newDocument("doc").set("_id", 1.1f).set("tag", "float").save());

    // the translator answers 1.1, not the 1.100000023841858 the float widens to: the client sends that back
    final Object read = collection.find(new Document("tag", "float")).first().get("_id");
    assertThat(read).isEqualTo(1.1d);
    collection.updateOne(new Document("tag", "float"), new Document("$set", new Document("_id", read).append("a", 2)));
    assertThat(collection.find(new Document("tag", "float")).first().get("a")).isEqualTo(2);
    assertThat(storedId("float")).isEqualTo(1.1f);
  }

  private Object storedId(final String tag) {
    try (final ResultSet rows = getServerDatabase(0, getDatabaseName()).query("sql", "select from doc where tag = ?", tag)) {
      return rows.next().getProperty("_id");
    }
  }

  @Test
  void aReplacementMayGiveTheIdAsAnotherNumberTypeOfTheSameValue() {
    collection.replaceOne(new Document("_id", 1), Document.parse("{_id: 1.0, a: 3}"));

    assertThat(collection.countDocuments()).isEqualTo(1);
    assertThat(collection.find().first().get("a")).isEqualTo(3);
  }

  private void assertRefused(final String update, final int code) {
    final MongoWriteException refused = catchThrowableOfType(MongoWriteException.class,
        () -> collection.updateOne(new Document("_id", 1), Document.parse(update)));

    assertThat(refused).as(update).isNotNull();
    assertThat(refused.getError().getCode()).as(update).isEqualTo(code);
  }

  private void assertUnchanged() {
    assertThat(collection.find().first().toJson()).isEqualTo(Document.parse(STORED).toJson());
  }
}
