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
import com.mongodb.MongoExecutionTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoCollection;
import org.bson.BsonRegularExpression;
import org.bson.Document;
import org.bson.types.BSONTimestamp;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Three answers that differ from MongoDB 7.0: {@code $type: 'regex'} (or 11) never selected a stored regular expression, a pattern
 * that can match the empty string, with the {@code m} option, did not select the empty string ({@code ^} does not match in the empty
 * input in java under MULTILINE, and does in PCRE), and a sort over a field that holds two regular expressions failed with an uncoded
 * error ("can't compare"). The expectations are the answers of mongod 7.0.14, or follow from the PCRE rules it applies.
 */
class MongoRegexTypeAndMultilineTest extends BaseMongoServerTest {
  private MongoClient client;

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

  @Test
  void typeRegexSelectsAStoredRegularExpression() {
    final MongoCollection<Document> c = client.getDatabase(getDatabaseName()).getCollection("types");
    c.insertMany(List.of(
        new Document("_id", 1).append("r", Pattern.compile("a", Pattern.CASE_INSENSITIVE)),
        new Document("_id", 2).append("r", "a"),
        new Document("_id", 3).append("o", new Document("r", Pattern.compile("^b"))),
        new Document("_id", 4).append("r", List.of(Pattern.compile("x"), 1))));

    assertThat(ids(c, "{r: {$type: 'regex'}}")).containsExactly(1, 4);
    assertThat(ids(c, "{r: {$type: 11}}")).containsExactly(1, 4);
    assertThat(ids(c, "{'o.r': {$type: 'regex'}}")).containsExactly(3);
    assertThat(ids(c, "{r: {$type: ['string', 'regex']}}")).containsExactly(1, 2, 4);
    assertThat(ids(c, "{r: {$not: {$type: 'regex'}}}")).containsExactly(2, 3);
  }

  @Test
  void aMultilinePatternSelectsTheEmptyString() {
    final MongoCollection<Document> c = linesCollection();

    assertThat(ids(c, "{a: {$regex: '^$'}}")).containsExactly(1, 3);
    assertThat(ids(c, "{a: {$regex: '^$', $options: 'm'}}")).containsExactly(1, 3);
    assertThat(ids(c, "{a: {$regex: '^$', $options: 'im'}}")).containsExactly(1, 3);
    assertThat(ids(c, "{a: {$not: {$regex: '^$', $options: 'm'}}}")).containsExactly(2, 4);
    assertThat(ids(c, "{a: {$regex: '^y', $options: 'm'}}")).containsExactly(4);
    assertThat(ids(c, "{a: {$regex: '^', $options: 'm'}}")).containsExactly(1, 2, 3, 4);
    assertThat(ids(c, "{a: {$in: [{$regex: '^$', $options: 'm'}]}}")).containsExactly(1, 3);
  }

  @Test
  void theOtherOptionsOfAMultilinePatternStillApplyToTheEmptyString() {
    final MongoCollection<Document> c = linesCollection();

    assertThat(ids(c, "{a: {$regex: '^$', $options: 'ms'}}")).containsExactly(1, 3);
    // x: the white space and the comment of the pattern are not part of it
    assertThat(ids(c, "{a: {$regex: '^ $ # the empty line', $options: 'mx'}}")).containsExactly(1, 3);
    assertThat(ids(c, "{a: {$regex: '^ $', $options: 'm'}}")).isEmpty();
    assertThat(ids(c, "{a: {$regex: '^.$', $options: 'ms'}}")).containsExactly(2, 3, 4);
  }

  @Test
  void aMultilinePatternThatNeedsACharacterDoesNotSelectTheEmptyString() {
    final MongoCollection<Document> c = linesCollection();

    assertThat(ids(c, "{a: {$regex: '^a', $options: 'm'}}")).isEmpty();
    assertThat(ids(c, "{a: {$regex: '^x', $options: 'm'}}")).containsExactly(2, 4);
    assertThat(ids(c, "{a: {$regex: 'x$', $options: 'm'}}")).containsExactly(2, 4);
    assertThat(ids(c, "{a: {$not: {$regex: '^x', $options: 'm'}}}")).containsExactly(1, 3);
  }

  /** The empty input is searched within the regular expression budget of the command, as every other value is (issue #12595). */
  @Test
  void aMultilinePatternThatBacktracksWithoutReadingIsRefusedOnTheEmptyString() {
    // only the empty string, so that the search of the empty input is the one that answers
    final MongoCollection<Document> c = client.getDatabase(getDatabaseName()).getCollection("empty");
    c.insertOne(Document.parse("{_id: 1, a: ''}"));
    // 2^28 ways to match nothing before the 'b' that is never there, seconds of work in which no deadline can fire because no
    // character is read: the pattern is refused by its shape. Run outside the budget it would end, late, with no document
    final String pattern = "\\A" + "(?:\\A|\\A)".repeat(28) + "b";
    final Document filter = new Document("a", new Document("$regex", pattern).append("$options", "m"));

    assertThatThrownBy(() -> c.find(filter).into(new ArrayList<>())).isInstanceOf(MongoExecutionTimeoutException.class)
        .satisfies(e -> assertThat(((MongoException) e).getCode()).isEqualTo(50));
  }

  @Test
  void storedRegularExpressionsAreSortedByPatternThenOptions() {
    final MongoCollection<Document> c = client.getDatabase(getDatabaseName()).getCollection("sorted");
    c.insertMany(List.of(
        new Document("_id", 1).append("a", Pattern.compile("b")),
        new Document("_id", 2).append("a", Pattern.compile("a", Pattern.CASE_INSENSITIVE)),
        new Document("_id", 3).append("a", Pattern.compile("a")),
        new Document("_id", 4).append("a", 5),
        new Document("_id", 5).append("a", new ObjectId("000000000000000000000001")),
        new Document("_id", 6).append("a", new BSONTimestamp(1, 2)),
        new Document("_id", 7).append("a", new BSONTimestamp(1, 1)),
        // the same options in another order are the same value: _id breaks the tie
        new Document("_id", 8).append("a", new BsonRegularExpression("a", "im")),
        new Document("_id", 9).append("a", new BsonRegularExpression("a", "mi"))));

    assertThat(sortedIds(c, 1)).containsExactly(4, 5, 7, 6, 3, 2, 8, 9, 1);
    assertThat(sortedIds(c, -1)).containsExactly(1, 8, 9, 2, 3, 6, 7, 5, 4);
  }

  private MongoCollection<Document> linesCollection() {
    final MongoCollection<Document> c = client.getDatabase(getDatabaseName()).getCollection("lines");
    c.insertMany(List.of(Document.parse("{_id: 1, a: ''}"), Document.parse("{_id: 2, a: 'x'}"), Document.parse("{_id: 3, a: '\\n'}"),
        Document.parse("{_id: 4, a: 'x\\ny'}")));
    return c;
  }

  private static List<Integer> sortedIds(final MongoCollection<Document> c, final int direction) {
    final List<Integer> ids = new ArrayList<>();
    for (final Document d : c.find().sort(new Document("a", direction).append("_id", 1)))
      ids.add(d.getInteger("_id"));
    return ids;
  }

  private static List<Integer> ids(final MongoCollection<Document> c, final String filter) {
    final List<Integer> ids = new ArrayList<>();
    for (final Document d : c.find(Document.parse(filter)).sort(new Document("_id", 1)))
      ids.add(d.getInteger("_id"));
    assertThat(c.countDocuments(Document.parse(filter))).as(filter).isEqualTo(ids.size());
    return ids;
  }
}
