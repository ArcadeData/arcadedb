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
 * {@code $map}, {@code $filter} and {@code $reduce} read the elements of a computed input, and the accumulator, as the values they
 * are (issue #15635): the bundled library evaluated each of them a second time, so a string of the data that starts with {@code $}
 * was answered as the value of the path it reads as ({@code '$t'} as the value of {@code t}), and one that reads as a variable
 * ({@code '$$foo'}) failed the command with "undefined variable". Each expectation is what mongod answers.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15635MongoComputedElementTest extends BaseMongoServerTest {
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
    collection.insertMany(List.of(//
        Document.parse("{_id: 1, arr: ['$t'], t: 9, tags: ['$5 off', 'new', '$$foo'], docs: [{k: '$t', n: 1}, {k: 'x', n: 2}], s: '$t'}"),
        Document.parse("{_id: 2, arr: [1, 2, 3], t: 10, tags: [], docs: [{k: 'y', n: 5}], s: 'z'}"),//
        Document.parse("{_id: 3, arr: null, t: 1}")));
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
  void aFilterAnswersAnElementThatReadsAsAPath() {
    assertThat(run("{$project: {f: {$filter: {input: '$arr', cond: true}}}}")).containsExactly(Document.parse("{_id: 1, f: ['$t']}"),
        Document.parse("{_id: 2, f: [1, 2, 3]}"), Document.parse("{_id: 3, f: null}"));
    assertThat(run("{$match: {_id: 1}}", "{$project: {_id: 0, f: {$filter: {input: '$tags', as: 'tag', cond: {$ne: ['$$tag', 'new']}}}}}"))
        .containsExactly(Document.parse("{f: ['$5 off', '$$foo']}"));
  }

  @Test
  void aMapAnswersAnElementThatReadsAsAPath() {
    assertThat(run("{$project: {m: {$map: {input: '$arr', in: '$$this'}}}}")).containsExactly(Document.parse("{_id: 1, m: ['$t']}"),
        Document.parse("{_id: 2, m: [1, 2, 3]}"), Document.parse("{_id: 3, m: null}"));
    assertThat(run("{$match: {_id: 1}}", "{$addFields: {m: {$map: {input: '$tags', as: 'tag', in: {$concat: ['<', '$$tag', '>']}}}}}",
        "{$project: {_id: 0, m: 1}}")).containsExactly(Document.parse("{m: ['<$5 off>', '<new>', '<$$foo>']}"));
  }

  @Test
  void anElementThatReadsAsAVariableIsNoUndefinedVariable() {
    assertThat(run("{$match: {_id: 1}}", "{$project: {_id: 0, m: {$map: {input: '$tags', in: '$$this'}}}}")).containsExactly(
        Document.parse("{m: ['$5 off', 'new', '$$foo']}"));
  }

  @Test
  void aReduceCarriesAnAccumulatorThatReadsAsAPath() {
    assertThat(run("{$match: {_id: 1}}",
        "{$project: {_id: 0, r: {$reduce: {input: '$tags', initialValue: '$s', in: {$concat: ['$$value', '|', '$$this']}}}}}")).containsExactly(
        Document.parse("{r: '$t|$5 off|new|$$foo'}"));
    assertThat(run("{$project: {r: {$reduce: {input: '$arr', initialValue: '$s', in: '$$value'}}}}")).containsExactly(
        Document.parse("{_id: 1, r: '$t'}"), Document.parse("{_id: 2, r: 'z'}"), Document.parse("{_id: 3, r: null}"));
  }

  @Test
  void aDocumentElementKeepsTheStringsItHolds() {
    assertThat(run("{$match: {_id: 1}}", "{$project: {_id: 0, m: {$map: {input: '$docs', as: 'd', in: '$$d.k'}}}}")).containsExactly(
        Document.parse("{m: ['$t', 'x']}"));
    assertThat(run("{$match: {_id: 1}}", "{$project: {_id: 0, m: {$map: {input: '$docs', in: '$$this'}}}}")).containsExactly(
        Document.parse("{m: [{k: '$t', n: 1}, {k: 'x', n: 2}]}"));
    assertThat(run("{$match: {_id: 1}}", "{$project: {_id: 0, f: {$filter: {input: '$docs', as: 'd', cond: {$eq: ['$$d.k', {$literal: '$t'}]}}}}}"))
        .containsExactly(Document.parse("{f: [{k: '$t', n: 1}]}"));
  }

  @Test
  void theOperatorsOfAMatchExpressionAndOfAGroupReadValues() {
    final List<Integer> ids = new ArrayList<>();
    for (final Document d : run("{$match: {$expr: {$gt: [{$size: {$filter: {input: {$ifNull: ['$tags', []]}, cond: {$eq: ['$$this', {$literal: '$5 off'}]}}}}, 0]}}}"))
      ids.add(d.getInteger("_id"));
    assertThat(ids).containsExactly(1);

    assertThat(run("{$match: {_id: {$lt: 3}}}", "{$group: {_id: null, all: {$push: {$map: {input: '$arr', in: '$$this'}}}}}")).containsExactly(
        Document.parse("{_id: null, all: [['$t'], [1, 2, 3]]}"));
  }

  @Test
  void theOperatorsStillAnswerWhatTheyAnsweredOverPlainData() {
    assertThat(run("{$match: {_id: 2}}", "{$project: {_id: 0, m: {$map: {input: '$arr', as: 'x', in: {$add: ['$$x', '$t']}}}, "
        + "f: {$filter: {input: '$arr', cond: {$gte: ['$$this', 2]}}}, r: {$reduce: {input: '$arr', initialValue: 0, in: {$add: ['$$value', '$$this']}}}, "
        + "n: {$map: {input: '$docs', as: 'd', in: {$map: {input: '$arr', as: 'x', in: {$multiply: ['$$x', '$$d.n']}}}}}}}")).containsExactly(
        Document.parse("{m: [11, 12, 13], f: [2, 3], r: 6, n: [[5, 10, 15]]}"));
  }

  @Test
  void anInputThatIsNoArrayIsRefused() {
    assertThatThrownBy(() -> run("{$project: {m: {$map: {input: '$t', in: '$$this'}}}}")).isInstanceOfSatisfying(MongoCommandException.class,
        e -> assertThat(e.getErrorCode()).isEqualTo(16883));
    assertThatThrownBy(() -> run("{$project: {m: {$filter: {input: '$t', cond: true}}}}")).isInstanceOfSatisfying(MongoCommandException.class,
        e -> assertThat(e.getErrorCode()).isEqualTo(28651));
    assertThatThrownBy(() -> run("{$project: {m: {$reduce: {input: '$t', initialValue: 0, in: '$$this'}}}}")).isInstanceOfSatisfying(
        MongoCommandException.class, e -> assertThat(e.getErrorCode()).isEqualTo(40080));
  }

  private List<Document> run(final String... stages) {
    final List<Document> pipeline = new ArrayList<>();
    for (final String stage : stages)
      pipeline.add(Document.parse(stage));
    final List<Document> result = new ArrayList<>();
    for (final Document d : collection.aggregate(pipeline))
      result.add(d);
    return result;
  }
}
