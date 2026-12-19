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
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * The {@code $match} of a {@code $facet} branch selects as a top-level one does, which is as MongoDB 7.0 does: it was run by the
 * library's own matcher, and {@code {a: {}}} selected every document. Every expectation is the answer of mongod 7.0.14.
 */
class MongoFacetBranchMatchTest extends BaseMongoServerTest {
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
    collection.insertMany(List.of(Document.parse("{_id: 1, a: {}}"), Document.parse("{_id: 2, a: null}"), Document.parse("{_id: 3, a: 7}"),
        Document.parse("{_id: 4}"), Document.parse("{_id: 5, a: [[1], 2]}")));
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
  void theBranchesOfAFacetSelectAsATopLevelMatchDoes() {
    final Document answer = collection.aggregate(List.of(Document.parse("{$facet: {" //
        + "f1: [{$match: {a: {}}}, {$project: {_id: 1}}], f2: [{$match: {a: null}}, {$project: {_id: 1}}],"
        + "f3: [{$match: {'a.0.0': 1}}, {$project: {_id: 1}}], c: [{$match: {a: {$gt: 5}}}, {$count: 'n'}],"
        + "all: [{$sort: {_id: -1}}, {$limit: 2}, {$project: {_id: 1}}]}}"))).first();

    assertThat(answer.get("f1")).isEqualTo(List.of(Document.parse("{_id: 1}")));
    assertThat(answer.get("f2")).isEqualTo(List.of(Document.parse("{_id: 2}"), Document.parse("{_id: 4}")));
    assertThat(answer.get("f3")).isEqualTo(List.of(Document.parse("{_id: 5}")));
    assertThat(answer.get("c")).isEqualTo(List.of(Document.parse("{n: 1}")));
    assertThat(answer.get("all")).isEqualTo(List.of(Document.parse("{_id: 5}"), Document.parse("{_id: 4}")));
  }

  @Test
  void aFacetSeesTheDocumentsTheStagesBeforeItAnswer() {
    final Document answer = collection.aggregate(List.of(Document.parse("{$limit: 3}"),
        Document.parse("{$facet: {f1: [{$match: {a: {}}}, {$project: {_id: 1}}], n: [{$count: 'n'}]}}"))).first();

    assertThat(answer.get("f1")).isEqualTo(List.of(Document.parse("{_id: 1}")));
    assertThat(answer.get("n")).isEqualTo(List.of(Document.parse("{n: 3}")));
  }

  @Test
  void aMalformedMatchInABranchIsRefused() {
    final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class,
        () -> collection.aggregate(List.of(Document.parse("{$facet: {f1: [{$match: {$bogus: 1}}]}}"))).first());

    assertThat(refused).isNotNull();
    assertThat(refused.getErrorCode()).isEqualTo(2);
    // refused when the pipeline is parsed, as a top-level one is, not while it runs
    assertThat(refused.getErrorMessage()).doesNotContain("PlanExecutor");

    final MongoCommandException top = catchThrowableOfType(MongoCommandException.class,
        () -> collection.aggregate(List.of(Document.parse("{$match: {$bogus: 1}}"))).first());
    assertThat(refused.getErrorMessage()).isEqualTo(top.getErrorMessage());

    // after a stage that holds the collection as well, and in a branch that is not the first
    final MongoCommandException later = catchThrowableOfType(MongoCommandException.class, () -> collection.aggregate(
        List.of(Document.parse("{$sort: {_id: 1}}"), Document.parse("{$facet: {f1: [], f2: [{$limit: 1}, {$match: {a: {$bogus: 1}}}]}}"))).first());
    assertThat(later).isNotNull();
    assertThat(later.getErrorCode()).isEqualTo(2);
    assertThat(later.getErrorMessage()).doesNotContain("PlanExecutor");
  }

  @Test
  void anEmptyBranchAnswersEveryDocumentThatReachesTheFacet() {
    final Document answer = collection.aggregate(
        List.of(Document.parse("{$facet: {all: [], f1: [{$match: {a: {}}}], none: [{$match: {a: 'x'}}]}}"))).first();

    assertThat(answer.keySet()).containsExactly("all", "f1", "none");
    assertThat(answer.getList("all", Document.class)).extracting(d -> d.get("_id")).containsExactlyInAnyOrder(1, 2, 3, 4, 5);
    assertThat(answer.getList("f1", Document.class)).extracting(d -> d.get("_id")).containsExactly(1);
    assertThat(answer.getList("none", Document.class)).isEmpty();
  }

  @Test
  void aFacetOverNoDocumentStillAnswersOneDocument() {
    final List<Document> answer = collection.aggregate(
            List.of(Document.parse("{$match: {_id: 99}}"), Document.parse("{$facet: {all: [], f1: [{$match: {a: {}}}]}}")))
        .into(new ArrayList<>());

    assertThat(answer).containsExactly(Document.parse("{all: [], f1: []}"));
  }

  /**
   * Every branch reads the documents as they reached the stage: the library's {@code $addFields} writes a nested field into the
   * sub-document it is given, which the branches would share.
   */
  @Test
  void aBranchDoesNotSeeWhatAnotherBranchWroteIntoADocument() {
    final Document answer = collection.aggregate(List.of(Document.parse("{$match: {_id: 1}}"), Document.parse("{$facet: {" //
        + "written: [{$addFields: {a: {x: 1}}}], read: [{$match: {a: {}}}], nested: [{$facet: {w: [{$addFields: {a: {y: 2}}}], r: []}}]}}"))).first();

    assertThat(answer.get("written")).isEqualTo(List.of(Document.parse("{_id: 1, a: {x: 1}}")));
    assertThat(answer.get("read")).isEqualTo(List.of(Document.parse("{_id: 1, a: {}}")));
    assertThat(answer.get("nested")).isEqualTo(List.of(Document.parse("{w: [{_id: 1, a: {y: 2}}], r: [{_id: 1, a: {}}]}")));
  }

  /**
   * The {@code $sort} of a branch orders as a top-level one does (issue #15099): an array by its smallest element, a missing value as
   * null. A malformed one is refused when the pipeline is parsed, with the error of the stage.
   */
  @Test
  void theSortOfABranchOrdersAsATopLevelSortDoes() {
    final List<Object> top = new ArrayList<>();
    for (final Document d : collection.aggregate(List.of(Document.parse("{$sort: {a: 1, _id: 1}}"))))
      top.add(d.get("_id"));

    final Document answer = collection.aggregate(List.of(Document.parse("{$facet: {s: [{$sort: {a: 1, _id: 1}}, {$project: {_id: 1}}]}}")))
        .first();

    assertThat(answer.getList("s", Document.class)).extracting(d -> d.get("_id")).isEqualTo(top).containsExactly(2, 4, 5, 3, 1);

    final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class,
        () -> collection.aggregate(List.of(Document.parse("{$facet: {f1: [], s: [{$limit: 2}, {$sort: {a: 0}}]}}"))).first());
    assertThat(refused).isNotNull();
    assertThat(refused.getErrorCode()).isEqualTo(15975);
    assertThat(refused.getErrorMessage()).doesNotContain("PlanExecutor");
  }

  @Test
  void theStagesAfterAFacetReadItsAnswer() {
    final List<Document> answer = collection.aggregate(List.of(Document.parse("{$facet: {" //
            + "f1: [{$match: {a: {}}}, {$project: {_id: 1}}], f2: [{$match: {a: null}}, {$sort: {_id: -1}}, {$project: {_id: 1}}]}}"),
        Document.parse("{$unwind: '$f2'}"), Document.parse("{$match: {'f2._id': 4}}"))).into(new ArrayList<>());

    assertThat(answer).containsExactly(Document.parse("{f1: [{_id: 1}], f2: {_id: 4}}"));
  }
}
