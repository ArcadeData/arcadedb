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
import org.bson.BsonRegularExpression;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The stages of an aggregation that group ({@code $group}, {@code $sortByCount}, {@code $bucket}) tell two keys apart as MongoDB does:
 * an array is the list of its elements, not one of them. The stages were run by the library, whose comparator takes an array for its
 * smallest element, so {@code [2, 9]} was counted in the group of {@code 2} and its own group was lost (issue #15638).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class MongoAggregateGroupTest extends BaseMongoServerTest {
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
    collection.insertMany(List.of(Document.parse("{_id: 1, a: [3, 1], m: ['a', [2]]}"), Document.parse("{_id: 2, a: 2, m: [{}, 5]}"),
        Document.parse("{_id: 3, a: null, m: [{}, []]}"), Document.parse("{_id: 4, m: [7, [0, 9]]}"), Document.parse("{_id: 5, a: 'x'}"),
        Document.parse("{_id: 6, a: []}"), Document.parse("{_id: 7, a: [[1], 5]}"), Document.parse("{_id: 8, a: true}"),
        Document.parse("{_id: 9, a: {k: 1}}"), Document.parse("{_id: 10, a: [2, 9]}")));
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
  void anArrayIsAGroupOfItsOwn() {
    final Map<Object, List<Integer>> groups = groupsOf("{$group: {_id: '$a', n: {$sum: 1}, ids: {$push: '$_id'}}}");

    // null and a missing value are one group, every other value of the fixture is one of its own
    assertThat(groups).hasSize(9);
    assertThat(groups.get(List.of(3, 1))).containsExactly(1);
    assertThat(groups.get(List.of(List.of(1), 5))).containsExactly(7);
    assertThat(groups.get(2)).containsExactly(2);
    assertThat(groups.get(List.of(2, 9))).containsExactly(10);
    assertThat(groups.get(null)).containsExactly(3, 4);
    assertThat(groups.get(List.of())).containsExactly(6);
    assertThat(groups.get("x")).containsExactly(5);
    assertThat(groups.get(true)).containsExactly(8);
    assertThat(groups.get(new Document("k", 1))).containsExactly(9);
  }

  @Test
  void equalKeysAreOneGroup() {
    reset("{_id: 1, a: 2}", "{_id: 2, a: 2.0}", "{_id: 3, a: [1, 2]}", "{_id: 4, a: [1.0, 2]}", "{_id: 5, a: [2, 1]}",
        "{_id: 6, a: {k: [1]}}", "{_id: 7, a: {k: [1]}}", "{_id: 8, a: {k: 1}}", "{_id: 9, a: [1]}", "{_id: 10, a: [null]}", "{_id: 11, a: []}");
    collection.insertOne(new Document("_id", 12).append("a", Decimal128.parse("2.00")));

    assertThat(groupsOf("{$group: {_id: '$a', ids: {$push: '$_id'}}}").values()).containsExactlyInAnyOrder(List.of(1, 2, 12), List.of(3, 4),
        List.of(5), List.of(6, 7), List.of(8), List.of(9), List.of(10), List.of(11));
  }

  @Test
  void anArrayInsideACompoundKeyIsComparedWhole() {
    final Map<Object, List<Integer>> groups = groupsOf("{$group: {_id: {a: '$a'}, ids: {$push: '$_id'}}}");

    assertThat(groups.get(new Document("a", 2))).containsExactly(2);
    assertThat(groups.get(new Document("a", List.of(2, 9)))).containsExactly(10);
    assertThat(groups.get(new Document("a", List.of(3, 1)))).containsExactly(1);
    assertThat(groups.get(new Document("a", List.of(List.of(1), 5)))).containsExactly(7);
  }

  @Test
  void aKeyComputedAsASetIsAnArray() {
    reset("{_id: 1, a: [1, 2]}", "{_id: 2, a: [1, 2]}", "{_id: 3, a: [1, 3]}", "{_id: 4, a: [1]}");

    assertThat(groupsOf("{$group: {_id: {$setUnion: ['$a', []]}, ids: {$push: '$_id'}}}").values()).containsExactlyInAnyOrder(List.of(1, 2),
        List.of(3), List.of(4));
    assertThat(groupsOf("{$group: {_id: {s: {$setUnion: ['$a', []]}}, ids: {$push: '$_id'}}}").values()).containsExactlyInAnyOrder(
        List.of(1, 2), List.of(3), List.of(4));
  }

  @Test
  void aSortOnAFieldComputedAsASetPlacesItAsAnArray() {
    reset("{_id: 1, a: [5, 7]}", "{_id: 2, a: [1, 9]}", "{_id: 3, a: [3]}");

    assertThat(ids("{$project: {s: {$setUnion: ['$a', []]}}}", "{$sort: {s: 1}}")).containsExactly(2, 3, 1);
    assertThat(ids("{$project: {s: {$setUnion: ['$a', []]}}}", "{$sort: {s: -1}}")).containsExactly(2, 1, 3);
  }

  @Test
  void regularExpressionsAreGroupedByPatternAndOptions() {
    reset("{_id: 1, a: 1}");
    collection.insertMany(List.of(new Document("_id", 2).append("a", new BsonRegularExpression("x", "i")),
        new Document("_id", 3).append("a", new BsonRegularExpression("x", "i")), new Document("_id", 4).append("a", new BsonRegularExpression("x")),
        new Document("_id", 5).append("a", new BsonRegularExpression("y"))));

    assertThat(groupsOf("{$group: {_id: '$a', ids: {$push: '$_id'}}}").values()).containsExactlyInAnyOrder(List.of(1), List.of(2, 3), List.of(4),
        List.of(5));
  }

  @Test
  void everyAccumulatorAnswersForItsOwnGroup() {
    reset("{_id: 1, a: [2, 9], v: 4}", "{_id: 2, a: 2, v: 10}", "{_id: 3, a: [2, 9], v: 8}");

    final List<Document> groups = aggregate("{$group: {_id: '$a', sum: {$sum: '$v'}, avg: {$avg: '$v'}, min: {$min: '$v'}, max: {$max: '$v'},"
        + " first: {$first: '$v'}, last: {$last: '$v'}, all: {$push: '$v'}}}");

    assertThat(groups).containsExactlyInAnyOrder(
        Document.parse("{_id: [2, 9], sum: 12, avg: 6.0, min: 4, max: 8, first: 4, last: 8, all: [4, 8]}"),
        Document.parse("{_id: 2, sum: 10, avg: 10.0, min: 10, max: 10, first: 10, last: 10, all: [10]}"));
    assertThat(groups.getFirst().keySet()).containsExactly("_id", "sum", "avg", "min", "max", "first", "last", "all");
  }

  @Test
  void aGroupBetweenOtherStagesAndInAFacetKeepsItsKeysApart() {
    assertThat(aggregate("{$match: {_id: {$in: [2, 10]}}}", "{$project: {k: '$a'}}", "{$group: {_id: '$k', n: {$sum: 1}}}", "{$sort: {n: 1}}",
        "{$limit: 5}")).containsExactlyInAnyOrder(Document.parse("{_id: 2, n: 1}"), Document.parse("{_id: [2, 9], n: 1}"));

    final Document facets = aggregate("{$facet: {g: [{$group: {_id: '$a'}}], s: [{$sortByCount: '$a'}], c: [{$count: 'n'}]}}").getFirst();
    assertThat(facets.getList("g", Document.class)).hasSize(9);
    assertThat(facets.getList("s", Document.class)).hasSize(9);
    assertThat(facets.getList("c", Document.class)).containsExactly(new Document("n", 10));
  }

  @Test
  void aSortByCountCountsEveryArrayOnItsOwn() {
    reset("{_id: 1, a: 2}", "{_id: 2, a: [2, 9]}", "{_id: 3, a: [2, 9]}", "{_id: 4, a: [2, 9]}", "{_id: 5, a: 2}", "{_id: 6, a: 'x'}");

    assertThat(aggregate("{$sortByCount: '$a'}")).containsExactly(Document.parse("{_id: [2, 9], count: 3}"), Document.parse("{_id: 2, count: 2}"),
        Document.parse("{_id: 'x', count: 1}"));
  }

  @Test
  void aBucketTakesNoArrayForOneOfItsElements() {
    // an array is above every number, and null and a missing value below
    assertThat(aggregate("{$bucket: {groupBy: '$a', boundaries: [0, 2, 5], default: 'other', output: {ids: {$push: '$_id'}}}}")).containsExactly(
        Document.parse("{_id: 2, ids: [2]}"), Document.parse("{_id: 'other', ids: [1, 3, 4, 5, 6, 7, 8, 9, 10]}"));

    assertThatThrownBy(() -> aggregate("{$match: {_id: 10}}", "{$bucket: {groupBy: '$a', boundaries: [0, 5]}}")).isInstanceOfSatisfying(
        MongoCommandException.class, e -> assertThat(e.getErrorCode()).isEqualTo(40066));
  }

  @Test
  void aBucketPlacesAValueFromItsLowerBoundaryUpToTheNext() {
    reset("{_id: 1, a: 0}", "{_id: 2, a: 1.5}", "{_id: 3, a: 2}", "{_id: 4, a: 4}", "{_id: 5, a: 5}", "{_id: 6, a: -1}");

    assertThat(aggregate("{$bucket: {groupBy: '$a', boundaries: [0, 2, 5], default: -100}}")).containsExactly(
        Document.parse("{_id: -100, count: 2}"), Document.parse("{_id: 0, count: 2}"), Document.parse("{_id: 2, count: 2}"));
  }

  @Test
  void theBoundariesOfABucketAreOrderedAsItsValuesArePlaced() {
    assertRefused("docs", "{$bucket: {groupBy: '$a', boundaries: [[2, 0], [1, 9]], default: 'other'}}", 40194);
    assertRefused("docs", "{$bucket: {groupBy: '$a', boundaries: [[1, 1], [2, 2]], default: [1, 5, 0]}}", 40199);
    assertRefused("docs", "{$bucket: {groupBy: '$a', boundaries: [0, 5], default: 'other', output: {n: {$none: 1}}}}", 15952);

    assertThat(aggregate("{$bucket: {groupBy: '$a', boundaries: [[1, 1], [2, 2], [4, 4]], default: 'other', output: {ids: {$push: '$_id'}}}}")).containsExactly(
        Document.parse("{_id: 'other', ids: [2, 3, 4, 5, 6, 7, 8, 9]}"), Document.parse("{_id: [2, 2], ids: [1, 10]}"));
  }

  @Test
  void aSetGatheredInAnArrayIsReadByPositionAsAnArray() {
    reset("{_id: 1, a: [{x: 5}]}", "{_id: 2, a: [{x: 1}]}", "{_id: 3, a: [{x: 3}]}");
    final String gather = "{$group: {_id: '$_id', arr: {$push: {$setUnion: ['$a', []]}}}}";

    assertThat(ids(gather, "{$sort: {'arr.0.x': 1}}")).containsExactly(2, 3, 1);
    assertThat(ids(gather, "{$match: {'arr.0.x': 3}}")).containsExactly(3);
  }

  @Test
  void aMalformedGroupIsRefusedWhetherOrNotTheCollectionExists() {
    for (final String name : new String[] { "docs", "nothing" }) {
      assertRefused(name, "{$group: {n: {$sum: 1}}}", 15955);
      assertRefused(name, "{$group: {_id: '$a', n: {$none: 1}}}", 15952);
      assertRefused(name, "{$group: {_id: '$a', n: {$sum: 1, $avg: 1}}}", 40238);
      assertRefused(name, "{$facet: {f: [{$group: {n: {$sum: 1}}}]}}", 15955);
      assertRefused(name, "{$bucket: {groupBy: '$a', boundaries: [1]}}", 40192);
    }
  }

  @Test
  void aGroupOverNoDocumentsAnswersNoGroup() {
    assertThat(client.getDatabase(getDatabaseName()).getCollection("nothing").aggregate(List.of(Document.parse("{$group: {_id: '$a'}}")))
        .first()).isNull();
    assertThat(aggregate("{$match: {_id: -1}}", "{$group: {_id: null, n: {$sum: 1}}}")).isEmpty();
  }

  @Test
  void aMatchOnAFieldComputedAsASetReadsItAsAnArray() {
    reset("{_id: 1, a: [5, 7]}", "{_id: 2, a: [1, 9]}");
    assertThat(ids("{$project: {s: {$setUnion: ['$a', []]}}}", "{$match: {s: 5}}")).containsExactly(1);
    assertThat(ids("{$project: {s: {$setUnion: ['$a', []]}}}", "{$match: {s: {$size: 2}}}", "{$sort: {_id: 1}}")).containsExactly(1, 2);
  }

  private void assertRefused(final String name, final String stage, final int code) {
    assertThatThrownBy(() -> client.getDatabase(getDatabaseName()).getCollection(name).aggregate(List.of(Document.parse(stage))).first()).as(
        name + " " + stage).isInstanceOfSatisfying(MongoCommandException.class, e -> {
      assertThat(e.getErrorCode()).isEqualTo(code);
      // refused when the pipeline is parsed, not by the plan that runs it
      assertThat(e.getErrorMessage()).doesNotContain("PlanExecutor");
    });
  }

  private void reset(final String... documents) {
    collection.deleteMany(new Document());
    for (final String document : documents)
      collection.insertOne(Document.parse(document));
  }

  private List<Document> aggregate(final String... stages) {
    final List<Document> pipeline = new ArrayList<>();
    for (final String stage : stages)
      pipeline.add(Document.parse(stage));
    return collection.aggregate(pipeline).into(new ArrayList<>());
  }

  private List<Integer> ids(final String... stages) {
    final List<Integer> ids = new ArrayList<>();
    for (final Document document : aggregate(stages))
      ids.add(document.getInteger("_id"));
    return ids;
  }

  /** The {@code ids} of every group by its key, which no two groups may share. */
  private Map<Object, List<Integer>> groupsOf(final String stage) {
    final Map<Object, List<Integer>> groups = new HashMap<>();
    for (final Document group : aggregate(stage))
      assertThat(groups.put(group.get("_id"), group.getList("ids", Integer.class))).isNull();
    return groups;
  }
}
