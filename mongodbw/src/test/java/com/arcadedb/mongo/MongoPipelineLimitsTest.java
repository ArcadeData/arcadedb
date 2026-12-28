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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.utility.FileUtils;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.MongoServerError;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the stages and expressions of an aggregation build is held to the heap limits: the lists of {@code $range}, the documents of
 * a {@code $sample}, of a {@code $lookup} and of a sort inside one, and the values an {@code $addToSet} keeps.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class MongoPipelineLimitsTest {
  private static final String DB_PATH = "./target/databases/MongoPipelineLimitsTest";
  private static final int    RECORDS = 400;
  private static final long   CAP     = 100L;

  private Database               database;
  private MongoDBDatabaseWrapper wrapper;

  @BeforeEach
  void beginTest() {
    FileUtils.deleteRecursively(new File(DB_PATH));
    database = new DatabaseFactory(DB_PATH).create();
    database.command("sql", "CREATE DOCUMENT TYPE Item BUCKETS 1");
    database.command("sql", "CREATE DOCUMENT TYPE One BUCKETS 1");
    final String payload = "p".repeat(8 * 1024);
    database.transaction(() -> {
      for (int k = 1; k <= RECORDS; k++)
        database.newDocument("Item").set("k", k).set("same", "s").set("payload", payload).save();
      database.newDocument("One").set("k", 1).set("refs", new ArrayList<>(List.of("s", "s"))).save();
    });
    wrapper = new MongoDBDatabaseWrapper(database, null, null);
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, CAP);
  }

  @AfterEach
  void endTest() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
    if (database != null) {
      while (database.isTransactionActive())
        database.rollback();
      ((DatabaseInternal) database).getEmbedded().drop();
    }
  }

  @Test
  void aRangeLongerThanTheElementCapIsRefusedWhereverItIsWritten() {
    final Document huge = json("{$range: [0, 2000000000]}");
    assertOverCap("One", json("{$project: {n: {$size: {$range: [0, 2000000000]}}}}"));
    assertOverCap("One", json("{$addFields: {n: {$range: [2000000000, 0, -1]}}}"));
    assertOverCap("One", new Document("$group", new Document("_id", huge)));
    assertOverCap("One", new Document("$group", new Document("_id", null).append("l", new Document("$push", huge))));
    assertOverCap("One", new Document("$facet", new Document("f", List.of(new Document("$addFields", new Document("n", huge))))));
    assertOverCap("One", new Document("$match", new Document("$expr", new Document("$gt", List.of(new Document("$size", huge), 0)))));
    assertOverCap("One", new Document("$redact", new Document("$cond", List.of(new Document("$gt", List.of(new Document("$size", huge), 0)),
        "$$KEEP", "$$PRUNE"))));
    assertOverCap("One", new Document("$lookup", new Document("from", "One").append("as", "j")
        .append("pipeline", List.of(new Document("$addFields", new Document("n", huge))))));
    assertOverCap("One", new Document("$lookup", new Document("from", "One").append("as", "j").append("let", new Document("v", huge))
        .append("pipeline", List.of())));
    // the operand of a $literal of a $redact is a value: it is not evaluated as an expression afterwards
    assertThatThrownBy(() -> aggregate("One", new Document("$redact", new Document("$literal", new Document("x", huge))))).isInstanceOf(
        MongoServerError.class).hasMessageContaining("$redact");
  }

  @Test
  void theRangesEvaluatedForOneDocumentShareTheCap() {
    assertOverCap("One", json("{$project: {n: {$map: {input: {$range: [0, 10]}, in: {$range: [0, 60]}}}}}"));
    assertOverCap("One", json("{$addFields: {a: {$range: [0, 60]}}}"), json("{$addFields: {b: {$range: [0, 60]}}}"));
    assertOverCap("One", json("{$project: {n: {$reduce: {input: {$range: [0, 10]}, initialValue: 0, in: {$size: {$range: [0, 60]}}}}}}"));
  }

  @Test
  void aRangeThatStepsPastTheIntegersIsRefused() {
    for (final String range : List.of("[0, 2147483647, 1073741824]", "[0, -2147483648, -1073741825]"))
      assertThatThrownBy(() -> aggregate("One", json("{$project: {n: {$range: " + range + "}}}"))).isInstanceOf(MongoServerError.class)
          .hasMessageContaining("32-bit");
  }

  @Test
  void aRangeWithinTheCapIsAnsweredForEveryDocument() {
    // each document has a count of its own: 50 documents of 60 elements are far past the cap altogether
    final List<Document> answer = aggregate("Item", json("{$match: {k: {$lte: 50}}}"),
        json("{$project: {_id: 0, n: {$size: {$range: [0, 60]}}}}"));
    assertThat(answer).hasSize(50).allSatisfy(document -> assertThat(document.get("n")).isEqualTo(60));
    assertThat(aggregate("Item", json("{$match: {k: {$lte: 50}}}"), json("{$sort: {k: 1}}"),
        json("{$group: {_id: null, n: {$sum: {$size: {$range: [0, 60]}}}}}")).getFirst().get("n")).isEqualTo(3000);

    assertThat(aggregate("One", json("{$project: {_id: 0, r: {$range: [10, 0, -4]}}}"))).containsExactly(json("{r: [10, 6, 2]}"));
    assertThat(aggregate("One", json("{$project: {_id: 0, r: {$map: {input: {$range: [0, '$k']}, in: {$range: ['$$this', 2]}}}}}")))
        .containsExactly(json("{r: [[0, 1]]}"));
    assertThat(aggregate("One", json("{$project: {_id: 0, r: {$range: [0, {$size: '$refs'}]}}}"))).containsExactly(json("{r: [0, 1]}"));
    assertThat(aggregate("One", json("{$redact: {$cond: [{$eq: ['$k', 1]}, '$$KEEP', '$$PRUNE']}}"), json("{$project: {_id: 0, k: 1}}")))
        .containsExactly(json("{k: 1}"));
    assertThat(aggregate("One", json("{$lookup: {from: 'One', let: {m: {$range: [0, 3]}}, as: 'j', pipeline: "
        + "[{$project: {_id: 0, r: '$$m', s: {$range: [0, 2]}}}]}}"), json("{$project: {_id: 0, j: 1}}"))).containsExactly(
        json("{j: [{r: [0, 1, 2], s: [0, 1]}]}"));
  }

  @Test
  void aSampleLargerThanTheElementCapIsRefused() {
    assertOverCap("Item", json("{$sample: {size: 1000}}"), json("{$count: 'n'}"));

    // a small sample of a collection larger than the cap holds the sample only
    final List<Document> sample = aggregate("Item", json("{$sample: {size: 10}}"));
    assertThat(sample).hasSize(10);
    assertThat(sample.stream().map(document -> document.get("k")).distinct()).hasSize(10);
    assertThat(aggregate("Item", json("{$sample: {size: 0}}"))).isEmpty();
    assertThat(aggregate("One", json("{$sample: {size: 1000}}"))).hasSize(1);
  }

  @Test
  void theDocumentsALookupAttachesAreCounted() {
    // two values of the local field, each matching every document of the collection that is joined
    assertOverCap("One", json("{$lookup: {from: 'Item', localField: 'refs', foreignField: 'same', as: 'j'}}"), json("{$count: 'n'}"));
    assertOverCap("One", json("{$lookup: {from: 'Item', pipeline: [], as: 'j'}}"), json("{$count: 'n'}"));
    assertOverCap("One", json("{$lookup: {from: 'Item', pipeline: [{$sort: {k: 1}}, {$limit: 1}], as: 'j'}}"));

    assertThat(aggregate("One", json("{$lookup: {from: 'Item', localField: 'k', foreignField: 'k', as: 'j'}}"),
        json("{$project: {_id: 0, n: {$size: '$j'}}}"))).containsExactly(json("{n: 1}"));
    assertThat(aggregate("One", json("{$lookup: {from: 'Item', as: 'j', pipeline: [{$match: {k: {$lte: 5}}}, {$sort: {k: -1}},"
        + " {$limit: 1}, {$project: {_id: 0, k: 1}}]}}"), json("{$project: {_id: 0, j: 1}}"))).containsExactly(json("{j: [{k: 5}]}"));
  }

  @Test
  void theValuesAnAddToSetKeepsAreCounted() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);
    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);

    // the same value over and over is kept once
    assertThat(aggregate("Item", json("{$group: {_id: null, s: {$addToSet: '$payload'}}}"),
        json("{$project: {_id: 0, n: {$size: '$s'}}}"))).containsExactly(json("{n: 1}"));
    assertThatThrownBy(() -> aggregate("Item", json("{$group: {_id: null, s: {$addToSet: '$$ROOT'}}}"), json("{$count: 'n'}")))
        .hasRootCauseInstanceOf(HeapLimitExceededException.class);
    assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);
  }

  @Test
  void theArraysAConcatenationBuildsShareTheCap() {
    // thirty doublings, inside one expression and stage after stage
    assertOverCap("One", json("{$project: {n: {$size: {$reduce: {input: {$range: [0, 30]}, initialValue: [1],"
        + " in: {$concatArrays: ['$$value', '$$value']}}}}}}"));
    final Document[] doubling = new Document[31];
    doubling[0] = json("{$addFields: {l: [1]}}");
    for (int i = 1; i < doubling.length; i++)
      doubling[i] = json("{$addFields: {l: {$concatArrays: ['$l', '$l']}}}");
    assertOverCap("One", doubling);
    // one array taken several times by each element of a loop
    assertOverCap("One", json("{$addFields: {l: {$range: [0, 40]}}}"),
        json("{$project: {n: {$map: {input: [1, 2, 3], in: {$concatArrays: ['$l', [1]]}}}}}"));
  }

  @Test
  void anArrayBuiltOneElementAtATimeCostsWhatItHolds() {
    assertThat(aggregate("One", json("{$project: {_id: 0, n: {$size: {$reduce: {input: {$range: [0, 45]}, initialValue: [],"
        + " in: {$concatArrays: ['$$value', ['$$this']]}}}}}}"))).containsExactly(json("{n: 45}"));
    // every document has a count of its own
    assertThat(aggregate("Item", json("{$match: {k: {$lte: 20}}}"),
        json("{$project: {_id: 0, n: {$size: {$concatArrays: [{$range: [0, 20]}, {$range: [0, 20]}]}}}}"))).hasSize(20)
        .allSatisfy(document -> assertThat(document.get("n")).isEqualTo(40));
    assertThat(aggregate("One", json("{$lookup: {from: 'One', as: 'j', pipeline: [{$project: {_id: 0,"
        + " l: {$concatArrays: [[1], [2]]}}}]}}"), json("{$project: {_id: 0, l: {$concatArrays: ['$refs', [3]]}, j: 1}}")))
        .singleElement().satisfies(document -> {
          assertThat(document.get("l")).isEqualTo(List.of("s", "s", 3));
          assertThat(document.get("j")).isEqualTo(List.of(json("{l: [1, 2]}")));
        });
  }

  @Test
  void theTextsAConcatenationBuildsAreChargedToTheBudget() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);
    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);

    assertThatThrownBy(() -> aggregate("Item", json("{$limit: 1}"), json("{$project: {n: {$strLenCP: {$reduce: {input: {$range: [0, 30]},"
        + " initialValue: 'x', in: {$concat: ['$$value', '$$value']}}}}}}"))).hasStackTraceContaining("queryMaxHeapRAM");
    final Document[] doubling = new Document[31];
    doubling[0] = json("{$addFields: {s: 'x'}}");
    for (int i = 1; i < doubling.length; i++)
      doubling[i] = json("{$addFields: {s: {$concat: ['$s', '$s']}}}");
    assertThatThrownBy(() -> aggregate("One", doubling)).hasStackTraceContaining("queryMaxHeapRAM");
    assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);

    // the charge of one document is given back before the next one: 400 texts of 16KB are far past the budget altogether
    assertThat(aggregate("Item", json("{$project: {_id: 0, n: {$strLenCP: {$concat: ['$payload', '$payload']}}}}"),
        json("{$group: {_id: '$n', c: {$sum: 1}}}"))).containsExactly(json("{_id: 16384, c: 400}"));
    assertThat(QueryHeapBudget.getReservedBytes()).isLessThanOrEqualTo(baseline);
  }

  @Test
  void theConcatenationsAnswerAsTheyDo() {
    assertThat(aggregate("One", json("{$project: {_id: 0, a: {$concat: ['a', 'b']}, b: {$concat: ['a', '$nope']}, c: {$concat: []},"
        + " d: {$concat: {$literal: '$k'}}, e: {$concat: [{$literal: '$'}, {$literal: '$x'}]}, f: {$concatArrays: '$refs'},"
        + " g: {$concatArrays: [[1], null]}, h: {$concatArrays: []}, i: {$concatArrays: [['$k', 'z'], [[2]]]}}}"))).containsExactly(
        json("{a: 'ab', b: null, c: '', d: '$k', e: '$$x', f: ['s', 's'], g: null, h: [], i: [1, 'z', [2]]}"));
    assertThatThrownBy(() -> aggregate("One", json("{$project: {a: {$concat: ['a', 1]}}}"))).isInstanceOf(MongoServerError.class)
        .hasMessageContaining("$concat only supports strings");
    assertThatThrownBy(() -> aggregate("One", json("{$project: {a: {$concatArrays: ['a']}}}"))).isInstanceOf(MongoServerError.class)
        .hasMessageContaining("$concatArrays only supports arrays");
    assertThat(aggregate("One", json("{$project: {_id: 0, f: {$filter: {input: '$refs', cond: {$eq: ['$$this', 's']}}},"
        + " m: {$map: {input: '$refs', in: '$$ROOT.k'}}}}"))).containsExactly(json("{f: ['s', 's'], m: [1, 1]}"));
  }

  @Test
  @Timeout(120)
  void theCommandTimeoutStopsLoopsAndUnwinds() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, -1L);
    database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 500L);
    final Document range = json("{$addFields: {r: {$range: [0, 10000]}}}");

    assertTimedOut(range, json("{$project: {x: {$size: {$map: {input: '$r', as: 'a', in: {$size: {$map: {input: '$r', as: 'b', in: 1}}}}}}}}"));
    assertTimedOut(range, json("{$project: {x: {$reduce: {input: '$r', initialValue: 0, in: {$size: {$filter: {input: '$r', as: 'f',"
        + " cond: false}}}}}}}"));
    assertTimedOut(range, json("{$addFields: {a: '$r', b: '$r'}}"), json("{$unwind: '$r'}"), json("{$unwind: '$a'}"),
        json("{$unwind: '$b'}"), json("{$count: 'n'}"));
  }

  private void assertTimedOut(final Document... stages) {
    assertThatThrownBy(() -> aggregate("One", stages)).as("%s", List.of(stages)).isInstanceOfSatisfying(MongoServerError.class,
        e -> assertThat(e.getCode()).as(e.getMessage()).isEqualTo(50));
  }

  private void assertOverCap(final String collection, final Document... stages) {
    assertThatThrownBy(() -> aggregate(collection, stages)).as("%s", List.of(stages)).hasRootCauseInstanceOf(
        HeapLimitExceededException.class);
  }

  private static Document json(final String json) {
    return (Document) wire(org.bson.Document.parse(json));
  }

  /** A value of the driver as the wrapper receives it from the wire. */
  private static Object wire(final Object value) {
    if (value instanceof Map<?, ?> map) {
      final Document document = new Document();
      map.forEach((key, item) -> document.put((String) key, wire(item)));
      return document;
    }
    if (value instanceof List<?> list)
      return list.stream().map(MongoPipelineLimitsTest::wire).collect(Collectors.toList());
    return value;
  }

  @SuppressWarnings("unchecked")
  private List<Document> aggregate(final String collection, final Document... stages) {
    final Document reply = wrapper.handleCommand(null, "aggregate",
        new Document("aggregate", collection).append("pipeline", List.of(stages)).append("cursor", new Document()), null, null);
    return (List<Document>) ((Document) reply.get("cursor")).get("firstBatch");
  }
}
