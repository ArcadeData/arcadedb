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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A stage answers the value its expression computed, and a variable of the {@code let} of a {@code $lookup} is read as the value it
 * was bound to (issue #15687). The bundled library evaluated a computed document a second time, field by field, and a variable that
 * holds a string starting with {@code $} again when it was read: a string of the data like {@code '$t'} was answered as the value of
 * {@code t}, and one like {@code '$$foo'} failed the command with "undefined variable". Each expectation is what mongod answers.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue15687MongoSingleEvaluationTest extends BaseMongoServerTest {
  private static final String ONE = "{$match: {_id: 1}}";
  private static final String TWO = "{$match: {_id: 2}}";

  private MongoClient   client;
  private MongoDatabase mongoDatabase;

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
    mongoDatabase = client.getDatabase(getDatabaseName());
    mongoDatabase.getCollection("docs").insertMany(List.of(//
        Document.parse("{_id: 1, docs: [{k: '$t', n: 1}], s: '$t', t: 9, sub: {a: 1, b: 2}}"),//
        Document.parse("{_id: 2, docs: [{k: '$$foo', n: {deep: '$t', list: ['$t', {q: '$$foo'}]}}], s: '$$foo', t: 10}")));
    mongoDatabase.getCollection("other").insertMany(List.of(Document.parse("{_id: 7, k: '$t', t: 3}")));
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
  void aProjectAnswersTheDocumentItComputed() {
    assertThat(run(ONE, "{$project: {x: {$arrayElemAt: ['$docs', 0]}}}")).containsExactly(Document.parse("{_id: 1, x: {k: '$t', n: 1}}"));
    assertThat(run(ONE, "{$project: {_id: 0, x: '$docs'}}")).containsExactly(Document.parse("{x: [{k: '$t', n: 1}]}"));
  }

  @Test
  void anAddFieldsAnswersTheDocumentItComputed() {
    assertThat(run(ONE, "{$addFields: {x: {$arrayElemAt: ['$docs', 0]}}}", "{$project: {x: 1}}")).containsExactly(
        Document.parse("{_id: 1, x: {k: '$t', n: 1}}"));
  }

  @Test
  void aReplaceRootAnswersTheDocumentItComputed() {
    assertThat(run(ONE, "{$replaceRoot: {newRoot: {$arrayElemAt: ['$docs', 0]}}}")).containsExactly(Document.parse("{k: '$t', n: 1}"));
  }

  @Test
  void aGroupTellsItsKeysApartByTheDocumentItComputed() {
    assertThat(run(ONE, "{$group: {_id: {$arrayElemAt: ['$docs', 0]}}}")).containsExactly(Document.parse("{_id: {k: '$t', n: 1}}"));
    assertThat(run(ONE, "{$sortByCount: {$arrayElemAt: ['$docs', 0]}}")).containsExactly(
        Document.parse("{_id: {k: '$t', n: 1}, count: 1}"));
  }

  @Test
  void aVariableOfALookupIsReadAsTheValueItWasBoundTo() {
    assertThat(run(ONE, "{$lookup: {from: 'other', let: {v: '$s'}, pipeline: [{$project: {_id: 0, got: '$$v'}}], as: 'o'}}",
        "{$project: {o: 1}}")).containsExactly(Document.parse("{_id: 1, o: [{got: '$t'}]}"));
  }

  @Test
  void aStringThatReadsAsAVariableIsNoUndefinedVariable() {
    final Document element = Document.parse("{k: '$$foo', n: {deep: '$t', list: ['$t', {q: '$$foo'}]}}");
    assertThat(run(TWO, "{$project: {_id: 0, x: {$arrayElemAt: ['$docs', 0]}}}")).containsExactly(new Document("x", element));
    assertThat(run(TWO, "{$addFields: {x: {$arrayElemAt: ['$docs', 0]}}}", "{$project: {_id: 0, x: 1}}")).containsExactly(
        new Document("x", element));
    assertThat(run(TWO, "{$replaceRoot: {newRoot: {$arrayElemAt: ['$docs', 0]}}}")).containsExactly(element);
    assertThat(run(TWO, "{$group: {_id: {$arrayElemAt: ['$docs', 0]}}}")).containsExactly(new Document("_id", element));
    assertThat(run(TWO, "{$lookup: {from: 'other', let: {v: '$s'}, pipeline: [{$project: {_id: 0, got: '$$v'}}], as: 'o'}}",
        "{$project: {_id: 0, o: 1}}")).containsExactly(Document.parse("{o: [{got: '$$foo'}]}"));
  }

  @Test
  void aNestedDocumentKeepsTheStringsItHolds() {
    assertThat(run(TWO, "{$project: {_id: 0, x: {$arrayElemAt: ['$docs.n', 0]}}}")).containsExactly(
        Document.parse("{x: {deep: '$t', list: ['$t', {q: '$$foo'}]}}"));
    // a document written in the stage holds expressions, each evaluated once
    assertThat(run(ONE, "{$project: {_id: 0, x: {first: {$arrayElemAt: ['$docs', 0]}, deep: {s: '$s', t: '$t'}}}}")).containsExactly(
        Document.parse("{x: {first: {k: '$t', n: 1}, deep: {s: '$t', t: 9}}}"));
    assertThat(run(ONE, "{$addFields: {x: {first: {$arrayElemAt: ['$docs', 0]}, deep: {s: '$s', t: '$t'}}}}", "{$project: {_id: 0, x: 1}}"))
        .containsExactly(Document.parse("{x: {first: {k: '$t', n: 1}, deep: {s: '$t', t: 9}}}"));
  }

  @Test
  void theAccumulatorsOfAGroupAndOfABucketTakeTheDocumentAsItIs() {
    assertThat(run("{$group: {_id: null, all: {$push: {$arrayElemAt: ['$docs', 0]}}, first: {$first: {$arrayElemAt: ['$docs', 0]}}, "
        + "last: {$last: '$s'}, total: {$sum: '$t'}}}")).containsExactly(Document.parse(
        "{_id: null, all: [{k: '$t', n: 1}, {k: '$$foo', n: {deep: '$t', list: ['$t', {q: '$$foo'}]}}], first: {k: '$t', n: 1}, "
            + "last: '$$foo', total: 19}"));
    assertThat(run("{$bucket: {groupBy: '$t', boundaries: [0, 10, 20], output: {all: {$push: {$arrayElemAt: ['$docs', 0]}}, n: {$sum: 1}}}}"))
        .containsExactly(Document.parse("{_id: 0, all: [{k: '$t', n: 1}], n: 1}"),
            Document.parse("{_id: 10, all: [{k: '$$foo', n: {deep: '$t', list: ['$t', {q: '$$foo'}]}}], n: 1}"));
  }

  @Test
  void theBranchesOfAFacetAnswerTheDocumentsTheyComputed() {
    assertThat(run(ONE, "{$facet: {p: [{$project: {_id: 0, x: {$arrayElemAt: ['$docs', 0]}}}], "
        + "r: [{$replaceRoot: {newRoot: {$arrayElemAt: ['$docs', 0]}}}], g: [{$group: {_id: {$arrayElemAt: ['$docs', 0]}}}], "
        + "n: [{$facet: {a: [{$addFields: {x: {$arrayElemAt: ['$docs', 0]}}}, {$project: {_id: 0, x: 1}}]}}]}}")).containsExactly(
        Document.parse("{p: [{x: {k: '$t', n: 1}}], r: [{k: '$t', n: 1}], g: [{_id: {k: '$t', n: 1}}], n: [{a: [{x: {k: '$t', n: 1}}]}]}"));
  }

  @Test
  void theStagesOfThePipelineOfALookupAnswerTheDocumentsTheyComputed() {
    // a variable that holds a document, read whole and through a path
    assertThat(run(ONE, "{$lookup: {from: 'other', let: {d: {$arrayElemAt: ['$docs', 0]}}, "
        + "pipeline: [{$project: {_id: 0, got: '$$d', key: '$$d.k', own: '$k'}}], as: 'o'}}", "{$project: {_id: 0, o: 1}}")).containsExactly(
        Document.parse("{o: [{got: {k: '$t', n: 1}, key: '$t', own: '$t'}]}"));
    // the stages of the sub-pipeline: the documents here are the ones of the collection that is joined
    assertThat(run(ONE, "{$lookup: {from: 'docs', pipeline: [{$match: {_id: 2}}, {$replaceRoot: {newRoot: {$arrayElemAt: ['$docs', 0]}}}, "
        + "{$addFields: {copy: '$n'}}, {$group: {_id: '$copy', k: {$first: '$k'}}}], as: 'o'}}", "{$project: {_id: 0, o: 1}}"))
        .containsExactly(Document.parse("{o: [{_id: {deep: '$t', list: ['$t', {q: '$$foo'}]}, k: '$$foo'}]}"));
    // a lookup in the pipeline of a lookup, and a $facet in it
    assertThat(run(ONE, "{$lookup: {from: 'other', let: {v: '$s'}, pipeline: [{$lookup: {from: 'docs', let: {w: '$$v', mine: '$k'}, "
        + "pipeline: [{$match: {_id: 2}}, {$facet: {f: [{$project: {_id: 0, outer: '$$w', inner: '$$mine', s: '$s'}}]}}], as: 'in'}}, "
        + "{$project: {_id: 0, in: 1}}], as: 'o'}}", "{$project: {_id: 0, o: 1}}")).containsExactly(
        Document.parse("{o: [{in: [{f: [{outer: '$t', inner: '$t', s: '$$foo'}]}]}]}"));
  }

  @Test
  void aVariableOfALookupKeepsItsScope() {
    // an $expr of a $match reads the variable, the rest of the query is a value to compare with
    assertThat(run(ONE, "{$lookup: {from: 'other', let: {v: '$s'}, pipeline: [{$match: {$expr: {$eq: ['$k', '$$v']}}}, "
        + "{$project: {_id: 1}}], as: 'o'}}", "{$project: {_id: 0, o: 1}}")).containsExactly(Document.parse("{o: [{_id: 7}]}"));
    assertThat(run(ONE, "{$lookup: {from: 'other', let: {v: '$s'}, pipeline: [{$match: {k: '$$v'}}], as: 'o'}}", "{$project: {_id: 0, o: 1}}"))
        .containsExactly(Document.parse("{o: []}"));
    // a $literal is a value, and the variable an operator binds under the same name hides the one of the lookup
    assertThat(run(ONE, "{$lookup: {from: 'other', let: {v: '$s'}, pipeline: [{$project: {_id: 0, l: {$literal: '$$v'}, "
        + "m: {$map: {input: [1, 2], as: 'v', in: {$add: ['$$v', 1]}}}, c: {$concat: ['<', '$$v', '>']}}}], as: 'o'}}",
        "{$project: {_id: 0, o: 1}}")).containsExactly(Document.parse("{o: [{l: '$$v', m: [2, 3], c: '<$t>'}]}"));
    // the variable of a nested lookup hides the one of the lookup it is in, and a variable with no value is a missing one
    assertThat(run(ONE, "{$lookup: {from: 'other', let: {v: '$s', none: '$nope'}, pipeline: [{$lookup: {from: 'other', let: {v: '$t'}, "
        + "pipeline: [{$project: {_id: 0, got: '$$v'}}], as: 'in'}}, {$project: {_id: 0, in: 1, got: '$$v', none: '$$none'}}], as: 'o'}}",
        "{$project: {_id: 0, o: 1}}")).containsExactly(Document.parse("{o: [{in: [{got: 3}], got: '$t'}]}"));
  }

  /** The library keeps the variables in the documents, and lost them at the first stage that answers documents of its own. */
  @Test
  void aVariableOfALookupIsReadAfterAStageThatAnswersDocumentsOfItsOwn() {
    final String lookup = "{$lookup: {from: 'other', let: {v: '$s'}, pipeline: [%s, {$addFields: {got: '$$v'}}], as: 'o'}}";
    final String[][] cases = {//
        { "{$project: {k: 1}}", "{_id: 7, k: '$t', got: '$t'}" },//
        { "{$group: {_id: null, n: {$sum: 1}}}", "{_id: null, n: 1, got: '$t'}" },//
        { "{$count: 'n'}", "{n: 1, got: '$t'}" },//
        { "{$replaceRoot: {newRoot: {a: '$t'}}}", "{a: 3, got: '$t'}" },//
        { "{$sortByCount: '$k'}", "{_id: '$t', count: 1, got: '$t'}" },//
        // the documents a branch answers hold no variable
        { "{$facet: {f: [{$limit: 1}]}}", "{f: [{_id: 7, k: '$t', t: 3}], got: '$t'}" } };
    for (final String[] stage : cases)
      assertThat(run(ONE, lookup.formatted(stage[0]), "{$project: {_id: 0, o: 1}}")).as(stage[0]).containsExactly(
          new Document("o", List.of(Document.parse(stage[1]))));

    // the pipeline of a nested lookup answers the document its variable holds, which is the one the outer pipeline still reads
    assertThat(run(ONE, "{$lookup: {from: 'other', let: {v: '$s'}, pipeline: [{$lookup: {from: 'other', let: {v: '$$ROOT'}, "
        + "pipeline: [{$replaceRoot: {newRoot: '$$v'}}, {$addFields: {inner: '$$v.k'}}, {$project: {_id: 1, inner: 1}}], as: 'in'}}, "
        + "{$project: {_id: 0, in: 1, got: '$$v'}}], as: 'o'}}", "{$project: {_id: 0, o: 1}}")).containsExactly(
        Document.parse("{o: [{in: [{_id: 7, inner: '$t'}], got: '$t'}]}"));
  }

  @Test
  void aMatchExpressionThatAnswersADocumentIsTrue() {
    assertThat(run("{$match: {$expr: {$arrayElemAt: ['$docs', 0]}}}", "{$project: {_id: 1}}")).containsExactly(Document.parse("{_id: 1}"),
        Document.parse("{_id: 2}"));
    assertThat(run("{$facet: {f: [{$match: {$expr: {$arrayElemAt: ['$docs', 0]}}}, {$project: {_id: 1}}]}}")).containsExactly(
        Document.parse("{f: [{_id: 1}, {_id: 2}]}"));
    // the $match of the pipeline of a lookup is tested by the library
    assertThat(run(ONE, "{$lookup: {from: 'docs', pipeline: [{$match: {$expr: {$arrayElemAt: ['$docs', 0]}}}, {$project: {_id: 1}}], as: 'o'}}",
        "{$project: {_id: 0, o: 1}}")).containsExactly(Document.parse("{o: [{_id: 1}, {_id: 2}]}"));
    assertThat(run("{$match: {$expr: {$eq: ['$s', {$literal: '$t'}]}}}", "{$project: {_id: 1}}")).containsExactly(Document.parse("{_id: 1}"));
    assertThat(run("{$match: {$expr: '$nope'}}")).isEmpty();
  }

  @Test
  void aMissingValueIsStillLeftOut() {
    assertThat(run(ONE, "{$project: {x: '$nope', y: {$arrayElemAt: ['$docs', 5]}, z: {a: '$t', b: '$nope'}, n: null}}")).containsExactly(
        Document.parse("{_id: 1, z: {a: 9}, n: null}"));
    // a document written among the arguments of an operator
    assertThat(run(ONE, "{$project: {_id: 0, x: {$cond: [true, {a: '$nope', b: '$t', c: {d: '$nope'}}, {}]}, y: {$cond: [false, 1, {a: '$nope'}]}}}"))
        .containsExactly(Document.parse("{x: {b: 9, c: {}}, y: {}}"));
    assertThat(run(ONE, "{$replaceRoot: {newRoot: {$mergeObjects: [{a: '$nope', s: '$s'}, {$arrayElemAt: ['$docs', 0]}]}}}")).containsExactly(
        Document.parse("{s: '$t', k: '$t', n: 1}"));
    assertThat(run(ONE, "{$addFields: {t: '$nope', x: '$nope'}}", "{$project: {docs: 0, sub: 0}}")).containsExactly(
        Document.parse("{_id: 1, s: '$t'}"));
    assertThat(run(ONE, "{$group: {_id: '$nope', all: {$push: '$nope'}, first: {$first: '$nope'}}}")).containsExactly(
        Document.parse("{_id: null, all: [], first: null}"));
  }

  @Test
  void theStagesStillAnswerWhatTheyAnsweredOverPlainData() {
    assertThat(run("{$project: {t: 1, twice: {$multiply: ['$t', 2]}, c: 'x', root: '$$ROOT.t', a: '$sub.a'}}")).containsExactly(
        Document.parse("{_id: 1, t: 9, twice: 18, c: 'x', root: 9, a: 1}"), Document.parse("{_id: 2, t: 10, twice: 20, c: 'x', root: 10}"));
    assertThat(run(ONE, "{$project: {docs: 0, 'sub.a': 0}}")).containsExactly(Document.parse("{_id: 1, s: '$t', t: 9, sub: {b: 2}}"));
    // a document written in an $addFields is merged into the one that is there
    assertThat(run(ONE, "{$addFields: {sub: {c: '$t'}, fresh: {d: {$add: ['$t', 1]}}, t: 'new'}}", "{$project: {_id: 0, docs: 0, s: 0}}"))
        .containsExactly(Document.parse("{t: 'new', sub: {a: 1, b: 2, c: 9}, fresh: {d: 10}}"));
    assertThat(run(ONE, "{$replaceRoot: {newRoot: '$sub'}}")).containsExactly(Document.parse("{a: 1, b: 2}"));
    assertThat(run(ONE, "{$replaceRoot: {newRoot: {id: '$_id', whole: '$$ROOT.sub'}}}")).containsExactly(
        Document.parse("{id: 1, whole: {a: 1, b: 2}}"));
    assertThat(run("{$group: {_id: {big: {$gt: ['$t', 9]}}, n: {$sum: 1}, max: {$max: '$t'}}}")).containsExactly(
        Document.parse("{_id: {big: false}, n: 1, max: 9}"), Document.parse("{_id: {big: true}, n: 1, max: 10}"));
  }

  /** The documents an {@code $addFields} reads are not changed by it: the next branch of a {@code $facet} reads them as they were. */
  @Test
  void anAddFieldsLeavesTheDocumentsItReadsAsTheyWere() {
    assertThat(run(ONE, "{$facet: {w: [{$addFields: {sub: {c: 1}}}, {$project: {_id: 0, sub: 1}}], r: [{$project: {_id: 0, sub: 1}}]}}"))
        .containsExactly(Document.parse("{w: [{sub: {a: 1, b: 2, c: 1}}], r: [{sub: {a: 1, b: 2}}]}"));
  }

  @Test
  void theRefusalsAreTheOnesTheyWere() {
    assertThatThrownBy(() -> run("{$project: {x: {$divide: ['$t', 0]}}}")).isInstanceOfSatisfying(MongoCommandException.class, e -> {
      assertThat(e.getErrorCode()).isEqualTo(16608);
      assertThat(e.getErrorMessage()).startsWith("Invalid $project :: caused by :: ");
    });
    assertThatThrownBy(() -> run("{$addFields: {x: {$divide: ['$t', 0]}}}")).isInstanceOfSatisfying(MongoCommandException.class, e -> {
      assertThat(e.getErrorCode()).isEqualTo(16608);
      assertThat(e.getErrorMessage()).startsWith("PlanExecutor error during aggregation :: caused by :: ");
    });
    assertThatThrownBy(() -> run("{$replaceRoot: {newRoot: '$t'}}")).isInstanceOfSatisfying(MongoCommandException.class, e -> {
      assertThat(e.getErrorCode()).isEqualTo(40228);
      assertThat(e.getErrorMessage()).contains("'newRoot' expression must evaluate to an object, but resulting value was: 9");
    });
    assertThatThrownBy(() -> run("{$replaceRoot: {newRoot: '$nope'}}")).isInstanceOfSatisfying(MongoCommandException.class,
        e -> assertThat(e.getErrorCode()).isEqualTo(40228));
    assertThatThrownBy(() -> run("{$project: {x: '$$nope'}}")).isInstanceOfSatisfying(MongoCommandException.class,
        e -> assertThat(e.getErrorCode()).isEqualTo(17276));
    assertThatThrownBy(() -> run("{$project: {x: {$nope: 1}}}")).isInstanceOfSatisfying(MongoCommandException.class,
        e -> assertThat(e.getErrorCode()).isEqualTo(168));
    assertThatThrownBy(() -> run("{$lookup: {from: 'other', let: {v: '$s'}, pipeline: [{$project: {x: '$$w'}}], as: 'o'}}"))
        .isInstanceOfSatisfying(MongoCommandException.class, e -> {
          assertThat(e.getErrorCode()).isEqualTo(17276);
          assertThat(e.getErrorMessage()).contains("Use of undefined variable: w");
        });
    assertThatThrownBy(() -> run("{$lookup: {from: 'other', pipeline: [{$nope: 1}], as: 'o'}}")).isInstanceOfSatisfying(
        MongoCommandException.class, e -> assertThat(e.getErrorCode()).isEqualTo(40324));
  }

  private List<Document> run(final String... stages) {
    final List<Document> pipeline = new ArrayList<>();
    for (final String stage : stages)
      pipeline.add(Document.parse(stage));
    return mongoDatabase.getCollection("docs").aggregate(pipeline).into(new ArrayList<>());
  }
}
