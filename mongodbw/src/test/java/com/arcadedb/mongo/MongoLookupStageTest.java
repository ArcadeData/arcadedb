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
 * The {@code $lookup} stage of an aggregation reads the collection it names through the database wrapper. Every expectation is the
 * answer of a MongoDB 7.0 server to the same data and the same pipeline.
 * <p>
 * The stages that would write a collection ({@code $out}, {@code $merge}), the one that walks a graph ({@code $graphLookup}, which the
 * bundled library runs without a {@code startWith} and without a visited set) and the {@code renameCollection} command are refused
 * with the code {@code mongod} gives what it does not have, and change nothing.
 */
class MongoLookupStageTest extends BaseMongoServerTest {
  private static final int NOT_IMPLEMENTED   = 238;
  private static final int COMMAND_NOT_FOUND = 59;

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

    insert("orders", "{_id: 1, item: 'a'}", "{_id: 2, item: 'b'}", "{_id: 3, item: null}", "{_id: 4}", "{_id: 5, item: ['a', 'c']}");
    insert("inventory", "{_id: 1, sku: 'a', stock: 10}", "{_id: 2, sku: 'a', stock: 20}", "{_id: 3, sku: null, stock: 30}",
        "{_id: 4, stock: 40}", "{_id: 5, sku: 'c', stock: 50}");
    insert("tree", "{_id: 1, name: 'root', parent: null}", "{_id: 2, name: 'a', parent: 'root'}", "{_id: 3, name: 'b', parent: 'a'}",
        "{_id: 4, name: 'x', parent: 'zzz'}");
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
  void lookupJoinsOnLocalAndForeignField() {
    final List<Document> joined = aggregate("orders", "{$lookup: {from: 'inventory', localField: 'item', foreignField: 'sku', as: 'j'}}",
        "{$sort: {_id: 1}}");

    assertThat(joined).hasSize(5);
    assertThat(joinedIds(joined, "j")).containsExactly(List.of(1, 2), List.of(), List.of(3, 4), List.of(3, 4), List.of(1, 2, 5));
  }

  @Test
  void lookupWithAPipelineJoinsTheDocumentsItSelects() {
    final List<Document> joined = aggregate("orders", "{$lookup: {from: 'inventory', pipeline: [{$match: {sku: 'a'}}], as: 'j'}}",
        "{$sort: {_id: 1}}");

    assertThat(joinedIds(joined, "j")).hasSize(5).allSatisfy(ids -> assertThat(ids).containsExactly(1, 2));
  }

  @Test
  void lookupReplacesTheLocalFieldWhenItIsTheOutputField() {
    final List<Document> joined = aggregate("orders", "{$lookup: {from: 'inventory', localField: 'item', foreignField: 'sku', as: 'item'}}",
        "{$sort: {_id: 1}}");

    assertThat(joinedIds(joined, "item")).containsExactly(List.of(1, 2), List.of(), List.of(3, 4), List.of(3, 4), List.of(1, 2, 5));
  }

  @Test
  void lookupFromACollectionThatDoesNotExistJoinsNothing() {
    final List<Document> joined = aggregate("orders", "{$lookup: {from: 'nonexistent', localField: 'item', foreignField: 'sku', as: 'j'}}");

    assertThat(joined).hasSize(5).allSatisfy(document -> assertThat(document.get("j", List.class)).isEmpty());
  }

  /**
   * The walk of the bundled stage reads the field it follows from the document and not the {@code startWith} the pipeline gives, and
   * remembers no document it has visited: a document that names itself as its parent, or any cycle, would recurse until the stack of
   * the server ran out. The stage is refused, wherever it stands in the pipeline, whatever the data.
   */
  @Test
  void aStageThatWalksAGraphIsRefusedAndNeverRecurses() {
    mongoDatabase.getCollection("tree").insertOne(Document.parse("{_id: 5, name: 'loop', parent: 'loop'}"));
    final String graphLookup = "$graphLookup: {from: 'tree', startWith: '$parent', connectFromField: 'parent', connectToField: 'name', as: 'chain'}";

    for (final String[] pipeline : List.of(//
        new String[] { "{$match: {name: 'loop'}}", "{" + graphLookup + "}" }, //
        new String[] { "{$match: {name: 'b'}}", "{" + graphLookup + "}" }, //
        new String[] { "{$facet: {f: [{" + graphLookup + "}]}}" }, //
        new String[] { "{$lookup: {from: 'tree', as: 'j', pipeline: [{" + graphLookup + "}]}}" })) {
      assertThat(refusedWith("tree", pipeline)).as(String.join(", ", pipeline)).isEqualTo(NOT_IMPLEMENTED);
    }
    assertThat(mongoDatabase.getCollection("tree").countDocuments()).isEqualTo(5);
  }

  @Test
  void aStageThatWritesACollectionIsRefusedAndChangesNothing() {
    for (final String stage : List.of("{$out: 'copy'}", "{$merge: {into: 'copy'}}")) {
      assertThat(refusedWith("orders", stage)).as(stage).isEqualTo(NOT_IMPLEMENTED);
    }
    assertThat(getServerDatabase(0, getDatabaseName()).getSchema().existsType("copy")).isFalse();
    assertThat(mongoDatabase.getCollection("orders").countDocuments()).isEqualTo(5);
  }

  /** A stage nested in a {@code $facet} or in the pipeline of a {@code $lookup} is a stage of the pipeline as well. */
  @Test
  void aStageThatWritesACollectionIsRefusedInASubPipelineToo() {
    for (final String stage : List.of("{$facet: {f: [{$out: 'copy'}]}}", "{$facet: {f: [{$match: {_id: 1}}], g: [{$merge: {into: 'copy'}}]}}",
        "{$lookup: {from: 'inventory', as: 'j', pipeline: [{$out: 'copy'}]}}",
        "{$lookup: {from: 'inventory', as: 'j', pipeline: [{$match: {_id: 1}}, {$merge: {into: 'copy'}}]}}")) {
      assertThat(refusedWith("orders", stage)).as(stage).isEqualTo(NOT_IMPLEMENTED);
    }
    assertThat(getServerDatabase(0, getDatabaseName()).getSchema().existsType("copy")).isFalse();
    assertThat(mongoDatabase.getCollection("orders").countDocuments()).isEqualTo(5);
  }

  /** The refusal does not depend on the collection the pipeline runs over: a missing one is answered as an existing one is. */
  @Test
  void aStageThatIsNotSupportedIsRefusedTheSameOverAMissingCollection() {
    for (final String stage : List.of("{$out: 'copy'}", "{$merge: {into: 'copy'}}", "{$facet: {f: [{$out: 'copy'}]}}",
        "{$graphLookup: {from: 'tree', startWith: '$parent', connectFromField: 'parent', connectToField: 'name', as: 'chain'}}")) {
      assertThat(refusedWith("never_there", stage)).as(stage).isEqualTo(NOT_IMPLEMENTED);
    }
    assertThat(getServerDatabase(0, getDatabaseName()).getSchema().existsType("copy")).isFalse();
    assertThat(getServerDatabase(0, getDatabaseName()).getSchema().existsType("never_there")).isFalse();
  }

  @Test
  void renameCollectionIsRefusedWithoutDroppingTheTarget() {
    // the name of a command is not case sensitive
    for (final String name : List.of("renameCollection", "renamecollection", "RENAMECOLLECTION")) {
      assertThat(renameCode(name)).as(name).isEqualTo(NOT_IMPLEMENTED);
      assertThat(mongoDatabase.getCollection("orders").countDocuments()).as(name).isEqualTo(5);
      assertThat(mongoDatabase.getCollection("inventory").countDocuments()).as(name).isEqualTo(5);
    }
  }

  /**
   * The library finds a command by {@code String.equalsIgnoreCase}, which reads the dotless {@code i} (U+0131) and the dotted capital
   * (U+0130) as an {@code i}, and the long {@code s} (U+017F) as an {@code s}. A guard that lowercases the name and compares it does
   * not: the command passed it and reached the library, which dropped the target of a {@code renameCollection} before it failed to move
   * the source. A name that is not ASCII is no command of the server, and is refused before any command is looked for.
   */
  @Test
  void aCommandNameThatOnlyTheLibraryReadsAsACommandIsNotOne() {
    for (final String name : List.of("renameCollectıon", "renameCollectİon")) {
      assertThat(renameCode(name)).as(name).isEqualTo(COMMAND_NOT_FOUND);
      assertThat(mongoDatabase.getCollection("orders").countDocuments()).as(name).isEqualTo(5);
      assertThat(mongoDatabase.getCollection("inventory").countDocuments()).as(name).isEqualTo(5);
    }

    // the listing of the databases of the user, which the library answers for every database it holds when the guard lets it through
    final MongoCommandException listing = catchThrowableOfType(MongoCommandException.class,
        () -> client.getDatabase("admin").runCommand(new Document("listDatabaseſ", 1)));
    assertThat(listing).isNotNull();
    assertThat(listing.getErrorCode()).isEqualTo(COMMAND_NOT_FOUND);

    // and the same name on a database, where the command is looked for by the database
    final MongoCommandException insert = catchThrowableOfType(MongoCommandException.class,
        () -> mongoDatabase.runCommand(new Document("ınsert", "orders").append("documents", List.of(Document.parse("{_id: 99}")))));
    assertThat(insert).isNotNull();
    assertThat(insert.getErrorCode()).isEqualTo(COMMAND_NOT_FOUND);
    assertThat(mongoDatabase.getCollection("orders").countDocuments()).isEqualTo(5);
  }

  private void insert(final String collection, final String... documents) {
    mongoDatabase.createCollection(collection);
    final MongoCollection<Document> target = mongoDatabase.getCollection(collection);
    for (final String document : documents)
      target.insertOne(Document.parse(document));
  }

  /** The code a {@code renameCollection} of {@code orders} onto {@code inventory}, with the target dropped, is refused with: 0 when it ran. */
  private int renameCode(final String command) {
    final Document rename = new Document(command, getDatabaseName() + ".orders").append("to", getDatabaseName() + ".inventory")
        .append("dropTarget", true);
    final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class,
        () -> client.getDatabase("admin").runCommand(rename));
    return refused == null ? 0 : refused.getErrorCode();
  }

  /** The code the pipeline is refused with, or 0 when it answered. */
  private int refusedWith(final String collection, final String... stages) {
    final MongoCommandException refused = catchThrowableOfType(MongoCommandException.class, () -> aggregate(collection, stages));
    return refused == null ? 0 : refused.getErrorCode();
  }

  private List<Document> aggregate(final String collection, final String... stages) {
    final List<Document> pipeline = new ArrayList<>();
    for (final String stage : stages)
      pipeline.add(Document.parse(stage));
    return mongoDatabase.getCollection(collection).aggregate(pipeline).into(new ArrayList<>());
  }

  /** The {@code _id}s of the documents joined into {@code field}, in the order of the joined documents, one list per answered row. */
  private static List<List<Object>> joinedIds(final List<Document> rows, final String field) {
    final List<List<Object>> ids = new ArrayList<>();
    for (final Document row : rows) {
      final List<Object> rowIds = new ArrayList<>();
      for (final Document joined : row.getList(field, Document.class))
        rowIds.add(joined.get("_id"));
      ids.add(rowIds);
    }
    return ids;
  }
}
