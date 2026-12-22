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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An index definition a truncate keeps while the index is dropped (issue #14339) must come back as the same index after it was
 * written as text and read again: the text is all a crash leaves to rebuild from.
 */
class PendingIndexRebuildTest extends TestHelper {
  private static final String ENGLISH_ANALYZER = "org.apache.lucene.analysis.en.EnglishAnalyzer";
  private static final String KEYWORD_ANALYZER = "org.apache.lucene.analysis.core.KeywordAnalyzer";

  /**
   * The kinds a truncate cannot hold, each with its reason. None today: TRUNCATE TYPE drops and rebuilds every index the type
   * declares, whatever its kind.
   */
  private static final Map<Schema.INDEX_TYPE, String> NOT_HELD_BY_A_TRUNCATE = Map.of();

  record Case(String label, Schema.INDEX_TYPE kind, Consumer<Database> create) {
    @Override
    public String toString() {
      return label;
    }
  }

  static List<Case> definitions() {
    return List.of(//
        new Case("LSM_TREE unique", Schema.INDEX_TYPE.LSM_TREE, db -> {
          keyType(db);
          db.command("sql", "CREATE INDEX ON Doc (k) UNIQUE");
        }),//
        new Case("LSM_TREE not unique", Schema.INDEX_TYPE.LSM_TREE, db -> {
          keyType(db);
          db.command("sql", "CREATE INDEX ON Doc (k) NOTUNIQUE");
        }),//
        new Case("LSM_TREE null strategy ERROR", Schema.INDEX_TYPE.LSM_TREE, db -> {
          keyType(db);
          db.command("sql", "CREATE INDEX ON Doc (k) NOTUNIQUE NULL_STRATEGY ERROR");
        }),//
        new Case("LSM_TREE null strategy SKIP", Schema.INDEX_TYPE.LSM_TREE, db -> {
          keyType(db);
          db.command("sql", "CREATE INDEX ON Doc (k) NOTUNIQUE NULL_STRATEGY SKIP");
        }),//
        new Case("LSM_TREE null strategy INDEX", Schema.INDEX_TYPE.LSM_TREE, db -> {
          keyType(db);
          db.command("sql", "CREATE INDEX ON Doc (k) NOTUNIQUE NULL_STRATEGY INDEX");
        }),//
        new Case("LSM_TREE COLLATE CI", Schema.INDEX_TYPE.LSM_TREE, db -> {
          keyType(db);
          db.command("sql", "CREATE INDEX ON Doc (k COLLATE CI) UNIQUE");
        }),//
        new Case("LSM_TREE manual name", Schema.INDEX_TYPE.LSM_TREE, db -> {
          keyType(db);
          db.command("sql", "CREATE INDEX myIndex ON Doc (k) UNIQUE");
        }),//
        new Case("LSM_TREE non-default page size", Schema.INDEX_TYPE.LSM_TREE, db -> {
          keyType(db);
          db.getSchema().buildTypeIndex("Doc", new String[] { "k" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
              .withPageSize(131_072).create();
        }),//
        new Case("HASH", Schema.INDEX_TYPE.HASH, db -> {
          keyType(db);
          db.command("sql", "CREATE INDEX ON Doc (k) UNIQUE_HASH");
        }),//
        new Case("FULL_TEXT per-field analyzers, boosts, BM25", Schema.INDEX_TYPE.FULL_TEXT, db -> {
          db.command("sql", "CREATE DOCUMENT TYPE Doc");
          db.command("sql", "CREATE PROPERTY Doc.title STRING");
          db.command("sql", "CREATE PROPERTY Doc.body STRING");
          db.command("sql", "CREATE INDEX ON Doc (title, body) FULL_TEXT METADATA {"//
              + "\"analyzer\": \"" + ENGLISH_ANALYZER + "\", \"title_analyzer\": \"" + KEYWORD_ANALYZER + "\","//
              + " \"title_boost\": 3.0, \"body_boost\": 0.5, \"similarity\": \"BM25\", \"bm25_k1\": 1.5, \"bm25_b\": 0.5,"//
              + " \"allowLeadingWildcard\": true, \"defaultOperator\": \"AND\", \"fuzzyMaxExpansions\": 10}");
        }),//
        // the per-field keys of a property named ft_* start as the corpus counters do, and are settings all the same
        new Case("FULL_TEXT per-field settings of properties named ft_*", Schema.INDEX_TYPE.FULL_TEXT, db -> {
          db.command("sql", "CREATE DOCUMENT TYPE Doc");
          db.command("sql", "CREATE PROPERTY Doc.ft_title STRING");
          db.command("sql", "CREATE PROPERTY Doc.ft_body STRING");
          db.command("sql", "CREATE INDEX ON Doc (ft_title, ft_body) FULL_TEXT METADATA {"//
              + "\"analyzer\": \"" + ENGLISH_ANALYZER + "\", \"ft_title_analyzer\": \"" + KEYWORD_ANALYZER + "\","//
              + " \"ft_title_boost\": 3.0, \"ft_body_boost\": 0.5}");
        }),//
        new Case("GEOSPATIAL non-default precision",Schema.INDEX_TYPE.GEOSPATIAL, db -> {
          db.command("sql", "CREATE DOCUMENT TYPE Doc");
          db.command("sql", "CREATE PROPERTY Doc.coords STRING");
          db.command("sql", "CREATE INDEX ON Doc (coords) GEOSPATIAL METADATA {\"precision\": 7, \"tokenization\": \"FULL\"}");
        }),//
        new Case("LSM_VECTOR every setting changed", Schema.INDEX_TYPE.LSM_VECTOR, db -> {
          // INT8 encoding reads one byte per dimension, so the property is BINARY
          db.command("sql", "CREATE DOCUMENT TYPE Doc");
          db.command("sql", "CREATE PROPERTY Doc.code STRING");
          db.command("sql", "CREATE PROPERTY Doc.embedding BINARY");
          // locationCacheSize is left out: the setter refuses every value but its default (issues #5559, #5568)
          db.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {"//
              + "\"dimensions\": 8, \"similarity\": \"EUCLIDEAN\", \"quantization\": \"PRODUCT\", \"encoding\": \"INT8\","//
              + " \"maxConnections\": 24, \"beamWidth\": 150, \"efSearch\": 120, \"neighborOverflowFactor\": 1.4,"//
              + " \"alphaDiversityRelaxation\": 1.3, \"idPropertyName\": \"code\", \"graphBuildCacheSize\": 2000,"//
              + " \"mutationsBeforeRebuild\": 700, \"inactivityRebuildTimeoutMs\": 4000, \"storeVectorsInGraph\": true,"//
              + " \"addHierarchy\": false, \"pqSubspaces\": 2, \"pqClusters\": 128, \"pqCenterGlobally\": false,"//
              + " \"pqTrainingLimit\": 20000, \"fusedPQ\": true, \"rerankOversample\": 7}");
        }),//
        new Case("LSM_VECTOR sized on its first vector", Schema.INDEX_TYPE.LSM_VECTOR, db -> {
          vectorType(db);
          db.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {\"sizeOnFirstVector\": true}");
        }),//
        new Case("LSM_SPARSE_VECTOR", Schema.INDEX_TYPE.LSM_SPARSE_VECTOR, db -> {
          db.command("sql", "CREATE DOCUMENT TYPE Doc");
          db.command("sql", "CREATE PROPERTY Doc.dims ARRAY_OF_INTEGERS");
          db.command("sql", "CREATE PROPERTY Doc.weights ARRAY_OF_FLOATS");
          db.command("sql", "CREATE INDEX ON Doc (dims, weights) LSM_SPARSE_VECTOR METADATA"//
              + " {\"dimensions\": 128, \"modifier\": \"IDF\", \"weightQuantization\": \"FP16\", \"rescoreOversample\": 3}");
        }),//
        new Case("COLUMNAR with a hierarchy", Schema.INDEX_TYPE.COLUMNAR, db -> {
          db.command("sql", "CREATE VERTEX TYPE Tag");
          db.command("sql", "CREATE PROPERTY Tag.path STRING");
          db.command("sql", "CREATE EDGE TYPE ParentOf");
          db.command("sql", "CREATE DOCUMENT TYPE Doc");
          db.command("sql", "CREATE PROPERTY Doc.brand STRING");
          db.command("sql", "CREATE INDEX ON Doc (brand) COLUMNAR METADATA "//
              + "{\"hierarchy\":{\"vertexType\":\"Tag\",\"key\":\"path\",\"parentEdge\":\"ParentOf\"}, \"maxCardinality\": 500}");
        }));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("definitions")
  void aDefinitionReadBackCreatesTheSameIndex(final Case definition) {
    definition.create().accept(database);

    final TypeIndex before = onlyIndexOfDoc();
    assertThat(before.getType()).as("the fixture builds the kind it is named after").isEqualTo(definition.kind());
    final Map<String, Object> expected = describe(before);

    final PendingIndexRebuild held = PendingIndexRebuild.of(before);
    final String text = held.toJSON().toString();
    final PendingIndexRebuild read = PendingIndexRebuild.fromJSON(held.name(), new JSONObject(text));

    assertThat(read.name()).isEqualTo(before.getName());
    assertThat(read.typeName()).isEqualTo("Doc");
    assertThat(read.propertyNames()).isEqualTo(before.getPropertyNames());
    assertThat(read.indexType()).isEqualTo(definition.kind());
    assertThat(read.failure()).isNull();

    database.getSchema().dropIndex(before.getName());
    assertThat(database.getSchema().getType("Doc").getAllIndexes(false)).isEmpty();

    final TypeIndex created = read.create(database.getSchema());

    assertThat(created.getName()).isEqualTo(before.getName());
    assertThat(describe(onlyIndexOfDoc())).isEqualTo(expected);
  }

  @Test
  void aFailureIsKeptAndTheTypeNameFollows() {
    keyType(database);
    database.command("sql", "CREATE INDEX ON Doc (k) UNIQUE");
    final PendingIndexRebuild held = PendingIndexRebuild.of(onlyIndexOfDoc());

    final PendingIndexRebuild failed = held.withFailure("disk full");
    assertThat(held.failure()).as("a definition is a value: marking it failed makes another one").isNull();
    assertThat(PendingIndexRebuild.fromJSON(held.name(), new JSONObject(failed.toJSON().toString())).failure()).isEqualTo("disk full");

    final PendingIndexRebuild renamed = failed.withTypeName("Doc2");
    final PendingIndexRebuild readBack = PendingIndexRebuild.fromJSON(held.name(), new JSONObject(renamed.toJSON().toString()));
    assertThat(readBack.typeName()).isEqualTo("Doc2");
    assertThat(readBack.failure()).isEqualTo("disk full");
    assertThat(readBack.propertyNames()).containsExactly("k");
  }

  @Test
  void everyIndexTypeIsCovered() {
    final Set<Schema.INDEX_TYPE> authority = EnumSet.copyOf(Arrays.asList(Schema.INDEX_TYPE.values()));
    assertThat(authority).as("the scan still reaches Schema.INDEX_TYPE: its first and its last constant")
        .contains(Schema.INDEX_TYPE.LSM_TREE, Schema.INDEX_TYPE.COLUMNAR);

    final Set<Schema.INDEX_TYPE> expected = EnumSet.copyOf(authority);
    expected.removeAll(NOT_HELD_BY_A_TRUNCATE.keySet());

    final Set<Schema.INDEX_TYPE> covered = definitions().stream().map(Case::kind)
        .collect(Collectors.toCollection(() -> EnumSet.noneOf(Schema.INDEX_TYPE.class)));
    assertThat(covered).as("every Schema.INDEX_TYPE a truncate can hold has a case in definitions(); a kind it cannot hold is "
        + "listed in NOT_HELD_BY_A_TRUNCATE with its reason").isEqualTo(expected);
  }

  /** Everything that tells two indexes of a type apart, as the index itself reports it. */
  private static Map<String, Object> describe(final TypeIndex index) {
    final Map<String, Object> description = new LinkedHashMap<>();
    description.put("name", index.getName());
    description.put("type", index.getType());
    description.put("properties", index.getPropertyNames());
    description.put("unique", index.isUnique());
    description.put("pageSize", index.getPageSizeForNewFile());
    description.put("nullStrategy", index.getNullStrategy());
    description.put("userSettings", index.getMetadataForNewFile().getUserSettings());
    final JSONObject json = index.toJSON();
    // the name of the vector index's current FILE, informational (nothing reads it back): a new index has a new file
    json.remove("indexName");
    description.put("json", json.toMap());
    return description;
  }

  private TypeIndex onlyIndexOfDoc() {
    final var indexes = database.getSchema().getType("Doc").getAllIndexes(false);
    assertThat(indexes).hasSize(1);
    return indexes.iterator().next();
  }

  private static void keyType(final Database db) {
    db.command("sql", "CREATE DOCUMENT TYPE Doc");
    db.command("sql", "CREATE PROPERTY Doc.k STRING");
  }

  private static void vectorType(final Database db) {
    db.command("sql", "CREATE DOCUMENT TYPE Doc");
    db.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
  }
}
