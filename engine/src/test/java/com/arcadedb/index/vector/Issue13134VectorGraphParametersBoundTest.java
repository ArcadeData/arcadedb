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
package com.arcadedb.index.vector;

import com.arcadedb.TestHelper;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.BucketLSMVectorIndexBuilder;
import com.arcadedb.schema.LSMVectorIndexMetadata;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.TypeLSMVectorIndexBuilder;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13134: {@code maxConnections}, {@code beamWidth}, {@code neighborOverflowFactor} and {@code alphaDiversityRelaxation}
 * of an LSM_VECTOR index had a lower bound only, so one statement with a mistyped value wrote gigabytes of graph file for one
 * vector, ran out of memory, failed the graph build on an int overflow or never finished it. Each is now refused above its
 * bound where a new index declares it, through every creation path, while an index persisted with a larger value keeps opening
 * and keeps being rebuilt.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue13134VectorGraphParametersBoundTest extends TestHelper {
  private static final int DIMENSIONS = 8;

  /** Each option with a value just above its bound and the extreme one of the report. */
  private static final String[][] ABOVE_THE_BOUND = {
      { "maxConnections", String.valueOf(LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND + 1) },
      { "maxConnections", "2147483647" },
      { "beamWidth", String.valueOf(LSMVectorIndexMetadata.BEAM_WIDTH_BOUND + 1) },
      { "beamWidth", "2147483647" },
      { "neighborOverflowFactor", "100.5" },
      { "neighborOverflowFactor", "1000000000.0" },
      { "alphaDiversityRelaxation", "100.5" },
      { "alphaDiversityRelaxation", "1000000000.0" } };

  @Test
  void sqlRefusesEachGraphParameterAboveItsBound() {
    createType("Doc");

    for (final String[] option : ABOVE_THE_BOUND)
      assertThatThrownBy(() -> database.command("sql",
          "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS + ", " + option[0] + ": " + option[1]
              + "}"))
          .as(option[0] + ": " + option[1])
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(option[0])
          .hasMessageContaining("exceeds the maximum of");

    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isFalse();
  }

  @Test
  void cypherRefusesEachGraphParameterAboveItsBoundBeforeCreatingTheLabel() {
    for (final String[] option : ABOVE_THE_BOUND)
      assertThatThrownBy(() -> database.command("opencypher",
          "CREATE VECTOR INDEX v FOR (n:Fresh) ON n.e OPTIONS {indexConfig: {`vector.dimensions`: " + DIMENSIONS + ", "
              + option[0] + ": " + option[1] + "}}"))
          .as(option[0] + ": " + option[1])
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining(option[0])
          .hasMessageContaining("exceeds the maximum of");

    // the Neo4j spellings are translated to the same two settings: vector.hnsw.m is half of maxConnections
    assertThatThrownBy(() -> database.command("opencypher",
        "CREATE VECTOR INDEX v FOR (n:Fresh) ON n.e OPTIONS {indexConfig: {`vector.dimensions`: " + DIMENSIONS
            + ", `vector.hnsw.m`: " + (LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND / 2 + 1) + "}}"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("maxConnections")
        .hasMessageContaining("exceeds the maximum of");
    assertThatThrownBy(() -> database.command("opencypher",
        "CREATE VECTOR INDEX v FOR (n:Fresh) ON n.e OPTIONS {indexConfig: {`vector.dimensions`: " + DIMENSIONS
            + ", `vector.hnsw.ef_construction`: " + (LSMVectorIndexMetadata.BEAM_WIDTH_BOUND + 1) + "}}"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("beamWidth")
        .hasMessageContaining("exceeds the maximum of");

    assertThat(database.getSchema().existsType("Fresh")).isFalse();
    assertThat(database.getSchema().existsIndex("v")).isFalse();
  }

  @Test
  void javaBuilderRefusesEachGraphParameterAboveItsBound() {
    createType("Doc");

    final List<Consumer<TypeLSMVectorIndexBuilder>> declarations = List.of(
        b -> b.withMaxConnections(LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND + 1),
        b -> b.withBeamWidth(LSMVectorIndexMetadata.BEAM_WIDTH_BOUND + 1),
        b -> b.withNeighborOverflowFactor(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + 1),
        b -> b.withAlphaDiversityRelaxation(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + 1),
        b -> b.withAlphaDiversityRelaxation(Float.POSITIVE_INFINITY),
        // not a number passes the lower bound of the setter, which only refuses what compares below it
        b -> b.withNeighborOverflowFactor(Float.NaN),
        b -> b.withAlphaDiversityRelaxation(Float.NaN));
    for (final Consumer<TypeLSMVectorIndexBuilder> declaration : declarations) {
      final TypeLSMVectorIndexBuilder builder = database.getSchema().buildTypeIndex("Doc", new String[] { "embedding" })
          .withLSMVectorType();
      builder.withDimensions(DIMENSIONS).withSimilarity("COSINE");
      declaration.accept(builder);

      assertThatThrownBy(builder::create)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("exceeds the maximum of");
    }
    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isFalse();
  }

  @Test
  void bucketBuilderRefusesEachGraphParameterAboveItsBound() {
    createType("Doc");
    final String bucketName = database.getSchema().getType("Doc").getBuckets(false).getFirst().getName();

    final List<Consumer<BucketLSMVectorIndexBuilder>> declarations = List.of(
        b -> b.withMaxConnections(LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND + 1),
        b -> b.withBeamWidth(LSMVectorIndexMetadata.BEAM_WIDTH_BOUND + 1),
        b -> b.withNeighborOverflowFactor(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + 1),
        b -> b.withAlphaDiversityRelaxation(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + 1),
        b -> b.withMetadata(new JSONObject().put("maxConnections", LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND + 1)));
    for (final Consumer<BucketLSMVectorIndexBuilder> declaration : declarations) {
      final BucketLSMVectorIndexBuilder builder = (BucketLSMVectorIndexBuilder) database.getSchema()
          .buildBucketIndex("Doc", bucketName, new String[] { "embedding" }).withType(Schema.INDEX_TYPE.LSM_VECTOR);
      builder.withDimensions(DIMENSIONS).withSimilarity("COSINE");
      declaration.accept(builder);

      assertThatThrownBy(builder::create)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("exceeds the maximum of");
    }
    assertThat(database.getSchema().getType("Doc").getAllIndexes(false)).isEmpty();
  }

  @Test
  void theDefaultsAreInsideTheBounds() {
    final LSMVectorIndexMetadata defaults = new LSMVectorIndexMetadata("Doc", new String[] { "embedding" }, -1);

    LSMVectorIndexMetadata.checkGraphParametersBound(defaults);

    assertThat(defaults.maxConnections).isLessThan(LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND);
    assertThat(defaults.beamWidth).isLessThan(LSMVectorIndexMetadata.BEAM_WIDTH_BOUND);
    assertThat(defaults.neighborOverflowFactor).isLessThan(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND);
    assertThat(defaults.alphaDiversityRelaxation).isLessThan(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND);
    // the product the graph build computes as an int cannot overflow inside the bounds
    assertThat((double) LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND * LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND)
        .isLessThan(Integer.MAX_VALUE);
  }

  @Test
  void sqlAcceptsEveryGraphParameterAtItsBoundAndTheIndexBuilds() {
    createType("Doc");

    database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS
        + ", maxConnections: " + LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND
        + ", beamWidth: " + LSMVectorIndexMetadata.BEAM_WIDTH_BOUND
        + ", neighborOverflowFactor: " + LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND
        + ", alphaDiversityRelaxation: " + LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + "}");

    final LSMVectorIndexMetadata metadata = bucketMetadata("Doc[embedding]");
    assertThat(metadata.maxConnections).isEqualTo(LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND);
    assertThat(metadata.beamWidth).isEqualTo(LSMVectorIndexMetadata.BEAM_WIDTH_BOUND);
    assertThat(metadata.neighborOverflowFactor).isEqualTo(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND);
    assertThat(metadata.alphaDiversityRelaxation).isEqualTo(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND);

    final List<RID> rids = insertVectors(10);
    bucketIndex("Doc[embedding]").buildVectorGraphNow();
    assertThat(neighbors("Doc[embedding]", vector(1))).containsExactlyInAnyOrderElementsOf(rids);
  }

  @Test
  void cypherAcceptsTheGraphParametersAtTheirBound() {
    database.command("opencypher",
        "CREATE VECTOR INDEX v FOR (n:Fresh) ON n.e OPTIONS {indexConfig: {`vector.dimensions`: " + DIMENSIONS
            + ", `vector.hnsw.m`: " + (LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND / 2)
            + ", `vector.hnsw.ef_construction`: " + LSMVectorIndexMetadata.BEAM_WIDTH_BOUND
            + ", neighborOverflowFactor: " + LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND
            + ", alphaDiversityRelaxation: " + LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + "}}");

    final LSMVectorIndexMetadata metadata = bucketMetadata("v");
    assertThat(metadata.maxConnections).isEqualTo(LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND);
    assertThat(metadata.beamWidth).isEqualTo(LSMVectorIndexMetadata.BEAM_WIDTH_BOUND);
    assertThat(metadata.neighborOverflowFactor).isEqualTo(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND);
    assertThat(metadata.alphaDiversityRelaxation).isEqualTo(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND);
  }

  @Test
  void aPersistedDefinitionAboveTheBoundsIsStillRead() {
    final LSMVectorIndexMetadata definition = new LSMVectorIndexMetadata("Doc", new String[] { "embedding" }, -1);

    definition.fromJSON(new JSONObject().put("typeName", "Doc").put("properties", new JSONArray().put("embedding"))
        .put("dimensions", DIMENSIONS).put("maxConnections", 1_000_000).put("beamWidth", 1_000_000)
        .put("neighborOverflowFactor", 1000.0).put("alphaDiversityRelaxation", 1000.0));

    assertThat(definition.maxConnections).isEqualTo(1_000_000);
    assertThat(definition.beamWidth).isEqualTo(1_000_000);
    assertThat(definition.neighborOverflowFactor).isEqualTo(1000.0f);
    assertThat(definition.alphaDiversityRelaxation).isEqualTo(1000.0f);
  }

  @Test
  void anIndexPersistedAboveTheBoundsStillOpensAndIsRebuilt() {
    final List<RID> rids = createIndexAboveTheBoundsWithVectors();

    reopenDatabase();

    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isTrue();
    assertAboveTheBounds(bucketMetadata("Doc[embedding]"));
    // an IF NOT EXISTS answered by the persisted index is not refused: nothing is created
    database.command("sql", "CREATE INDEX IF NOT EXISTS ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS
        + ", maxConnections: " + (LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND + 1) + "}");
    assertThat(neighbors("Doc[embedding]", vector(1))).containsExactlyInAnyOrderElementsOf(rids);

    database.command("sql", "REBUILD INDEX `Doc[embedding]`");

    assertAboveTheBounds(bucketMetadata("Doc[embedding]"));
    assertThat(neighbors("Doc[embedding]", vector(1))).containsExactlyInAnyOrderElementsOf(rids);
  }

  @Test
  void theExportedDefinitionOfAnIndexAboveTheBoundsIsCreatedAgain() {
    // what an import does with the definition an export wrote: the bounds are fixed, so refusing it would leave no way to
    // bring such an index back
    createType("Doc");
    final JSONObject exported = new JSONObject().put("typeName", "Doc").put("properties", new JSONArray().put("embedding"))
        .put("dimensions", DIMENSIONS).put("similarityFunction", "COSINE")
        .put("maxConnections", LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND + 1)
        .put("beamWidth", LSMVectorIndexMetadata.BEAM_WIDTH_BOUND + 1)
        .put("neighborOverflowFactor", LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + 1)
        .put("alphaDiversityRelaxation", LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + 1);

    database.getSchema().buildTypeIndex("Doc", new String[] { "embedding" }).withLSMVectorType().withPersistedMetadata(exported)
        .create();

    assertAboveTheBounds(bucketMetadata("Doc[embedding]"));
  }

  @Test
  void truncateTypeKeepsAnIndexAboveTheBounds() {
    createIndexAboveTheBoundsWithVectors();

    database.command("sql", "TRUNCATE TYPE Doc");

    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isTrue();
    assertAboveTheBounds(bucketMetadata("Doc[embedding]"));
    final List<RID> rids = insertVectors(3);
    assertThat(neighbors("Doc[embedding]", vector(1))).containsExactlyInAnyOrderElementsOf(rids);
  }

  /**
   * An index on {@code Doc.embedding} whose four graph parameters are above their bounds, holding a few vectors: the state of
   * an index created before the bounds existed. Created from a definition, as a rebuild creates an existing index again, since
   * no declaration can produce it any more.
   */
  private List<RID> createIndexAboveTheBoundsWithVectors() {
    createType("Doc");
    final LSMVectorIndexMetadata definition = new LSMVectorIndexMetadata("Doc", new String[] { "embedding" }, -1);
    definition.dimensions = DIMENSIONS;
    definition.setMaxConnections(LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND + 1);
    definition.setBeamWidth(LSMVectorIndexMetadata.BEAM_WIDTH_BOUND + 1);
    definition.setNeighborOverflowFactor(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + 1);
    definition.setAlphaDiversityRelaxation(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + 1);
    database.getSchema().buildTypeIndex("Doc", new String[] { "embedding" }).withType(Schema.INDEX_TYPE.LSM_VECTOR)
        .withMetadata(definition).create();
    assertAboveTheBounds(bucketMetadata("Doc[embedding]"));
    return insertVectors(5);
  }

  private static void assertAboveTheBounds(final LSMVectorIndexMetadata metadata) {
    assertThat(metadata.maxConnections).isEqualTo(LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND + 1);
    assertThat(metadata.beamWidth).isEqualTo(LSMVectorIndexMetadata.BEAM_WIDTH_BOUND + 1);
    assertThat(metadata.neighborOverflowFactor).isEqualTo(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + 1);
    assertThat(metadata.alphaDiversityRelaxation).isEqualTo(LSMVectorIndexMetadata.GRAPH_FACTOR_BOUND + 1);
  }

  private List<RID> insertVectors(final int count) {
    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        rids.add(database.newDocument("Doc").set("embedding", vector(i + 1)).save().getIdentity());
    });
    return rids;
  }

  private void createType(final String name) {
    database.command("sql", "CREATE DOCUMENT TYPE " + name + " BUCKETS 1");
    database.command("sql", "CREATE PROPERTY " + name + ".embedding ARRAY_OF_FLOATS");
  }

  private LSMVectorIndex bucketIndex(final String indexName) {
    return (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName(indexName)).getIndexesOnBuckets()[0];
  }

  private LSMVectorIndexMetadata bucketMetadata(final String indexName) {
    return bucketIndex(indexName).getMetadata();
  }

  private List<RID> neighbors(final String indexName, final float[] query) {
    final List<RID> found = new ArrayList<>();
    try (final ResultSet rows = database.query("sql", "SELECT expand(vector.neighbors('" + indexName + "', ?, 100))",
        (Object) query)) {
      rows.stream().map(Result::getIdentity).forEach(rid -> found.add(rid.orElseThrow()));
    }
    return found;
  }

  /** A non-zero vector distinct per {@code seed}, so COSINE can score it. */
  private static float[] vector(final int seed) {
    final float[] vector = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      vector[i] = ((i * 31 + seed * 17) % 97 + 1) / 97f;
    vector[seed % DIMENSIONS] += seed;
    return vector;
  }
}
