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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionIndexContext.ComparableKey;
import com.arcadedb.database.TransactionIndexContext.IndexKey;
import com.arcadedb.database.TransactionIndexContext;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.BucketLSMVectorIndexBuilder;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.schema.LSMVectorIndexMetadata;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.TypeLSMVectorIndexBuilder;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the bounds of the parameters an LSM_VECTOR index declares: {@code dimensions} and the graph parameters
 * are refused out of their bounds through every creation path (SQL, Cypher, the Java builders) with the same client error, while
 * an index persisted with a larger value keeps opening and being rebuilt.
 */
class VectorIndexParameterBoundsTest extends TestHelper {
  /*
   * Issue #12822: an LSM_VECTOR index took any {@code dimensions}, and a huge value made the index allocate gigabytes of
   * dimensions-sized float arrays. The value is now bounded by {@code arcadedb.vectorIndex.maxDimensions} when the index is
   * created, through every creation path, while an index persisted with a larger value keeps opening. A removal of a record
   * with no usable vector no longer allocates a dimensions-sized placeholder key either.
   */
  private static final int SMALL_DIMENSIONS = 8;

  private static final int WIDE_DIMENSIONS  = 32;

  // Regression: #12822
  @Test
  void sqlRefusesDimensionsAboveTheBound() {
    createType("Doc");
    final int bound = bound();

    for (final long dimensions : new long[] { bound + 1L, 99_999_999L })
      assertThatThrownBy(() -> database.command("sql",
          "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + dimensions + "}"))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("dimensions")
          .hasMessageContaining(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS.getKey());

    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isFalse();
  }

  // Regression: #12822
  @Test
  void sqlAcceptsDimensionsAtTheBound() {
    createType("Doc");
    final int bound = bound();

    database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + bound + "}");

    assertThat(bucketMetadata("Doc[embedding]").dimensions).isEqualTo(bound);
  }

  // Regression: #12822
  @Test
  void cypherRefusesDimensionsAboveTheBoundBeforeCreatingTheLabel() {
    final int bound = bound();

    assertThatThrownBy(() -> database.command("opencypher",
        "CREATE VECTOR INDEX v FOR (n:Fresh) ON n.e OPTIONS {indexConfig: {`vector.dimensions`: " + (bound + 1) + "}}"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS.getKey());

    // the native spelling of the setting goes through the same check
    assertThatThrownBy(() -> database.command("opencypher",
        "CREATE VECTOR INDEX w FOR (n:Fresh) ON n.e OPTIONS {indexConfig: {dimensions: " + (bound + 1) + "}}"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS.getKey());

    assertThat(database.getSchema().existsType("Fresh")).isFalse();
    assertThat(database.getSchema().existsIndex("v")).isFalse();
  }

  // Regression: #12822
  @Test
  void cypherAcceptsDimensionsAtTheBound() {
    final int bound = bound();

    database.command("opencypher",
        "CREATE VECTOR INDEX v FOR (n:Fresh) ON n.e OPTIONS {indexConfig: {`vector.dimensions`: " + bound + "}}");

    assertThat(bucketMetadata("v").dimensions).isEqualTo(bound);
  }

  // Regression: #12822
  @Test
  void javaBuilderRefusesDimensionsAboveTheBound() {
    createType("Doc");
    final TypeLSMVectorIndexBuilder builder = database.getSchema().buildTypeIndex("Doc", new String[] { "embedding" })
        .withLSMVectorType();
    builder.withDimensions(bound() + 1).withSimilarity("COSINE");

    assertThatThrownBy(builder::create)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS.getKey());
    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isFalse();
  }

  // Regression: #12822
  @Test
  void theBoundIsReadFromTheDatabaseConfiguration() {
    createType("Doc");
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS, SMALL_DIMENSIONS);

    assertThatThrownBy(() -> database.command("sql",
        "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + (SMALL_DIMENSIONS + 1) + "}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS.getKey());

    database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + SMALL_DIMENSIONS + "}");
    assertThat(bucketMetadata("Doc[embedding]").dimensions).isEqualTo(SMALL_DIMENSIONS);
  }

  // Regression: #12822
  @Test
  void anIndexPersistedAboveTheBoundStillOpens() {
    final int bound = bound();
    final int dimensions = bound + 1;
    createType("Doc");
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS, dimensions);
    database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + dimensions + "}");
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS, bound);

    reopenDatabase();

    assertThat(bound()).as("the reopened database runs with the bound below the persisted dimensions").isLessThan(dimensions);
    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isTrue();
    assertThat(bucketMetadata("Doc[embedding]").dimensions).isEqualTo(dimensions);
    // an IF NOT EXISTS answered by the persisted index is not refused: nothing is created
    database.command("sql", "CREATE INDEX IF NOT EXISTS ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + dimensions + "}");

    final float[] vector = vector(dimensions, 1);
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Doc").set("embedding", vector).save().getIdentity());
    assertThat(neighbors("Doc[embedding]", vector)).containsExactly(rid[0]);
  }

  // Regression: #12822
  @Test
  void rebuildIndexKeepsAnIndexAboveTheBound() {
    final RID rid = createIndexAboveTheBoundWithOneVector();

    database.command("sql", "REBUILD INDEX `Doc[embedding]`");

    assertThat(bucketMetadata("Doc[embedding]").dimensions).isEqualTo(WIDE_DIMENSIONS);
    assertThat(neighbors("Doc[embedding]", vector(WIDE_DIMENSIONS, 1))).containsExactly(rid);
  }

  // Regression: #12822
  @Test
  void theDefinitionOfADroppedIndexAboveTheBoundIsCreatedAgain() {
    // what REBUILD INDEX does where it cannot rebuild in place (a replicated database), and CHECK DATABASE FIX: the index is
    // dropped and created again from its own definition. Refusing the definition there would leave the type without its index
    final RID rid = createIndexAboveTheBoundWithOneVector();
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Doc[embedding]");
    final IndexMetadata definition = IndexMetadata.reconstructForRebuild(index, "Doc", new String[] { "embedding" });

    database.getSchema().dropIndex("Doc[embedding]");
    database.getSchema().buildTypeIndex("Doc", new String[] { "embedding" }).withType(Schema.INDEX_TYPE.LSM_VECTOR)
        .withMetadata(definition).create();

    assertThat(bucketMetadata("Doc[embedding]").dimensions).isEqualTo(WIDE_DIMENSIONS);
    assertThat(neighbors("Doc[embedding]", vector(WIDE_DIMENSIONS, 1))).containsExactly(rid);
  }

  // Regression: #12822
  @Test
  void truncateTypeKeepsAnIndexAboveTheBound() {
    createIndexAboveTheBoundWithOneVector();

    database.command("sql", "TRUNCATE TYPE Doc");

    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isTrue();
    assertThat(bucketMetadata("Doc[embedding]").dimensions).isEqualTo(WIDE_DIMENSIONS);
    final RID[] rid = new RID[1];
    database.transaction(
        () -> rid[0] = database.newDocument("Doc").set("embedding", vector(WIDE_DIMENSIONS, 2)).save().getIdentity());
    assertThat(neighbors("Doc[embedding]", vector(WIDE_DIMENSIONS, 2))).containsExactly(rid[0]);
  }

  // Regression: #12822
  @Test
  void aBucketAddedToTheTypeGetsTheIndexAboveTheBound() {
    createIndexAboveTheBoundWithOneVector();

    database.command("sql", "CREATE BUCKET DocExtra");
    database.command("sql", "ALTER TYPE Doc BUCKET +DocExtra");

    final IndexInternal[] onBuckets = ((TypeIndex) database.getSchema().getIndexByName("Doc[embedding]")).getIndexesOnBuckets();
    assertThat(onBuckets).hasSize(2);
    for (final IndexInternal onBucket : onBuckets)
      assertThat(((LSMVectorIndex) onBucket).getMetadata().dimensions).isEqualTo(WIDE_DIMENSIONS);
  }

  // Regression: #12822
  @Test
  void bucketBuilderRefusesDeclaredDimensionsAboveTheBound() {
    createType("Doc");
    final String bucketName = database.getSchema().getType("Doc").getBuckets(false).getFirst().getName();
    final BucketLSMVectorIndexBuilder builder = (BucketLSMVectorIndexBuilder) database.getSchema()
        .buildBucketIndex("Doc", bucketName, new String[] { "embedding" }).withType(Schema.INDEX_TYPE.LSM_VECTOR);
    builder.withDimensions(bound() + 1).withSimilarity("COSINE");

    assertThatThrownBy(builder::create)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS.getKey());
    assertThat(database.getSchema().getType("Doc").getAllIndexes(false)).isEmpty();
  }

  // Regression: #12822
  @Test
  void anIndexSizedOnItsFirstVectorRefusesOneAboveTheBound() {
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS, SMALL_DIMENSIONS);
    // no dimensions and no vector to take them from: the index takes them from the first vector it is given
    database.command("opencypher", "CREATE VECTOR INDEX v FOR (n:Sized) ON n.e");
    assertThat(bucketMetadata("v").sizeOnFirstVector).isTrue();

    assertThatThrownBy(() -> database.transaction(
        () -> database.newVertex("Sized").set("e", vector(SMALL_DIMENSIONS + 1, 1)).save()))
        .hasStackTraceContaining(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS.getKey());
    assertThat(bucketMetadata("v").dimensions).as("the index still waits for its size").isLessThan(1);

    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newVertex("Sized").set("e", vector(SMALL_DIMENSIONS, 1)).save().getIdentity());
    assertThat(bucketMetadata("v").dimensions).isEqualTo(SMALL_DIMENSIONS);
    assertThat(neighbors("v", vector(SMALL_DIMENSIONS, 1))).containsExactly(rid[0]);
  }

  // Regression: #12822
  @Test
  void aRemovalWithoutAVectorQueuesOneConstantEmptyKeyPerRecord() {
    final int dimensions = 1536;
    createType("Doc");
    database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + dimensions + "}");

    final List<RID> withoutVector = new ArrayList<>();
    final List<RID> withVector = new ArrayList<>();
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        withoutVector.add(database.newDocument("Doc").set("name", "none" + i).save().getIdentity());
      for (int i = 0; i < 2; i++)
        withVector.add(database.newDocument("Doc").set("embedding", vector(dimensions, i + 1)).save().getIdentity());
    });

    final String bucketIndexName = bucketIndex("Doc[embedding]").getName();
    database.begin();
    for (final RID rid : withoutVector)
      rid.asDocument().delete();

    final TransactionIndexContext changes = ((DatabaseInternal) database).getTransaction().getIndexChanges();
    final TreeMap<ComparableKey, Map<IndexKey, IndexKey>> lane = changes.getIndexKeys(bucketIndexName);
    final List<IndexKey> removals = new ArrayList<>();
    for (final Map<IndexKey, IndexKey> entries : lane.values())
      for (final IndexKey entry : entries.values())
        if (entry.operation == IndexKey.IndexKeyOperation.REMOVE)
          removals.add(entry);

    // removals of different records under the same placeholder must not collapse into one
    assertThat(removals).extracting(e -> e.rid).containsExactlyInAnyOrderElementsOf(withoutVector);
    for (final IndexKey removal : removals) {
      assertThat(removal.keyValues).hasSize(1);
      assertThat(removal.keyValues[0]).isInstanceOf(ComparableVector.class);
      assertThat(((ComparableVector) removal.keyValues[0]).vector).as("no dimensions-sized placeholder per removal").isEmpty();
    }
    database.commit();

    final Set<RID> found = new HashSet<>(neighbors("Doc[embedding]", vector(dimensions, 1)));
    assertThat(found).containsExactlyInAnyOrderElementsOf(withVector);
  }

  // Regression: #12822
  @Test
  void removalsAndPutsOfTheSameRecordInOneTransactionStayConsistent() {
    createType("Doc");
    database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + SMALL_DIMENSIONS + "}");

    final RID[] rids = new RID[4];
    database.transaction(() -> {
      // 0: no vector, gains one in the next transaction
      rids[0] = database.newDocument("Doc").set("name", "gains").save().getIdentity();
      // 1: no vector, gains one and is then deleted in the same transaction
      rids[1] = database.newDocument("Doc").set("name", "gainsThenDeleted").save().getIdentity();
      // 2: has a vector, loses it
      rids[2] = database.newDocument("Doc").set("embedding", vector(SMALL_DIMENSIONS, 2)).save().getIdentity();
      // 3: has a vector and is deleted
      rids[3] = database.newDocument("Doc").set("embedding", vector(SMALL_DIMENSIONS, 3)).save().getIdentity();
    });

    database.transaction(() -> {
      final MutableDocument gains = rids[0].asDocument().modify();
      gains.set("embedding", vector(SMALL_DIMENSIONS, 4)).save();

      final MutableDocument gainsThenDeleted = rids[1].asDocument().modify();
      gainsThenDeleted.set("embedding", vector(SMALL_DIMENSIONS, 5)).save();
      gainsThenDeleted.delete();

      final MutableDocument loses = rids[2].asDocument().modify();
      loses.remove("embedding");
      loses.save();

      rids[3].asDocument().delete();
    });

    assertThat(neighbors("Doc[embedding]", vector(SMALL_DIMENSIONS, 4))).containsExactly(rids[0]);
  }

  /**
   * An index of {@link #WIDE_DIMENSIONS} on {@code Doc.embedding}, holding one vector, on a database whose bound was lowered
   * below it afterwards: the state of an index created before the bound existed, or while the setting was higher.
   */
  private RID createIndexAboveTheBoundWithOneVector() {
    createType("Doc");
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS, WIDE_DIMENSIONS);
    database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + WIDE_DIMENSIONS + "}");
    final RID[] rid = new RID[1];
    database.transaction(
        () -> rid[0] = database.newDocument("Doc").set("embedding", vector(WIDE_DIMENSIONS, 1)).save().getIdentity());
    database.getConfiguration().setValue(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS, SMALL_DIMENSIONS);
    return rid[0];
  }

  private void createType(final String name) {
    database.command("sql", "CREATE DOCUMENT TYPE " + name + " BUCKETS 1");
    database.command("sql", "CREATE PROPERTY " + name + ".embedding ARRAY_OF_FLOATS");
  }

  private int bound() {
    return database.getConfiguration().getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_MAX_DIMENSIONS);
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
  private static float[] vector(final int dimensions, final int seed) {
    final float[] vector = new float[dimensions];
    for (int i = 0; i < dimensions; i++)
      vector[i] = ((i * 31 + seed * 17) % 97 + 1) / 97f;
    vector[seed % dimensions] += seed;
    return vector;
  }

  /*
   * Issue #13027: the {@code dimensions} of an LSM_VECTOR index was validated in the SQL path and not in the Cypher one, so
   * the same declaration was a client error in one and a server fault in the other: a non-positive {@code dimensions} was
   * refused with a 400 by {@code CREATE INDEX ... METADATA} and reached the index creation through
   * {@code CREATE VECTOR INDEX ... OPTIONS {indexConfig: {dimensions: 0}}}, which refused it as a failed build (HTTP 500).
   * The other way round, the SQL path refused the {@code sizeOnFirstVector} clause that the engine's own refusal names as
   * the alternative, while the Cypher path accepted it and the index it created worked.
   */
  private static final int DIMENSIONS = 8;

  // Regression: #13027
  @Test
  void sqlAcceptsAnIndexThatTakesItsDimensionsFromItsFirstVector() {
    createType("Doc");

    database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {sizeOnFirstVector: true}");

    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isTrue();
    assertThat(bucketMetadataPaths("Doc[embedding]").sizeOnFirstVector).isTrue();

    // the index takes the dimensions from the first vector written, and answers the search with it
    final RID[] rid = new RID[1];
    database.transaction(
        () -> rid[0] = database.newDocument("Doc").set("embedding", vector(DIMENSIONS, 1)).save().getIdentity());

    assertThat(bucketMetadataPaths("Doc[embedding]").dimensions).isEqualTo(DIMENSIONS);
    assertThat(neighbors("Doc[embedding]", vector(DIMENSIONS, 1))).containsExactly(rid[0]);
  }

  // Regression: #13027
  @Test
  void sqlStillRefusesANonPositiveDimensions() {
    createType("Doc");

    for (final String dimensions : new String[] { "0", "-1" })
      assertThatThrownBy(() -> database.command("sql",
          "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + dimensions + "}"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("dimensions");

    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isFalse();
  }

  // Regression: #13027
  @Test
  void cypherRefusesANonPositiveDimensionsAsAClientError() {
    for (final String dimensions : new String[] { "0", "-1" }) {
      assertThatThrownBy(() -> database.command("opencypher",
          "CREATE VECTOR INDEX v FOR (n:Fresh) ON n.e OPTIONS {indexConfig: {dimensions: " + dimensions + "}}"))
          .isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("dimensions");

      // the statement is refused before it creates the label or the property for the index
      assertThat(database.getSchema().existsType("Fresh")).isFalse();
      assertThat(database.getSchema().existsIndex("v")).isFalse();
    }
  }

  // Regression: #13027
  @Test
  void cypherAcceptsAnIndexThatTakesItsDimensionsFromItsFirstVector() {
    database.command("opencypher", "CREATE VECTOR INDEX v FOR (n:Sized) ON n.e");

    assertThat(bucketMetadataPaths("v").sizeOnFirstVector).isTrue();

    final RID[] rid = new RID[1];
    database.transaction(
        () -> rid[0] = database.newVertex("Sized").set("e", vector(DIMENSIONS, 1)).save().getIdentity());

    assertThat(bucketMetadataPaths("v").dimensions).isEqualTo(DIMENSIONS);
    assertThat(neighbors("v", vector(DIMENSIONS, 1))).containsExactly(rid[0]);
  }

  // Regression: #13027
  @Test
  void cypherAcceptsANonPositiveDimensionsWithSizeOnFirstVector() {
    database.command("opencypher",
        "CREATE VECTOR INDEX v FOR (n:Sized) ON n.e OPTIONS {indexConfig: {dimensions: 0, sizeOnFirstVector: true}}");

    assertThat(bucketMetadataPaths("v").sizeOnFirstVector).isTrue();

    final RID[] rid = new RID[1];
    database.transaction(
        () -> rid[0] = database.newVertex("Sized").set("e", vector(DIMENSIONS, 1)).save().getIdentity());

    assertThat(bucketMetadataPaths("v").dimensions).isEqualTo(DIMENSIONS);
    assertThat(neighbors("v", vector(DIMENSIONS, 1))).containsExactly(rid[0]);
  }

  // Regression: #13027
  @Test
  void bothPathsRefuseANegativeDimensionsEvenWithSizeOnFirstVector() {
    createType("Doc");

    assertThatThrownBy(() -> database.command("sql",
        "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {dimensions: -5, sizeOnFirstVector: true}"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("dimensions");
    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isFalse();

    assertThatThrownBy(() -> database.command("opencypher",
        "CREATE VECTOR INDEX v FOR (n:Fresh) ON n.e OPTIONS {indexConfig: {dimensions: -5, sizeOnFirstVector: true}}"))
        .isInstanceOf(CommandParsingException.class)
        .hasMessageContaining("dimensions");
    assertThat(database.getSchema().existsType("Fresh")).isFalse();
    assertThat(database.getSchema().existsIndex("v")).isFalse();
  }

  // Regression: #13027
  @Test
  void theSharedRuleRefusesExactlyTheUndeclarableDimensions() {
    LSMVectorIndexMetadata.checkDimensionsDeclared(1, false);
    LSMVectorIndexMetadata.checkDimensionsDeclared(384, true);
    LSMVectorIndexMetadata.checkDimensionsDeclared(0, true);

    assertThatThrownBy(() -> LSMVectorIndexMetadata.checkDimensionsDeclared(0, false))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("found 0");
    assertThatThrownBy(() -> LSMVectorIndexMetadata.checkDimensionsDeclared(-1, false))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("found -1");
    assertThatThrownBy(() -> LSMVectorIndexMetadata.checkDimensionsDeclared(-5, true))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("found -5");
  }

  private LSMVectorIndexMetadata bucketMetadataPaths(final String indexName) {
    final LSMVectorIndex index = (LSMVectorIndex) ((TypeIndex) database.getSchema().getIndexByName(indexName))
        .getIndexesOnBuckets()[0];
    return index.getMetadata();
  }

  /*
   * Issue #13134: {@code maxConnections}, {@code beamWidth}, {@code neighborOverflowFactor} and {@code alphaDiversityRelaxation}
   * of an LSM_VECTOR index had a lower bound only, so one statement with a mistyped value wrote gigabytes of graph file for one
   * vector, ran out of memory, failed the graph build on an int overflow or never finished it. Each is now refused above its
   * bound where a new index declares it, through every creation path, while an index persisted with a larger value keeps opening
   * and keeps being rebuilt.
   */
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

  // Regression: #13134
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

  // Regression: #13134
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

    // the Neo4j spellings are translated to the same two settings: vectorGraphParameters.hnsw.m is half of maxConnections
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

  // Regression: #13134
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

  // Regression: #13134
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

  // Regression: #13134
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

  // Regression: #13134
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
    assertThat(neighbors("Doc[embedding]", vectorGraphParameters(1))).containsExactlyInAnyOrderElementsOf(rids);
  }

  // Regression: #13134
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

  // Regression: #13134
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

  // Regression: #13134
  @Test
  void anIndexPersistedAboveTheBoundsStillOpensAndIsRebuilt() {
    final List<RID> rids = createIndexAboveTheBoundsWithVectors();

    reopenDatabase();

    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isTrue();
    assertAboveTheBounds(bucketMetadata("Doc[embedding]"));
    // an IF NOT EXISTS answered by the persisted index is not refused: nothing is created
    database.command("sql", "CREATE INDEX IF NOT EXISTS ON Doc (embedding) LSM_VECTOR METADATA {dimensions: " + DIMENSIONS
        + ", maxConnections: " + (LSMVectorIndexMetadata.MAX_CONNECTIONS_BOUND + 1) + "}");
    assertThat(neighbors("Doc[embedding]", vectorGraphParameters(1))).containsExactlyInAnyOrderElementsOf(rids);

    database.command("sql", "REBUILD INDEX `Doc[embedding]`");

    assertAboveTheBounds(bucketMetadata("Doc[embedding]"));
    assertThat(neighbors("Doc[embedding]", vectorGraphParameters(1))).containsExactlyInAnyOrderElementsOf(rids);
  }

  // Regression: #13134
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

  // Regression: #13134
  @Test
  void truncateTypeKeepsAnIndexAboveTheBounds() {
    createIndexAboveTheBoundsWithVectors();

    database.command("sql", "TRUNCATE TYPE Doc");

    assertThat(database.getSchema().existsIndex("Doc[embedding]")).isTrue();
    assertAboveTheBounds(bucketMetadata("Doc[embedding]"));
    final List<RID> rids = insertVectors(3);
    assertThat(neighbors("Doc[embedding]", vectorGraphParameters(1))).containsExactlyInAnyOrderElementsOf(rids);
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
        rids.add(database.newDocument("Doc").set("embedding", vectorGraphParameters(i + 1)).save().getIdentity());
    });
    return rids;
  }

  /** A non-zero vectorGraphParameters distinct per {@code seed}, so COSINE can score it. */
  private static float[] vectorGraphParameters(final int seed) {
    final float[] vectorGraphParameters = new float[DIMENSIONS];
    for (int i = 0; i < DIMENSIONS; i++)
      vectorGraphParameters[i] = ((i * 31 + seed * 17) % 97 + 1) / 97f;
    vectorGraphParameters[seed % DIMENSIONS] += seed;
    return vectorGraphParameters;
  }
}
