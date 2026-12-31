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
package com.arcadedb.index.lsm;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.engine.PaginatedComponentFile;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.util.Collection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16253: an LSM_TREE index whose first page is lost for good is left out of the schema by the load. It must be reported by
 * {@code CHECK DATABASE}, repaired by {@code REBUILD INDEX} and {@code CHECK DATABASE FIX}, and dropped by {@code DROP INDEX}, whatever
 * the number of buckets of its type, and its file must not stay on disk afterwards.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class LostLSMTreeIndexHeaderPageTest extends TestHelper {
  private static final String TYPE    = "Doc";
  private static final int    RECORDS = 100;

  /** Some tests end with the index still lost, which CHECK DATABASE reports. */
  @Override
  protected boolean isCheckingDatabaseIntegrity() {
    return false;
  }

  /**
   * Issue #16320: the tests that compact do it themselves. A commit that leaves enough mutable pages schedules a compaction in the
   * background, and the one of the test is refused while that runs. Set before any index is created: it reads the setting when built.
   */
  @Override
  protected void beginTest() {
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_COMPACTION_MIN_PAGES_SCHEDULE, 0);
  }

  @ParameterizedTest
  @CsvSource({ "1,true", "1,false", "3,true", "3,false" })
  void checkDatabaseReportsTheLostIndex(final int buckets, final boolean emptyFile) throws Exception {
    reopenWithALostPage(buckets, true, null, emptyFile);

    final Result check = sql("CHECK DATABASE");

    assertThat(check.<Collection<String>>getProperty("incompleteIndexes")).containsExactly("Doc[code]");
    assertThat(check.<Collection<String>>getProperty("warnings")).anyMatch(w -> w.contains("Doc[code]"));
    assertThat(sql("CHECK DATABASE TYPE Doc").<Collection<String>>getProperty("incompleteIndexes")).containsExactly("Doc[code]");
    database.getSchema().createDocumentType("Other");
    assertThat(sql("CHECK DATABASE TYPE Other").<Collection<String>>getProperty("incompleteIndexes")).isEmpty();
    assertThat(indexFiles()).as("a check changes nothing").hasSize(buckets);
  }

  @ParameterizedTest
  @CsvSource({ "1,true", "1,false", "3,true", "3,false" })
  void checkDatabaseFixRepairsTheLostIndex(final int buckets, final boolean emptyFile) throws Exception {
    final String lost = reopenWithALostPage(buckets, true, null, emptyFile);

    assertThat(sql("CHECK DATABASE FIX").<Collection<String>>getProperty("rebuiltIndexes")).contains("Doc[code]");

    assertRepaired(buckets, lost, "Doc[code]");
  }

  @ParameterizedTest
  @CsvSource({ "1,true", "1,false", "3,true", "3,false" })
  void rebuildIndexByNameRepairsTheLostIndex(final int buckets, final boolean emptyFile) throws Exception {
    final String lost = reopenWithALostPage(buckets, true, null, emptyFile);

    final Result result = sql("REBUILD INDEX `Doc[code]` WITH batchSize = 10");

    assertThat(result.<Collection<String>>getProperty("indexes")).containsExactly("Doc[code]");
    assertThat(result.<Long>getProperty("totalIndexed")).isEqualTo(RECORDS);
    assertRepaired(buckets, lost, "Doc[code]");
  }

  /** The messages of the load name the file, so the file name is accepted too. */
  @ParameterizedTest
  @ValueSource(ints = { 1, 3 })
  void rebuildIndexByFileNameRepairsTheLostIndex(final int buckets) throws Exception {
    final String lost = reopenWithALostPage(buckets, true, null, true);

    sql("REBUILD INDEX `" + lost + "`");

    assertRepaired(buckets, lost, "Doc[code]");
  }

  @ParameterizedTest
  @CsvSource({ "1,true", "1,false", "3,true", "3,false" })
  void rebuildAllIndexesRepairsTheLostIndex(final int buckets, final boolean emptyFile) throws Exception {
    final String lost = reopenWithALostPage(buckets, true, null, emptyFile);

    final Result result = sql("REBUILD INDEX *");

    assertThat(result.<Collection<String>>getProperty("indexes")).containsExactly("Doc[code]");
    assertThat(result.<Long>getProperty("totalIndexed")).isEqualTo(RECORDS);
    assertThat(result.<Object>getProperty("failedIndexes")).isNull();
    assertRepaired(buckets, lost, "Doc[code]");
  }

  @ParameterizedTest
  @CsvSource({ "1,true", "1,false", "3,true", "3,false" })
  void dropIndexDropsTheLostIndexAndItsFile(final int buckets, final boolean emptyFile) throws Exception {
    reopenWithALostPage(buckets, true, null, emptyFile);

    sql("DROP INDEX `Doc[code]`");

    assertDropped();
  }

  @ParameterizedTest
  @ValueSource(ints = { 1, 3 })
  void dropAllIndexesDropsTheLostIndexAndItsFile(final int buckets) throws Exception {
    reopenWithALostPage(buckets, true, null, true);

    sql("DROP INDEX *");

    assertDropped();
  }

  @ParameterizedTest
  @ValueSource(ints = { 1, 3 })
  void aCustomNameAndTheDefinitionSurviveTheRepair(final int buckets) throws Exception {
    final String lost = reopenWithALostPage(buckets, false, "byCode", true);

    assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("incompleteIndexes")).containsExactly("byCode");
    sql("REBUILD INDEX byCode");

    assertThat(database.getSchema().existsIndex("byCode")).isTrue();
    assertServed(buckets, lost, "byCode", false);
    assertThat(((IndexInternal) database.getSchema().getIndexByName("byCode")).getPageSize()).isEqualTo(65_536);
    assertThat(database.getSchema().getIndexByName("byCode").getNullStrategy()).isEqualTo(LSMTreeIndexAbstract.NULL_STRATEGY.SKIP);
  }

  /** A duplicate accepted while the constraint was not enforced is refused by the rebuild, which keeps the definition. */
  @Test
  void aRebuildThatFindsADuplicateKeepsTheDefinition() throws Exception {
    final String lost = reopenWithALostPage(1, true, null, true);
    database.transaction(() -> database.newDocument(TYPE).set("code", "c7").save());

    assertThatThrownBy(() -> sql("REBUILD INDEX `Doc[code]`")).hasStackTraceContaining("c7");
    assertThat(sql("REBUILD INDEX *").<Collection<String>>getProperty("failedIndexes")).containsExactly("Doc[code]");
    final Result fix = sql("CHECK DATABASE FIX");
    assertThat(fix.<Collection<String>>getProperty("rebuiltIndexes")).doesNotContain("Doc[code]");
    assertThat(fix.<Collection<String>>getProperty("warnings")).anyMatch(w -> w.contains("Doc[code]") && w.contains("c7"));

    reopenDatabase();
    assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("incompleteIndexes")).containsExactly("Doc[code]");

    database.transaction(() -> database.command("sql", "DELETE FROM Doc WHERE code = 'c7'"));
    database.transaction(() -> database.newDocument(TYPE).set("code", "c7").save());
    sql("REBUILD INDEX `Doc[code]`");
    assertRepaired(1, lost, "Doc[code]");
  }

  /** RECLAIM UNREFERENCED FILES must not take the file of an index the schema still names: the next open would forget the index. */
  @Test
  void reclaimingUnreferencedFilesKeepsADefinitionThatCannotBeRebuilt() throws Exception {
    reopenWithALostPage(1, true, null, true);
    database.transaction(() -> database.newDocument(TYPE).set("code", "c7").save());

    sql("CHECK DATABASE FIX RECLAIM UNREFERENCED FILES");
    reopenDatabase();

    assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("incompleteIndexes")).containsExactly("Doc[code]");
  }

  @Test
  void createIndexReplacesTheLostIndexAndRemovesItsFile() throws Exception {
    final String lost = reopenWithALostPage(1, true, null, true);

    sql("CREATE INDEX ON Doc (code) UNIQUE");

    assertRepaired(1, lost, "Doc[code]");
  }

  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "FULL_TEXT", "GEOSPATIAL" })
  void anIndexThatWrapsAnLSMTreeIsRepairedToo(final Schema.INDEX_TYPE kind) throws Exception {
    final boolean fullText = kind == Schema.INDEX_TYPE.FULL_TEXT;
    database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(1).create().createProperty("code", Type.STRING);
    database.getSchema().getType(TYPE).createTypeIndex(kind, false, "code");
    database.transaction(() -> database.newDocument(TYPE).set("code", fullText ? "hello world" : "POINT (12 41)").save());
    final String lost = loseAndReopen("Doc[code]", true);

    sql("REBUILD INDEX `Doc[code]`");

    for (int i = 0; i < 2; i++) {
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Doc[code]");
      assertThat(index.getType()).isEqualTo(kind);
      assertThat(index.isValid()).isTrue();
      assertThat(index.countEntries()).isPositive();
      assertThat(indexFiles()).noneMatch(name -> name.startsWith(lost + "."));
      reopenDatabase();
    }
  }

  /** An index of the other family on the same properties is not the replacement of the lost one. */
  @Test
  void aFullTextIndexOnTheSamePropertyDoesNotReplaceTheLostOne() throws Exception {
    reopenWithALostPage(1, true, null, true);

    database.getSchema().getType(TYPE).createTypeIndex(Schema.INDEX_TYPE.FULL_TEXT, false, "code");
    reopenDatabase();

    assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("incompleteIndexes")).isNotEmpty();
    sql("CHECK DATABASE FIX");
    assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("incompleteIndexes")).isEmpty();
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument(TYPE).set("code", "c7").save()))
        .isInstanceOf(DuplicatedKeyException.class);
  }

  /** The index of a super type covers the buckets of its sub types: all of them come back. */
  @Test
  void theLostIndexOfASuperTypeIsRepairedOnTheBucketsOfItsSubTypes() throws Exception {
    createIndexedType(1, true, null);
    database.getSchema().buildDocumentType().withName("Sub").withTotalBuckets(1).withSuperType(TYPE).create();
    database.transaction(() -> database.newDocument("Sub").set("code", "sub").save());
    final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName("Doc[code]");
    assertThat(index.getIndexesOnBuckets()).hasSize(2);
    final PaginatedComponentFile first = indexFile(index.getIndexesOnBuckets()[0]);
    final PaginatedComponentFile second = indexFile(index.getIndexesOnBuckets()[1]);
    database.close();
    loseTheFirstPage(first, true);
    loseTheFirstPage(second, true);
    database = factory.open();

    sql("CHECK DATABASE FIX");

    assertThat(((TypeIndex) database.getSchema().getIndexByName("Doc[code]")).getIndexesOnBuckets()).hasSize(2);
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument("Sub").set("code", "sub").save()))
        .isInstanceOf(DuplicatedKeyException.class);
    assertThat(indexFiles()).hasSize(2);
  }

  /** The definition follows the type through a rename, and goes with it on a drop. */
  @Test
  void theLostIndexFollowsTheRenameAndTheDropOfItsType() throws Exception {
    final String lost = reopenWithALostPage(1, true, null, true);

    database.getSchema().getType(TYPE).rename("Renamed");
    reopenDatabase();
    assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("incompleteIndexes")).containsExactly("Renamed[code]");

    database.getSchema().dropType("Renamed");
    database.getSchema().createDocumentType("Renamed").createProperty("code", Type.STRING);
    assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("incompleteIndexes")).isEmpty();
    assertThat(indexFiles()).noneMatch(name -> name.startsWith(lost + "."));
    reopenDatabase();
    assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("incompleteIndexes")).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aLostManualIndexCanBeDroppedAndCreatedAgain(final boolean emptyFile) throws Exception {
    final Index manual = createManualIndex();
    database.transaction(() -> manual.put(new Object[] { "k" }, new RID[] { new RID(1, 1) }));
    loseAndReopen("manual", emptyFile);

    assertThatThrownBy(this::createManualIndex).isInstanceOf(SchemaException.class).hasMessageContaining("DROP INDEX");
    assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("warnings")).anyMatch(w -> w.contains("'manual'"));
    assertThat(indexFiles()).as("never removed without being asked").hasSize(1);

    database.getSchema().dropIndex("manual");

    assertThat(indexFiles()).isEmpty();
    createManualIndex();
    reopenDatabase();
    assertThat(database.getSchema().existsIndex("manual")).isTrue();

    loseAndReopen("manual", emptyFile);
    sql("DROP INDEX manual");
    assertThat(indexFiles()).isEmpty();
  }

  /** After a compaction the file no longer has the name of the manual index: the name is kept while the index is lost. */
  @Test
  void aLostManualIndexThatWasCompactedIsDroppedByItsName() throws Exception {
    final Index manual = database.getSchema().buildManualIndex("manual", new Type[] { Type.STRING })
        .withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true).withPageSize(2_048).create();
    database.transaction(() -> {
      for (int i = 0; i < 2_000; i++)
        manual.put(new Object[] { "k" + i }, new RID[] { new RID(1, i) });
    });
    compact((LSMTreeIndex) manual);
    assertThat(((IndexInternal) manual).getMostRecentFileName()).isNotEqualTo("manual");
    loseAndReopen("manual", true);
    database.getSchema().createDocumentType("Unrelated");
    reopenDatabase();

    assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("warnings")).anyMatch(w -> w.contains("'manual'"));
    assertThatThrownBy(this::createManualIndex).isInstanceOf(SchemaException.class).hasMessageContaining("DROP INDEX");
    sql("DROP INDEX manual");

    assertThat(indexFiles()).isEmpty();
    createManualIndex();
    reopenDatabase();
    assertThat(database.getSchema().getIndexByName("manual").countEntries()).isZero();
  }

  /** Which compacted file the lost page named cannot be told: the open drops it once no headerless file could claim it. */
  @ParameterizedTest
  @ValueSource(ints = { 1, 3 })
  void theCompactedFileOfTheLostIndexGoesAtTheNextOpen(final int buckets) throws Exception {
    database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(buckets).create().createProperty("code", Type.STRING);
    database.getSchema().buildTypeIndex(TYPE, new String[] { "code" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
        .withPageSize(2_048).create();
    database.transaction(() -> {
      for (int i = 0; i < 3_000; i++)
        database.newDocument(TYPE).set("code", "c" + i).save();
    });
    for (final IndexInternal onBucket : ((TypeIndex) database.getSchema().getIndexByName("Doc[code]")).getIndexesOnBuckets())
      compact((LSMTreeIndex) onBucket);
    assertThat(compactedFiles()).hasSize(buckets);
    final String lost = loseAndReopen("Doc[code]", true);

    sql("DROP INDEX `Doc[code]`");
    reopenDatabase();

    assertThat(compactedFiles()).isEmpty();
    assertThat(indexFiles()).noneMatch(name -> name.startsWith(lost));
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aLostSparseVectorIndexTakesItsPostingsWithIt(final boolean rebuild) throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Doc BUCKETS 1");
    database.command("sql", "CREATE PROPERTY Doc.tokens ARRAY_OF_INTEGERS");
    database.command("sql", "CREATE PROPERTY Doc.weights ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Doc (tokens, weights) LSM_SPARSE_VECTOR METADATA {dimensions: 100}");
    database.transaction(() -> database.newDocument(TYPE).set("tokens", new int[] { 1, 5 }).set("weights", new float[] { 0.5f, 0.5f })
        .save());
    final String lost = loseAndReopen("Doc[tokens,weights]", true);
    assertThat(sparseFiles()).isNotEmpty();

    sql((rebuild ? "REBUILD" : "DROP") + " INDEX `Doc[tokens,weights]`");

    assertThat(sparseFiles()).noneMatch(name -> name.startsWith(lost));
    assertThat(database.getSchema().existsIndex("Doc[tokens,weights]")).isEqualTo(rebuild);
    reopenDatabase();
    if (rebuild)
      assertThat(database.query("sql",
          "SELECT expand(vector.sparseNeighbors('Doc[tokens,weights]', [1, 5], [0.5, 0.5], 1))").stream().count()).isEqualTo(1);
    else
      assertThat(sparseFiles()).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(ints = { 1, 3 })
  void cypherDropsTheLostIndex(final int buckets) throws Exception {
    reopenWithALostPage(buckets, false, "byCode", true);

    database.command("opencypher", "DROP INDEX byCode");

    assertDropped();
  }

  /** The index behind the UNIQUE declaration of an edge type is refused to a drop also when it is lost. */
  @Test
  void theLostIndexOfAUniqueEdgeTypeGoesWithTheDeclarationOnly() throws Exception {
    database.command("sql", "CREATE VERTEX TYPE V BUCKETS 1");
    database.command("sql", "CREATE EDGE TYPE E UNIQUE BUCKETS 1");
    final String indexName = database.getSchema().getType("E").getAllIndexes(false).iterator().next().getName();
    loseAndReopen(indexName, true);
    assertThat(database.getSchema().existsIndex(indexName)).isFalse();

    assertThatThrownBy(() -> sql("DROP INDEX `" + indexName + "`")).hasMessageContaining("UNIQUE");
    assertThatThrownBy(() -> sql("DROP INDEX *")).hasMessageContaining("UNIQUE");
    sql("REBUILD INDEX `" + indexName + "`");
    assertThat(database.getSchema().getIndexByName(indexName).isUnique()).isTrue();

    loseAndReopen(indexName, true);
    database.command("sql", "ALTER TYPE E WITH unique = false");
    assertThat(indexFiles()).isEmpty();
  }

  /** A file with no first page that no schema entry names is the leftover of a build: the open removes it. */
  @Test
  void anUnreferencedFileWithNoFirstPageIsRemovedAtTheOpen() throws Exception {
    createIndexedType(1, true, null);
    database.close();
    final File leftover = createLeftover();

    database = factory.open();

    assertThat(leftover).doesNotExist();
    assertServed(1, "Doc_0_999999999", "Doc[code]", true);
  }

  /** A node of a cluster can hold such a file ahead of the entry that writes its pages. */
  @Test
  void aReplicatedNodeKeepsAnUnreferencedFileWithNoFirstPage() throws Exception {
    createIndexedType(1, true, null);
    database.close();
    final File leftover = createLeftover();

    GlobalConfiguration.HA_ENABLED.setValue(true);
    try {
      database = factory.open();
      assertThat(leftover).exists();
    } finally {
      GlobalConfiguration.HA_ENABLED.reset();
    }
  }

  /** The schema of a crashed database is loaded ahead of its WAL replay, which can still write the page. */
  @Test
  void theOpenOfACrashedDatabaseRemovesNoFile() throws Exception {
    createIndexedType(1, true, null);
    ((DatabaseInternal) database).kill();
    database.close();
    final File leftover = createLeftover();

    database = factory.open();
    assertThat(leftover).exists();

    reopenDatabase();
    assertThat(leftover).doesNotExist();
    assertServed(1, "Doc_0_999999999", "Doc[code]", true);
  }

  private File createLeftover() throws IOException {
    final File leftover = new File(getDatabasePath(),
        "Doc_0_999999999.77.262144.v" + LSMTreeIndexMutable.CURRENT_VERSION + "." + LSMTreeIndexMutable.UNIQUE_INDEX_EXT);
    Files.createFile(leftover.toPath());
    return leftover;
  }

  private void createIndexedType(final int buckets, final boolean unique, final String indexName) {
    database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(buckets).create().createProperty("code", Type.STRING);
    database.getSchema().buildTypeIndex(TYPE, new String[] { "code" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(unique)
        .withPageSize(65_536).withIndexName(indexName).create();
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        database.newDocument(TYPE).set("code", "c" + i).save();
    });
  }

  private String reopenWithALostPage(final int buckets, final boolean unique, final String indexName, final boolean emptyFile)
      throws Exception {
    createIndexedType(buckets, unique, indexName);
    return loseAndReopen(indexName != null ? indexName : "Doc[code]", emptyFile);
  }

  /** @return the name of the index file that lost its first page */
  private String loseAndReopen(final String indexName, final boolean emptyFile) throws IOException {
    final IndexInternal index = (IndexInternal) database.getSchema().getIndexByName(indexName);
    final IndexInternal onBucket = index instanceof TypeIndex typeIndex ? typeIndex.getIndexesOnBuckets()[0] : index;
    final PaginatedComponentFile file = indexFile(onBucket);
    final String fileName = onBucket.getMostRecentFileName();
    database.close();
    loseTheFirstPage(file, emptyFile);
    database = factory.open();
    return fileName;
  }

  private void assertRepaired(final int buckets, final String lostFile, final String indexName) {
    assertServed(buckets, lostFile, indexName, true);
  }

  private void assertServed(final int buckets, final String lostFile, final String indexName, final boolean unique) {
    for (int open = 0; open < 2; open++) {
      final TypeIndex index = (TypeIndex) database.getSchema().getIndexByName(indexName);
      assertThat(index.isValid()).isTrue();
      assertThat(index.isUnique()).isEqualTo(unique);
      assertThat(index.getIndexesOnBuckets()).hasSize(buckets);
      for (int i = 0; i < RECORDS; i++)
        assertThat(index.get(new Object[] { "c" + i }).hasNext()).as("c%d", i).isTrue();
      if (unique)
        for (int i = 0; i < 10; i++) {
          final String key = "c" + i;
          assertThatThrownBy(() -> database.transaction(() -> database.newDocument(TYPE).set("code", key).save()))
              .isInstanceOf(DuplicatedKeyException.class);
        }
      assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("incompleteIndexes")).isEmpty();
      assertThat(((LocalSchema) database.getSchema().getEmbedded()).getUnavailableUniqueIndexNames()).isEmpty();
      assertThat(indexFiles()).as("the lost file is gone").noneMatch(name -> name.startsWith(lostFile + "."));
      reopenDatabase();
    }
    assertThat(indexFiles().stream().filter(name -> name.endsWith("tidx")).count()).isEqualTo(buckets);
  }

  private void assertDropped() {
    for (int open = 0; open < 2; open++) {
      assertThat(database.getSchema().getIndexes()).isEmpty();
      assertThat(indexFiles()).isEmpty();
      assertThat(sql("CHECK DATABASE").<Collection<String>>getProperty("incompleteIndexes")).isEmpty();
      assertThat(database.query("sql", "SELECT FROM Doc WHERE code = 'c42'").stream().count()).isEqualTo(1);
      reopenDatabase();
    }
  }

  private static void compact(final LSMTreeIndex index) throws Exception {
    assertThat(index.scheduleCompaction()).as("compaction of '%s' scheduled", index.getName()).isTrue();
    assertThat(index.compact()).as("compaction of '%s' done", index.getName()).isTrue();
  }

  private String[] compactedFiles() {
    return new File(getDatabasePath()).list((dir, name) -> name.endsWith("." + LSMTreeIndexCompacted.UNIQUE_INDEX_EXT)
        || name.endsWith("." + LSMTreeIndexCompacted.NOTUNIQUE_INDEX_EXT));
  }

  private List<String> sparseFiles() {
    return List.of(new File(getDatabasePath()).list((dir, name) -> name.contains(".sparse")));
  }

  private Result sql(final String statement) {
    return database.command("sql", statement).next();
  }

  private Index createManualIndex() {
    return database.getSchema().buildManualIndex("manual", new Type[] { Type.STRING }).withType(Schema.INDEX_TYPE.LSM_TREE)
        .withUnique(true).create();
  }

  private static void loseTheFirstPage(final PaginatedComponentFile file, final boolean emptyFile) throws IOException {
    try (final RandomAccessFile raf = new RandomAccessFile(file.getFilePath(), "rw")) {
      if (emptyFile)
        raf.setLength(0);
      else
        raf.write(new byte[file.getPageSize()]);
    }
  }

  private PaginatedComponentFile indexFile(final IndexInternal index) {
    return (PaginatedComponentFile) ((DatabaseInternal) database).getFileManager().getFile(index.getFileId());
  }

  /** The mutable LSM_TREE index files on disk. */
  private List<String> indexFiles() {
    return List.of(new File(getDatabasePath()).list((dir, name) -> name.endsWith("." + LSMTreeIndexMutable.UNIQUE_INDEX_EXT)
        || name.endsWith("." + LSMTreeIndexMutable.NOTUNIQUE_INDEX_EXT)));
  }
}
