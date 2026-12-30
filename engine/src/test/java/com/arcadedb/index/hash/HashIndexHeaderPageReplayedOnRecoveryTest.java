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
package com.arcadedb.index.hash;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.engine.PaginatedComponentFile;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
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
import java.util.Collection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16249: a crash right after a HASH index is created can leave its metadata page in the WAL only. The schema is loaded before
 * the WAL replay, and that load read a page of zeros as the definition of the index: no key types, null strategy ERROR. The replay
 * wrote the page, but the index kept what the load had read until the next open.
 */
class HashIndexHeaderPageReplayedOnRecoveryTest extends TestHelper {
  private static final String TYPE    = "Doc";
  private static final int    RECORDS = 100;

  /** The file is empty, or only its later pages reached the disk and the first one is a hole. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void anIndexWhoseMetadataPageOnlyTheWalHoldsIsServedAfterRecovery(final boolean emptyFile) throws Exception {
    createIndexedType(1);
    final PaginatedComponentFile file = indexFile(typeIndex().getIndexesOnBuckets()[0]);
    killLosingTheFirstPage(file, emptyFile);

    database = factory.open();

    assertThat(schema().getUnavailableUniqueIndexNames()).isEmpty();
    final TypeIndex index = typeIndex();
    assertThat(index.isValid()).isTrue();
    assertThat(index.getNullStrategy()).isEqualTo(LSMTreeIndexAbstract.NULL_STRATEGY.SKIP);
    assertThat(index.getKeyTypes()).containsExactly(Type.STRING);
    assertEveryRecordIsFound();
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument(TYPE).set("code", "c7").save()))
        .isInstanceOf(DuplicatedKeyException.class);
  }

  /**
   * With nothing in the WAL either, the index is reported as not valid and answers nothing: queries scan, a write it cannot check is
   * refused. The null strategy of its definition is not replaced by the one a blank page seems to hold.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void anIndexWhoseMetadataPageIsLostIsReportedAsNotValid(final boolean emptyFile) throws Exception {
    final String fileName = reopenWithALostMetadataPage(1, emptyFile);

    assertNotValid(fileName);
    // the definition survives a save of the schema and one more open
    database.getSchema().createDocumentType("Other");
    reopenDatabase();
    assertNotValid(fileName);

    database.command("sql", "REBUILD INDEX `Doc[code]`").close();
    assertServedAgain();
    reopenDatabase();
    assertServedAgain();
  }

  /** Every way of repairing an index works on one that lost its metadata page, and leaves nothing of its file behind. */
  @ParameterizedTest
  @CsvSource({ "1,REBUILD INDEX `Doc[code]`", "3,REBUILD INDEX `Doc[code]`", "1,REBUILD INDEX *", "3,REBUILD INDEX *",
      "1,CHECK DATABASE FIX", "3,CHECK DATABASE FIX" })
  void anIndexWhoseMetadataPageIsLostIsRepaired(final int buckets, final String statement) throws Exception {
    final String fileName = reopenWithALostMetadataPage(buckets, true);
    final Result check = database.command("sql", "CHECK DATABASE").next();
    assertThat(check.<Collection<String>>getProperty("corruptedIndexes")).contains(fileName);

    database.command("sql", statement).close();

    assertServedAgain();
    assertThat(hashIndexFiles()).hasSize(buckets).noneMatch(name -> name.startsWith(fileName + "."));
  }

  @ParameterizedTest
  @ValueSource(ints = { 1, 3 })
  void anIndexWhoseMetadataPageIsLostIsDropped(final int buckets) throws Exception {
    reopenWithALostMetadataPage(buckets, true);

    database.command("sql", "DROP INDEX `Doc[code]`").close();

    assertThat(database.getSchema().getType(TYPE).getIndexesByProperties("code")).isEmpty();
    assertThat(hashIndexFiles()).isEmpty();
  }

  /** The file of a rebuild that stopped before its first page was written is in no schema entry: the next open drops it. */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aFileWithNoMetadataPageThatNoIndexReferencesIsDropped(final boolean emptyFile) throws Exception {
    createIndexedType(1);
    final PaginatedComponentFile file = indexFile(typeIndex().getIndexesOnBuckets()[0]);
    database.close();
    final File live = new File(file.getFilePath());
    final File leftover = new File(live.getParent(), live.getName().replaceFirst("_\\d+\\.\\d+\\.", "_999999999.77."));
    assertThat(leftover.createNewFile()).isTrue();
    if (!emptyFile)
      try (final RandomAccessFile raf = new RandomAccessFile(leftover, "rw")) {
        raf.write(new byte[file.getPageSize()]);
      }

    database = factory.open();

    assertThat(leftover).doesNotExist();
    assertEveryRecordIsFound();
  }

  @Test
  void aManualIndexWhoseMetadataPageIsLostCanBeDroppedAndCreatedAgain() throws Exception {
    final PaginatedComponentFile file = indexFile((IndexInternal) createManualIndex(Schema.INDEX_TYPE.HASH));
    database.close();
    loseTheFirstPage(file, true);

    database = factory.open();

    assertThat(((IndexInternal) database.getSchema().getIndexByName("manual")).isValid()).isFalse();
    database.getSchema().dropIndex("manual");
    createManualIndex(Schema.INDEX_TYPE.HASH);
    reopenDatabase();
    assertThat(((IndexInternal) database.getSchema().getIndexByName("manual")).isValid()).isTrue();
  }

  /** A manual index has no entry under a type to tell that the load left it out. */
  @ParameterizedTest
  @EnumSource(value = Schema.INDEX_TYPE.class, names = { "HASH", "LSM_TREE" })
  void aManualIndexWhoseFirstPageOnlyTheWalHoldsIsServedAfterRecovery(final Schema.INDEX_TYPE indexType) throws Exception {
    database.getSchema().createDocumentType(TYPE);
    final Index manual = createManualIndex(indexType);
    database.transaction(() -> manual.put(new Object[] { "k" },
        new RID[] { database.newDocument(TYPE).save().getIdentity() }));
    killLosingTheFirstPage(indexFile((IndexInternal) manual), true);

    database = factory.open();

    assertThat(database.getSchema().existsIndex("manual")).isTrue();
    assertThat(database.getSchema().getIndexByName("manual").get(new Object[] { "k" }).hasNext()).isTrue();
  }

  private Index createManualIndex(final Schema.INDEX_TYPE indexType) {
    return database.getSchema().buildManualIndex("manual", new Type[] { Type.STRING }).withType(indexType).withUnique(true).create();
  }

  /** @return the name of the bucket index that lost its page */
  private String reopenWithALostMetadataPage(final int buckets, final boolean emptyFile) throws Exception {
    createIndexedType(buckets);
    final IndexInternal onBucket = typeIndex().getIndexesOnBuckets()[0];
    final PaginatedComponentFile file = indexFile(onBucket);
    database.close();
    loseTheFirstPage(file, emptyFile);
    database = factory.open();
    return onBucket.getMostRecentFileName();
  }

  private void assertNotValid(final String fileName) {
    assertThat(typeIndex().isValid()).isFalse();
    assertThat(typeIndex().isReadyForQueries()).isFalse();
    assertThat(typeIndex().getNullStrategy()).isEqualTo(LSMTreeIndexAbstract.NULL_STRATEGY.SKIP);
    assertThat(schema().getUnavailableUniqueIndexNames()).containsExactly(fileName);
    assertThat(database.query("sql", "SELECT FROM Doc WHERE code = 'c42'").stream().count()).isEqualTo(1);
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument(TYPE).set("code", "c7").save()))
        .isInstanceOf(IndexException.class).hasMessageContaining("REBUILD INDEX");
  }

  private void assertServedAgain() {
    assertThat(schema().getUnavailableUniqueIndexNames()).isEmpty();
    assertThat(typeIndex().isValid()).isTrue();
    assertThat(typeIndex().getNullStrategy()).isEqualTo(LSMTreeIndexAbstract.NULL_STRATEGY.SKIP);
    assertEveryRecordIsFound();
    assertThatThrownBy(() -> database.transaction(() -> database.newDocument(TYPE).set("code", "c7").save()))
        .isInstanceOf(DuplicatedKeyException.class);
  }

  private String[] hashIndexFiles() {
    return new File(getDatabasePath()).list((dir, name) -> name.endsWith("hashidx"));
  }

  private void createIndexedType(final int buckets) {
    database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(buckets).create().createProperty("code", Type.STRING);
    database.getSchema().getType(TYPE).createTypeIndex(Schema.INDEX_TYPE.HASH, true, "code");
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        database.newDocument(TYPE).set("code", "c" + i).save();
    });
  }

  private void assertEveryRecordIsFound() {
    for (int i = 0; i < RECORDS; i++)
      assertThat(typeIndex().get(new Object[] { "c" + i }).hasNext()).as("c%d", i).isTrue();
  }

  private void killLosingTheFirstPage(final PaginatedComponentFile file, final boolean emptyFile) throws IOException {
    ((DatabaseInternal) database).kill();
    database.close();
    assertThat(new File(getDatabasePath(), "database.lck")).exists();
    loseTheFirstPage(file, emptyFile);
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

  private TypeIndex typeIndex() {
    return database.getSchema().getType(TYPE).getIndexesByProperties("code").getFirst();
  }

  private LocalSchema schema() {
    return database.getSchema().getEmbedded();
  }
}
