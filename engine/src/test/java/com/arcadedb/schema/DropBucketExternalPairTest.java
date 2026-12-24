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
import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.DatabaseChecker;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

/**
 * {@code DROP BUCKET} of a primary bucket that was detached from its type takes the paired external-property bucket
 * ({@code <primary>_ext}) with it: the pair holds the EXTERNAL values of the records of that bucket only, so nothing reads it once
 * the bucket is gone. Left behind, it stayed in the schema and on disk, the type it was detached from kept it among its involved
 * buckets, and a bucket created later under the same name adopted it with the values of the records that were dropped.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
// Regression: #13165
class DropBucketExternalPairTest extends TestHelper {

  private void createDoc(final String name) {
    database.command("sql", "CREATE DOCUMENT TYPE " + name + " BUCKETS 2").close();
    database.command("sql", "CREATE PROPERTY " + name + ".body STRING").close();
    database.command("sql", "ALTER PROPERTY " + name + ".body EXTERNAL true").close();
  }

  private void insert(final String type, final int count) {
    database.transaction(() -> {
      for (int i = 0; i < count; i++)
        database.newDocument(type).set("id", i).set("body", "payload-" + type + "-" + i + "-" + "x".repeat(2000)).save();
    });
  }

  private List<String> externalBucketNames() {
    final List<String> names = new ArrayList<>();
    for (final Bucket bucket : database.getSchema().getBuckets())
      if (bucket.getName().endsWith("_ext"))
        names.add(bucket.getName());
    names.sort(null);
    return names;
  }

  private List<String> externalBucketFiles() {
    final List<String> names = new ArrayList<>();
    final File[] files = new File(getDatabasePath()).listFiles((dir, name) -> name.contains("_ext"));
    if (files != null)
      for (final File file : files)
        names.add(file.getName());
    return names;
  }

  private List<String> involvedBucketNames(final String typeName) {
    return database.getSchema().getType(typeName).getInvolvedBuckets().stream().map(Bucket::getName).toList();
  }

  private long externalValuesRead(final String typeName) {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS n FROM " + typeName + " WHERE body.length() > 2000")) {
      return rs.next().<Long>getProperty("n");
    }
  }

  @SuppressWarnings("unchecked")
  private void assertNoUnreferencedFile() {
    final Map<String, Object> result = new DatabaseChecker(database).setVerboseLevel(0).check();
    assertThat((Collection<String>) result.get("unreferencedFiles")).isEmpty();
  }

  @Test
  void dropBucketOfADetachedBucketDropsItsExternalPair() {
    createDoc("Doc");
    insert("Doc", 10);
    final long keptRecords = database.countBucket("Doc_0");
    assertThat(keptRecords).isGreaterThan(0L);
    assertThat(database.countBucket("Doc_1_ext")).isGreaterThan(0L);

    database.command("sql", "ALTER TYPE Doc BUCKET -Doc_1").close();
    database.command("sql", "DROP BUCKET Doc_1").close();

    assertThat(externalBucketNames()).containsExactly("Doc_0_ext");
    assertThat(externalBucketFiles()).hasSize(1);
    assertThat(involvedBucketNames("Doc")).containsExactlyInAnyOrder("Doc_0", "Doc_0_ext");
    try (final ResultSet rs = database.query("sql", "SELECT name FROM schema:buckets WHERE name = 'Doc_1_ext'")) {
      assertThat(rs.hasNext()).isFalse();
    }
    assertNoUnreferencedFile();
    // the bucket the type still owns keeps its pair and its values
    assertThat(externalValuesRead("Doc")).isEqualTo(keptRecords);

    reopenDatabase();
    assertThat(externalBucketNames()).containsExactly("Doc_0_ext");
    assertThat(externalBucketFiles()).hasSize(1);
    assertThat(involvedBucketNames("Doc")).containsExactlyInAnyOrder("Doc_0", "Doc_0_ext");
    assertThat(externalValuesRead("Doc")).isEqualTo(keptRecords);
    assertNoUnreferencedFile();
  }

  /** A bucket created under the name of the dropped one starts with an empty pair, not with the values of the records that are gone. */
  @Test
  void aBucketCreatedUnderTheNameOfADroppedOneStartsWithAnEmptyExternalPair() {
    createDoc("Doc");
    insert("Doc", 10);
    final long keptRecords = database.countBucket("Doc_0");
    database.command("sql", "ALTER TYPE Doc BUCKET -Doc_1").close();
    database.command("sql", "DROP BUCKET Doc_1").close();

    database.command("sql", "CREATE BUCKET Doc_1").close();
    database.command("sql", "ALTER TYPE Doc BUCKET +Doc_1").close();

    assertThat(externalBucketNames()).containsExactly("Doc_0_ext", "Doc_1_ext");
    assertThat(database.countBucket("Doc_1_ext")).isZero();

    database.transaction(() -> database.newDocument("Doc").set("body", "new-" + "y".repeat(2000)).save("Doc_1"));
    assertThat(database.countBucket("Doc_1_ext")).isEqualTo(1L);
    assertThat(externalValuesRead("Doc")).isEqualTo(keptRecords + 1);

    reopenDatabase();
    assertThat(database.countBucket("Doc_1_ext")).isEqualTo(1L);
    assertThat(externalValuesRead("Doc")).isEqualTo(keptRecords + 1);
    assertNoUnreferencedFile();
  }

  @Test
  void dropAfterAReopen() {
    createDoc("Doc");
    insert("Doc", 10);
    database.command("sql", "ALTER TYPE Doc BUCKET -Doc_1").close();

    reopenDatabase();
    database.command("sql", "DROP BUCKET Doc_1").close();

    assertThat(externalBucketNames()).containsExactly("Doc_0_ext");
    assertThat(involvedBucketNames("Doc")).containsExactlyInAnyOrder("Doc_0", "Doc_0_ext");
    assertNoUnreferencedFile();

    reopenDatabase();
    assertThat(externalBucketNames()).containsExactly("Doc_0_ext");
    assertThat(externalBucketFiles()).hasSize(1);
  }

  /** The type the bucket was detached from is gone, and with it the mapping to the pair: the pair is found by what it is. */
  @Test
  void dropBucketDropsThePairOfABucketWhoseTypeWasDropped() {
    createDoc("Doc");
    insert("Doc", 10);
    database.command("sql", "ALTER TYPE Doc BUCKET -Doc_1").close();
    database.command("sql", "DROP TYPE Doc").close();
    assertThat(externalBucketNames()).containsExactly("Doc_1_ext");

    database.command("sql", "DROP BUCKET Doc_1").close();

    assertThat(externalBucketNames()).isEmpty();
    assertThat(externalBucketFiles()).isEmpty();
    assertNoUnreferencedFile();
  }

  /** The bucket went through two types: neither keeps the pair among its involved buckets once the bucket is dropped. */
  @Test
  void dropBucketUnpairsEveryTypeTheBucketWasDetachedFrom() {
    createDoc("Doc");
    insert("Doc", 10);
    database.command("sql", "ALTER TYPE Doc BUCKET -Doc_1").close();
    final long detachedRecords = database.countBucket("Doc_1");

    database.command("sql", "CREATE DOCUMENT TYPE Other BUCKETS 1").close();
    database.command("sql", "CREATE PROPERTY Other.body STRING").close();
    database.command("sql", "ALTER PROPERTY Other.body EXTERNAL true").close();
    database.command("sql", "ALTER TYPE Other BUCKET +Doc_1").close();
    // detached and not dropped, the bucket still reaches its EXTERNAL values
    assertThat(externalValuesRead("Other")).isEqualTo(detachedRecords);
    database.command("sql", "ALTER TYPE Other BUCKET -Doc_1").close();

    database.command("sql", "DROP BUCKET Doc_1").close();

    assertThat(externalBucketNames()).containsExactly("Doc_0_ext", "Other_0_ext");
    assertThat(involvedBucketNames("Doc")).containsExactlyInAnyOrder("Doc_0", "Doc_0_ext");
    assertThat(involvedBucketNames("Other")).containsExactlyInAnyOrder("Other_0", "Other_0_ext");
    assertNoUnreferencedFile();

    reopenDatabase();
    assertThat(externalBucketNames()).containsExactly("Doc_0_ext", "Other_0_ext");
    assertThat(involvedBucketNames("Doc")).containsExactlyInAnyOrder("Doc_0", "Doc_0_ext");
  }

  /** A bucket with the name of a pair that a type owns is user data: it stays. */
  @Test
  void bucketOwnedByATypeStays() {
    database.command("sql", "CREATE BUCKET eb").close();
    database.command("sql", "CREATE BUCKET eb_ext").close();
    database.command("sql", "CREATE DOCUMENT TYPE D BUCKET eb_ext").close();
    database.transaction(() -> database.command("sql", "INSERT INTO D SET x = 1"));

    database.command("sql", "DROP BUCKET eb").close();

    assertThat(database.getSchema().existsBucket("eb_ext")).isTrue();
    assertThat(database.countType("D", false)).isEqualTo(1L);
  }

  /** A bucket with the name of a pair that no type owns any longer, but that holds documents, is user data too: a name is not enough. */
  @Test
  void unownedBucketHoldingDocumentsStays() {
    database.command("sql", "CREATE BUCKET eb").close();
    database.command("sql", "CREATE BUCKET eb_ext").close();
    database.command("sql", "CREATE DOCUMENT TYPE D").close();
    database.command("sql", "ALTER TYPE D BUCKET +eb_ext").close();
    database.transaction(() -> database.newDocument("D").set("x", 1).save("eb_ext"));
    database.command("sql", "ALTER TYPE D BUCKET -eb_ext").close();

    database.command("sql", "DROP BUCKET eb").close();

    assertThat(database.getSchema().existsBucket("eb_ext")).isTrue();
    assertThat(database.countBucket("eb_ext")).isEqualTo(1L);
  }

  /** The documents of a type created on the pair once nothing owned it follow the EXTERNAL values: the first record does not tell. */
  @Test
  void aPairThatAlsoHoldsDocumentsStays() {
    createDoc("Doc");
    insert("Doc", 10);
    database.command("sql", "ALTER TYPE Doc BUCKET -Doc_1").close();
    database.command("sql", "DROP TYPE Doc").close();
    final long externalValues = database.countBucket("Doc_1_ext");
    assertThat(externalValues).isGreaterThan(0L);

    database.command("sql", "CREATE DOCUMENT TYPE U BUCKET Doc_1_ext").close();
    database.transaction(() -> database.newDocument("U").set("x", 1).save());
    database.command("sql", "ALTER TYPE U BUCKET -Doc_1_ext").close();

    database.command("sql", "DROP BUCKET Doc_1").close();

    assertThat(database.getSchema().existsBucket("Doc_1_ext")).isTrue();
    assertThat(database.countBucket("Doc_1_ext")).isEqualTo(externalValues + 1);
  }

  /** A record that cannot be read may be a document of the user: the scan skips it, so the bucket is kept. */
  @Test
  void aBucketHoldingARecordThatCannotBeReadStays() {
    for (final String name : List.of("eb_ext", "eb_out_edges")) {
      if (!database.getSchema().existsBucket("eb"))
        database.command("sql", "CREATE BUCKET eb").close();
      database.command("sql", "CREATE BUCKET " + name).close();
      database.command("sql", "CREATE DOCUMENT TYPE D BUCKET " + name).close();
      final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketByName(name);
      database.transaction(() -> database.newDocument("D").set("text", "x".repeat(bucket.getPageSize() * 2)).save());
      breakTheChunkChainOfTheFirstRecord(bucket);
      database.command("sql", "ALTER TYPE D BUCKET -" + name).close();

      database.command("sql", "DROP BUCKET eb").close();

      assertThat(database.getSchema().existsBucket(name)).as(name).isTrue();
      // not left to the integrity check at the end
      database.command("sql", "DROP TYPE D").close();
      database.command("sql", "DROP BUCKET " + name).close();
    }
  }

  /** Points the next chunk of the multi-page record in the first slot of {@code bucket} to a page that does not exist. */
  private void breakTheChunkChainOfTheFirstRecord(final LocalBucket bucket) {
    final DatabaseInternal db = (DatabaseInternal) database;
    db.transaction(() -> {
      try {
        final MutablePage page = db.getTransaction().getPageToModify(new PageId(db, bucket.getFileId(), 0), bucket.getPageSize(), false);
        final int recordOffset = (int) page.readUnsignedInt(Binary.SHORT_SERIALIZED_SIZE);
        assertThat(page.readByte(recordOffset)).as("the first chunk of a multi-page record").isEqualTo((byte) 3);
        page.writeLong(recordOffset + 1 + Binary.INT_SERIALIZED_SIZE, 1_000_000L * bucket.getMaxRecordsInPage());
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    });
  }

  /** The same for the edge-list bucket of a vertex bucket, which goes with it too (#14693). */
  @Test
  void anEdgeListBucketThatAlsoHoldsDocumentsStays() {
    database.command("sql", "CREATE VERTEX TYPE V BUCKETS 2").close();
    database.command("sql", "CREATE EDGE TYPE E").close();
    database.transaction(() -> {
      final MutableVertex from = database.newVertex("V").save("V_1");
      from.newEdge("E", database.newVertex("V").save("V_1"));
    });
    database.command("sql", "ALTER TYPE V BUCKET -V_1").close();
    final String edgeList = "V_1_out_edges";
    final long segments = database.countBucket(edgeList);
    assertThat(segments).isGreaterThan(0L);

    database.command("sql", "CREATE DOCUMENT TYPE U BUCKET " + edgeList).close();
    database.transaction(() -> database.newDocument("U").set("x", 1).save());
    database.command("sql", "ALTER TYPE U BUCKET -" + edgeList).close();

    database.command("sql", "DROP BUCKET V_1").close();

    assertThat(database.getSchema().existsBucket(edgeList)).isTrue();
    assertThat(database.countBucket(edgeList)).isEqualTo(segments + 1);

    // the edge lost both its vertices with their bucket: not left to the integrity check at the end
    database.command("sql", "DROP TYPE E UNSAFE").close();
    database.command("sql", "DROP BUCKET " + edgeList).close();
  }

  /** DROP TYPE probes the pairs of the type before it changes anything: it looks for no other one half way through. */
  @Test
  void aDropTypeLeavesABucketThatOnlyHasTheNameOfAPair() {
    database.command("sql", "CREATE BUCKET D_0_ext").close();
    database.command("sql", "CREATE DOCUMENT TYPE D BUCKETS 1").close();

    database.command("sql", "DROP TYPE D").close();

    assertThat(database.getSchema().existsBucket("D_0")).isFalse();
    assertThat(database.getSchema().existsBucket("D_0_ext")).isTrue();
  }

  /** The files a drop is going to delete are probed before anything changes (#10589), the one of the pair included. */
  @Test
  void aDropBucketThatCannotDeleteThePairIsRefusedBeforeItChangesAnything() throws IOException {
    assumeFalse(System.getProperty("os.name", "").toLowerCase().contains("win"), "an open file cannot be moved on Windows");
    createDoc("Doc");
    insert("Doc", 10);
    database.command("sql", "ALTER TYPE Doc BUCKET -Doc_1").close();
    final long detachedRecords = database.countBucket("Doc_1");

    // a directory with something in it where the file of the pair is: it cannot be deleted
    final Path file = Path.of(((DatabaseInternal) database).getFileManager()
        .getFile(database.getSchema().getBucketByName("Doc_1_ext").getFileId()).getFilePath());
    final Path aside = file.resolveSibling(file.getFileName() + ".aside");
    Files.move(file, aside);
    Files.createDirectory(file);
    Files.writeString(file.resolve("blocker"), "x");
    try {
      assertThatThrownBy(() -> database.command("sql", "DROP BUCKET Doc_1")).isInstanceOf(SchemaException.class)
          .hasMessageContaining("Doc_1_ext");

      assertThat(database.getSchema().existsBucket("Doc_1")).isTrue();
      assertThat(database.countBucket("Doc_1")).isEqualTo(detachedRecords);
      assertThat(externalBucketNames()).containsExactly("Doc_0_ext", "Doc_1_ext");
    } finally {
      Files.deleteIfExists(file.resolve("blocker"));
      Files.deleteIfExists(file);
      Files.move(aside, file);
    }

    // and the statement completes once nothing refuses it
    database.command("sql", "DROP BUCKET Doc_1").close();
    assertThat(externalBucketNames()).containsExactly("Doc_0_ext");
    assertThat(externalBucketFiles()).hasSize(1);
  }
}
