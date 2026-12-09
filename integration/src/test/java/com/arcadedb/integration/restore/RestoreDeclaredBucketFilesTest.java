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
package com.arcadedb.integration.restore;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.integration.TestHelper;
import com.arcadedb.integration.backup.Backup;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.function.UnaryOperator;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An archive that lacks the page file of a bucket its schema declares restored without an error: the database opened, logged
 * "Cannot find bucket ... removing it from type configuration", and lost the bucket's records for good at the next schema save. The
 * restore now refuses it, on the sequential walk and on the parallel path, and leaves the destination as it found it.
 */
class RestoreDeclaredBucketFilesTest {
  private static final String DATABASE_PATH = "target/databases/restore-declared-buckets";
  private static final String RESTORED_PATH = "target/databases/restore-declared-buckets-restored";
  private static final String ARCHIVE       = "target/restore-declared-buckets.zip";
  private static final String CUT           = "target/restore-declared-buckets-cut.zip";
  private static final int    RECORDS       = 400;

  @BeforeEach
  void buildTheArchive() {
    clean();
    try (final Database database = new DatabaseFactory(DATABASE_PATH).create()) {
      database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(3).create();
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("E");
      database.transaction(() -> {
        for (int i = 0; i < RECORDS; i++)
          database.newDocument("Doc").set("id", i).save();
        database.newVertex("V").save().newEdge("E", database.newVertex("V").save());
      });
      new Backup(database, ARCHIVE).setVerboseLevel(0).backupDatabase();
    }
    TestHelper.checkActiveDatabases();
  }

  @AfterEach
  void clean() {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    FileUtils.deleteRecursively(new File(RESTORED_PATH));
    new File(ARCHIVE).delete();
    new File(CUT).delete();
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void anArchiveWithoutTheFileOfADeclaredBucketIsRefused(final int threads) throws IOException {
    copyArchiveWithout("Doc_1.");

    assertThatThrownBy(() -> restore(CUT, threads)).as("restoreThreads=%d", threads).rootCause()
        .isInstanceOf(RestoreException.class).hasMessageContaining("no page file for the bucket").hasMessageContaining("Doc_1");
    assertThat(new File(RESTORED_PATH)).as("nothing is restored").doesNotExist();
  }

  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void theCompleteArchiveRestores(final int threads) {
    restore(ARCHIVE, threads);

    try (final Database restored = new DatabaseFactory(RESTORED_PATH).open()) {
      assertThat(restored.countType("Doc", true)).isEqualTo(RECORDS);
      assertThat(restored.countType("E", true)).isEqualTo(1);
    }
  }

  /**
   * A {@code schema.json} that does not parse is not what the open loads: it falls back to {@code schema.prev.json}, so that is
   * the copy whose buckets must be there. Skipping the check here would let the same loss through.
   */
  @ParameterizedTest
  @ValueSource(ints = { 0, 3 })
  void theBucketsOfThePreviousSchemaAreCheckedWhenThePrimaryDoesNotParse(final int threads) throws IOException {
    rewriteArchive(name -> name.startsWith("Doc_1.") ? null : name, true);

    assertThatThrownBy(() -> restore(CUT, threads)).as("restoreThreads=%d", threads).rootCause()
        .isInstanceOf(RestoreException.class).hasMessageContaining("no page file for the bucket").hasMessageContaining("Doc_1");
    assertThat(new File(RESTORED_PATH)).as("nothing is restored").doesNotExist();
  }

  @Test
  void aCompleteArchiveWhosePrimarySchemaDoesNotParseStillRestores() throws IOException {
    rewriteArchive(name -> name, true);

    restore(CUT, 0);

    try (final Database restored = new DatabaseFactory(RESTORED_PATH).open()) {
      assertThat(restored.countType("Doc", true)).isEqualTo(RECORDS);
    }
  }

  /**
   * Up to 21.10.2 a component file carried no version segment ({@code <bucket>.<fileId>.<pageSize>.bucket}), a shape the open
   * still reads. A complete archive of that age must not be refused for it.
   */
  @Test
  void aBucketFileWithoutTheVersionSegmentCounts() throws IOException {
    rewriteArchive(name -> name.startsWith("Doc_1.") ? name.replaceFirst("\\.v\\d+\\.bucket$", ".bucket") : name, false);
    try (final ZipFile cut = new ZipFile(CUT)) {
      assertThat(Collections.list(cut.entries())).as("the fixture renamed the entry").extracting(ZipEntry::getName)
          .anyMatch(name -> name.matches("Doc_1\\.\\d+\\.\\d+\\.bucket"));
    }

    restore(CUT, 0);

    try (final Database restored = new DatabaseFactory(RESTORED_PATH).open()) {
      assertThat(restored.countType("Doc", true)).isEqualTo(RECORDS);
    }
  }

  /** An entry the check cannot read, after a bucket it has already found missing, must not make it forget that bucket. */
  @Test
  void aMalformedBucketEntryDoesNotHideTheBucketAlreadyFoundMissing() throws IOException {
    rewriteArchive(name -> name.startsWith("Doc_0.") ? null : name, false, schema -> {
      final JSONObject root = new JSONObject(schema);
      final JSONArray buckets = root.getJSONObject("types").getJSONObject("Doc").getJSONArray("buckets");
      assertThat(buckets.getString(0)).as("the fixture removes the first declared bucket").isEqualTo("Doc_0");
      buckets.put(new JSONObject());
      return root.toString();
    });

    assertThatThrownBy(() -> restore(CUT, 0)).rootCause().isInstanceOf(RestoreException.class)
        .hasMessageContaining("no page file for the bucket").hasMessageContaining("Doc_0");
    assertThat(new File(RESTORED_PATH)).as("nothing is restored").doesNotExist();
  }

  private static void restore(final String archive, final int threads) {
    new Restore(archive, RESTORED_PATH).setRestoreThreads(threads).setVerboseLevel(0).restoreDatabase();
  }

  /** The archive with every entry whose name starts with {@code prefix} left out. */
  private static void copyArchiveWithout(final String prefix) throws IOException {
    rewriteArchive(name -> name.startsWith(prefix) ? null : name, false);
  }

  /**
   * Copies the archive into {@link #CUT}. {@code rename} answers the name an entry is written under, or null to leave it out.
   * With {@code corruptPrimarySchema} the content of {@code schema.json} is replaced by text that does not parse, and its real
   * content is written as {@code schema.prev.json}: what a server killed in the middle of a schema save leaves behind.
   */
  private static void rewriteArchive(final UnaryOperator<String> rename, final boolean corruptPrimarySchema) throws IOException {
    rewriteArchive(rename, corruptPrimarySchema, null);
  }

  /** As above; {@code editSchema}, when not null, answers the content {@code schema.json} is written with, given its own. */
  private static void rewriteArchive(final UnaryOperator<String> rename, final boolean corruptPrimarySchema,
      final UnaryOperator<String> editSchema) throws IOException {
    try (final ZipFile in = new ZipFile(ARCHIVE); final ZipOutputStream out = new ZipOutputStream(new FileOutputStream(CUT))) {
      for (final ZipEntry entry : Collections.list(in.entries())) {
        if (corruptPrimarySchema && LocalSchema.SCHEMA_PREV_FILE_NAME.equals(entry.getName()))
          continue;
        final String name = rename.apply(entry.getName());
        if (name == null)
          continue;
        if (corruptPrimarySchema && LocalSchema.SCHEMA_FILE_NAME.equals(name)) {
          out.putNextEntry(new ZipEntry(LocalSchema.SCHEMA_PREV_FILE_NAME));
          in.getInputStream(entry).transferTo(out);
          out.closeEntry();
          out.putNextEntry(new ZipEntry(name));
          out.write("{\"schemaVersion\":".getBytes(StandardCharsets.UTF_8));
          out.closeEntry();
          continue;
        }
        out.putNextEntry(new ZipEntry(name));
        if (editSchema != null && LocalSchema.SCHEMA_FILE_NAME.equals(name))
          out.write(editSchema.apply(new String(in.getInputStream(entry).readAllBytes(), StandardCharsets.UTF_8))
              .getBytes(StandardCharsets.UTF_8));
        else
          in.getInputStream(entry).transferTo(out);
        out.closeEntry();
      }
    }
  }
}
