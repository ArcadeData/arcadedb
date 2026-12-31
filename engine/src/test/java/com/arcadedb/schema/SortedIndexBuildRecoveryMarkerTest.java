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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.utility.FailPoints;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SortedIndexBuildRecoveryMarkerTest extends TestHelper {
  @Test
  void preservesPublishedIndexWhenManifestClearWasInterrupted() throws Exception {
    final DocumentType type = database.getSchema().createDocumentType("PublishedBuild");
    type.createProperty("lookupKey", Type.INTEGER);
    database.transaction(() -> {
      for (int i = 0; i < 500; i++)
        database.newDocument("PublishedBuild").set("lookupKey", i).save();
    });

    SortedIndexBuildRecoveryMarker.create((DatabaseInternal) database, "PublishedBuild", List.of("lookupKey"), null);
    assertThat(recoveryMarkers()).hasSize(1);

    TypeIndex index = database.getSchema().buildTypeIndex("PublishedBuild", new String[] { "lookupKey" })
        .withType(Schema.INDEX_TYPE.LSM_TREE)
        .withBuildMode(IndexBuildMode.SORTED)
        .withBuildMemoryBudget(4L << 20)
        .withUnique(false)
        .create();
    assertThat(count(index.iterator(true))).isEqualTo(500);

    reopenDatabase();
    index = database.getSchema().getType("PublishedBuild").getIndexByProperties("lookupKey");
    assertThat(index).isNotNull();
    assertThat(count(index.iterator(false))).isEqualTo(500);
    assertThat(recoveryMarkers()).isEmpty();
  }

  @Test
  void usesPreviousSchemaToPreservePublishedIndexWhenPrimarySchemaIsCorrupt() throws Exception {
    final DocumentType type = database.getSchema().createDocumentType("PreviousSchemaBuild");
    type.createProperty("lookupKey", Type.INTEGER);
    database.transaction(() -> {
      for (int i = 0; i < 500; i++)
        database.newDocument("PreviousSchemaBuild").set("lookupKey", i).save();
    });

    SortedIndexBuildRecoveryMarker.create((DatabaseInternal) database, "PreviousSchemaBuild", List.of("lookupKey"), null);
    TypeIndex index = database.getSchema().buildTypeIndex("PreviousSchemaBuild", new String[] { "lookupKey" })
        .withType(Schema.INDEX_TYPE.LSM_TREE)
        .withBuildMode(IndexBuildMode.SORTED)
        .withBuildMemoryBudget(4L << 20)
        .withUnique(false)
        .create();
    assertThat(count(index.iterator(true))).isEqualTo(500);

    database.getSchema().getEmbedded().saveConfiguration();
    final Path databasePath = Path.of(database.getDatabasePath());
    assertThat(databasePath.resolve(LocalSchema.SCHEMA_PREV_FILE_NAME)).isRegularFile();

    database.close();
    database = null;
    Files.writeString(databasePath.resolve(LocalSchema.SCHEMA_FILE_NAME), "{broken",
        StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
    database = factory.open();

    index = database.getSchema().getType("PreviousSchemaBuild").getIndexByProperties("lookupKey");
    assertThat(index).isNotNull();
    assertThat(count(index.iterator(false))).isEqualTo(500);
    assertThat(recoveryMarkers()).isEmpty();
  }

  /**
   * A process killed inside {@code create()} after the marker file exists and before its content is written leaves an EMPTY marker
   * (what a power loss leaves too, when the file reached the directory and its data did not). The build had not started: the
   * marker is forced to disk before the first index file or spill workspace is created. The open must remove it, not fail on it.
   */
  @ParameterizedTest
  @ValueSource(strings = { "", "{", "{\"version\":1,\"typeName\":\"TornBuild\",\"propertyNames\":[\"look" })
  void aMarkerTornInsideCreateIsRemovedAndTheDatabaseOpens(final String tornContent) throws Exception {
    final DocumentType type = database.getSchema().createDocumentType("TornBuild");
    type.createProperty("lookupKey", Type.INTEGER);
    database.transaction(() -> {
      for (int i = 0; i < 100; i++)
        database.newDocument("TornBuild").set("lookupKey", i).save();
    });
    database.getSchema().buildTypeIndex("TornBuild", new String[] { "lookupKey" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
        .create();

    final Path databasePath = Path.of(database.getDatabasePath());
    database.close();
    database = null;
    Files.writeString(databasePath.resolve(SortedIndexBuildRecoveryMarker.FILE_PREFIX + "6f1c1d0e-0000-4000-8000-000000000001.json"),
        tornContent);

    database = factory.open();

    assertThat(recoveryMarkers()).as("the torn marker is gone").isEmpty();
    assertThat(database.countType("TornBuild", false)).isEqualTo(100);
    final TypeIndex index = database.getSchema().getType("TornBuild").getIndexByProperties("lookupKey");
    assertThat(index).isNotNull();
    assertThat(count(index.iterator(true))).isEqualTo(100);
  }

  /**
   * The manifest holds the type name, which can be in any script, so a tear can fall INSIDE a multibyte character. The strict UTF-8
   * decoder of {@code Files.readString} refuses such a tail with a {@code CharacterCodingException}, an {@code IOException} and not a
   * parse error, so it must not be what keeps the database from opening.
   */
  @Test
  void aMarkerCutInsideAMultibyteCharacterIsRemovedAndTheDatabaseOpens() throws Exception {
    final byte[] head = "{\"version\":1,\"typeName\":\"Caf".getBytes(StandardCharsets.UTF_8);
    final byte[] torn = Arrays.copyOf(head, head.length + 1);
    torn[head.length] = (byte) 0xC3; // the first byte of the two-byte sequence of a lowercase e with an acute accent

    openWithATornMarker("TornMultibyte", torn);

    assertThat(database.countType("TornMultibyte", false)).isEqualTo(10);
  }

  /** A file that reached its length and not its data reads back as zeros (the metadata of a growing file is journaled before its blocks). */
  @Test
  void aMarkerFilledWithZerosIsRemovedAndTheDatabaseOpens() throws Exception {
    openWithATornMarker("TornZeros", new byte[128]);

    assertThat(database.countType("TornZeros", false)).isEqualTo(10);
  }

  /**
   * The torn-manifest rule is for a manifest that cannot be read. One that parses and names another version is not ours to remove or
   * to guess about.
   */
  @Test
  void aReadableManifestOfAnUnsupportedVersionStillFailsTheOpenAndIsKept() throws Exception {
    database.getSchema().createDocumentType("FutureBuild");
    final Path databasePath = Path.of(database.getDatabasePath());
    database.close();
    database = null;
    final Path marker = databasePath.resolve(SortedIndexBuildRecoveryMarker.FILE_PREFIX + "6f1c1d0e-0000-4000-8000-000000000002.json");
    Files.writeString(marker, "{\"version\":2}");

    assertThatThrownBy(() -> factory.open()).hasStackTraceContaining("Unsupported sorted index build cleanup manifest version");
    assertThat(marker).exists();

    Files.delete(marker);
    database = factory.open();
    assertThat(database.getSchema().existsType("FutureBuild")).isTrue();
  }

  /** Manifests are recovered in name order: a torn one must not end the recovery before the complete manifest after it. */
  @Test
  void aTornManifestDoesNotStopTheRecoveryOfTheManifestAfterIt() throws Exception {
    database.getSchema().createDocumentType("TwoMarkers").createProperty("lookupKey", Type.INTEGER);
    SortedIndexBuildRecoveryMarker.create((DatabaseInternal) database, "TwoMarkers", List.of("lookupKey"), null);
    final Path databasePath = Path.of(database.getDatabasePath());
    assertThat(recoveryMarkers()).hasSize(1);
    database.close();
    database = null;
    // the smallest name a random UUID manifest can have, so it is met first
    Files.writeString(databasePath.resolve(SortedIndexBuildRecoveryMarker.FILE_PREFIX + "00000000-0000-4000-8000-000000000000.json"),
        "");

    database = factory.open();

    assertThat(recoveryMarkers()).as("the torn and the complete manifest are both gone").isEmpty();
    assertThat(database.getSchema().existsType("TwoMarkers")).isTrue();
  }

  /**
   * A sorted build whose workspace cleanup fails AFTER the index is published leaves its manifest, and the index can be dropped and
   * other files created before the next open. The manifest must then remove only the workspace and itself: read as the one of an
   * unpublished build, it removed every component file outside its baseline, the buckets of a type created afterwards included (issue
   * #14339).
   */
  @Test
  void aManifestLeftByACleanupFailureAfterPublicationRemovesNoLaterFile() throws Exception {
    final DocumentType type = database.getSchema().createDocumentType("CleanupFailed");
    type.createProperty("lookupKey", Type.INTEGER);
    database.transaction(() -> {
      for (int i = 0; i < 100; i++)
        database.newDocument("CleanupFailed").set("lookupKey", i).save();
    });

    FailPoints.arm(FailPoints.INDEX_SORTED_BUILD_AFTER_PUBLISH, point -> {
      throw new FailPoints.FailPointException(point);
    });
    try {
      database.getSchema().buildTypeIndex("CleanupFailed", new String[] { "lookupKey" }).withType(Schema.INDEX_TYPE.LSM_TREE)
          .withBuildMode(IndexBuildMode.SORTED).withUnique(false).create();
    } finally {
      FailPoints.disarmAll();
    }
    assertThat(recoveryMarkers()).as("the cleanup failed, the manifest is left").hasSize(1);

    database.getSchema().dropIndex(database.getSchema().getType("CleanupFailed").getIndexByProperties("lookupKey").getName());
    database.getSchema().createDocumentType("CreatedAfter").createProperty("value", Type.INTEGER);
    database.transaction(() -> {
      for (int i = 0; i < 10; i++)
        database.newDocument("CreatedAfter").set("value", i).save();
    });

    reopenDatabase();

    assertThat(recoveryMarkers()).isEmpty();
    assertThat(database.countType("CreatedAfter", false)).as("the buckets of the type created after the build survive").isEqualTo(10);
    assertThat(database.countType("CleanupFailed", false)).isEqualTo(100);
  }

  /** Fills a type with 10 documents, closes the database, leaves {@code content} as a recovery marker and reopens: it must clear it. */
  private void openWithATornMarker(final String typeName, final byte[] content) throws Exception {
    database.getSchema().createDocumentType(typeName).createProperty("lookupKey", Type.INTEGER);
    database.transaction(() -> {
      for (int i = 0; i < 10; i++)
        database.newDocument(typeName).set("lookupKey", i).save();
    });
    final Path databasePath = Path.of(database.getDatabasePath());
    database.close();
    database = null;
    Files.write(databasePath.resolve(SortedIndexBuildRecoveryMarker.FILE_PREFIX + "6f1c1d0e-0000-4000-8000-000000000004.json"), content);

    database = factory.open();

    assertThat(recoveryMarkers()).as("the torn marker is gone").isEmpty();
  }

  private List<Path> recoveryMarkers() throws Exception {
    try (Stream<Path> files = Files.list(Path.of(database.getDatabasePath()))) {
      return files.filter(path -> path.getFileName().toString().startsWith(SortedIndexBuildRecoveryMarker.FILE_PREFIX))
          .toList();
    }
  }

  private static int count(final IndexCursor cursor) {
    int count = 0;
    try {
      while (cursor.hasNext()) {
        cursor.next();
        count++;
      }
      return count;
    } finally {
      cursor.close();
    }
  }
}
