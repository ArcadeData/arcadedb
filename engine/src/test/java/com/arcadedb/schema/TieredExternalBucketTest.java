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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Binary;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.engine.MutablePage;
import com.arcadedb.engine.PageId;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.ExternalBucketNotFoundException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FileUtils;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * External-property buckets kept under {@code arcadedb.externalPropertyBucketPath}: the database opened without that setting (issue
 * #16270), and dropped (issue #16272).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class TieredExternalBucketTest {
  private static final String DATABASE_PATH = "target/databases/TieredExternalBucketTest";
  private static final String VALUE         = "tiered-payload";

  private Path     root;
  private Database database;
  private RID      rid;

  @BeforeEach
  void createTieredDatabase() throws IOException {
    FileUtils.deleteRecursively(new File(DATABASE_PATH));
    root = Files.createTempDirectory("arcadedb-tier-");
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(root.toString());

    database = new DatabaseFactory(DATABASE_PATH).create();
    final DocumentType type = database.getSchema().buildDocumentType().withName("Doc").withTotalBuckets(1).create();
    type.createProperty("name", Type.STRING);
    type.createProperty("blob", Type.STRING).setExternal(true);
    database.transaction(() -> rid = database.newDocument("Doc").set("name", "a").set("blob", VALUE).save().getIdentity());
    assertThat(tieredFiles()).hasSize(1);
  }

  @AfterEach
  void dropEverything() {
    try {
      if (database != null && database.isOpen()) {
        if (((DatabaseInternal) database).getMode() == ComponentFile.MODE.READ_ONLY)
          database.close();
        else
          database.drop();
      }
      TestHelper.checkActiveDatabases();
    } finally {
      GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.reset();
      FileUtils.deleteRecursively(new File(DATABASE_PATH));
      FileUtils.deleteRecursively(root.toFile());
    }
  }

  @Test
  void anOpenWithoutThePathCreatesNoBucketAndTheNextOneWithItReadsTheValue() {
    reopen("", ComponentFile.MODE.READ_WRITE);

    assertThat(externalFilesInDatabaseDirectory()).isEmpty();
    assertThat(database.lookupByRID(rid, true).asDocument().getString("name")).isEqualTo("a");

    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertValueIsReadAndWritten();
  }

  @Test
  void aValueOfAMissingBucketIsRefusedInsteadOfReadAsNull() {
    reopen("", ComponentFile.MODE.READ_WRITE);

    assertThatThrownBy(() -> database.lookupByRID(rid, true).asDocument().get("blob"))
        .isInstanceOf(ExternalBucketNotFoundException.class).hasMessageContaining("arcadedb.externalPropertyBucketPath");
    assertThatThrownBy(() -> database.lookupByRID(rid, true).asDocument().toMap())
        .isInstanceOf(ExternalBucketNotFoundException.class);
    assertThatThrownBy(() -> {
      try (final ResultSet result = database.query("sql", "SELECT FROM Doc WHERE blob = 'x'")) {
        result.hasNext();
      }
    }).hasStackTraceContaining(ExternalBucketNotFoundException.class.getName());
  }

  @Test
  void aWriteThatNeedsAMissingBucketIsRefused() {
    reopen("", ComponentFile.MODE.READ_WRITE);

    assertThatThrownBy(() -> database.transaction(() -> database.newDocument("Doc").set("blob", "new").save()))
        .hasStackTraceContaining(ExternalBucketNotFoundException.class.getName())
        .hasStackTraceContaining("arcadedb.externalPropertyBucketPath");
    // THE VALUE OF THE RECORD CANNOT BE CARRIED OVER: THE UPDATE OF ANOTHER PROPERTY MUST NOT LOSE IT
    assertThatThrownBy(() -> database.transaction(() -> database.lookupByRID(rid, true).asDocument().modify().set("name", "b").save()))
        .hasStackTraceContaining(ExternalBucketNotFoundException.class.getName());

    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertValueIsReadAndWritten();
  }

  /** The files created meanwhile must not take the id of the missing one, which is only in its name. */
  @Test
  void aSchemaChangedWithoutThePathDoesNotTakeTheFileOfTheMissingBucket() {
    reopen("", ComponentFile.MODE.READ_WRITE);
    changeTheSchema();
    reopen("", ComponentFile.MODE.READ_WRITE);
    database.getSchema().createDocumentType("Second");

    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertValueIsReadAndWritten();
    assertThat(database.countType("Other", false)).isEqualTo(1);
  }

  /** As above, for a schema saved by a version that did not write the next file id. */
  @Test
  void aSchemaWithoutTheNextFileIdKeepsTheIdOfTheMissingBucketToo() throws IOException {
    database.close();
    final File schemaFile = new File(DATABASE_PATH, LocalSchema.SCHEMA_FILE_NAME);
    final JSONObject schema = new JSONObject(FileUtils.readFileAsString(schemaFile));
    assertThat(schema.remove("nextFileId")).isNotNull();
    FileUtils.writeFile(schemaFile, schema.toString());

    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue("");
    database = new DatabaseFactory(DATABASE_PATH).open();
    changeTheSchema();

    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertValueIsReadAndWritten();
  }

  @Test
  void aReadOnlyOpenWithoutThePathWritesNothing() {
    reopen("", ComponentFile.MODE.READ_ONLY);

    assertThat(externalFilesInDatabaseDirectory()).isEmpty();
    assertThat(database.lookupByRID(rid, true).asDocument().getString("name")).isEqualTo("a");
    assertThatThrownBy(() -> database.lookupByRID(rid, true).asDocument().get("blob"))
        .isInstanceOf(ExternalBucketNotFoundException.class);
  }

  @Test
  void aCheckWithFixDeletesNoRecordOfAMissingBucket() {
    reopen("", ComponentFile.MODE.READ_WRITE);
    database.command("sql", "CHECK DATABASE FIX").close();
    assertThat(database.countType("Doc", false)).isEqualTo(1);

    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertValueIsReadAndWritten();
  }

  @Test
  void aRebuildThatCannotReadTheValuesFailsAndKeepsThem() {
    reopen("", ComponentFile.MODE.READ_WRITE);
    database.getSchema().getType("Doc").getProperty("blob").setExternal(false);
    assertThatThrownBy(() -> database.command("sql", "REBUILD TYPE Doc").close())
        .hasStackTraceContaining(ExternalBucketNotFoundException.class.getName());

    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertThat(database.lookupByRID(rid, true).asDocument().getString("blob")).isEqualTo(VALUE);
  }

  @Test
  void aDropDeletesTheFilesOnTheOtherPath() {
    database.drop();
    assertThat(root.toFile().list()).isEmpty();

    // THE SAME NAME AGAIN: THE LEFTOVER FILE USED TO TAKE THE ID OF A NEW ONE, AND THE NEXT OPEN FAILED
    database = new DatabaseFactory(DATABASE_PATH).create();
    changeTheSchema();
    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertThat(database.countType("Other", false)).isEqualTo(1);
  }

  @Test
  void aDropLeavesTheFilesOfOthers() throws IOException {
    final Path foreign = tierDirectory().toPath().resolve("Foreign_0_ext.99.65536.v2.bucket");
    Files.write(foreign, new byte[] { 1 });
    database.drop();
    assertThat(tierDirectory().list()).containsExactly(foreign.getFileName().toString());
  }

  @Test
  void theFilesOfAClosedDatabaseAreFoundAndFollowItsName() throws IOException {
    database.close();
    final File directory = new File(DATABASE_PATH);
    final List<File> files = ExternalBucketFiles.list(directory);
    assertThat(files).hasSize(1);

    final List<File> moved = ExternalBucketFiles.rename(files, ".aside");
    assertThat(tierDirectory()).doesNotExist();
    assertThat(moved.getFirst()).exists().hasParent(new File(root.toFile(), ".aside"));

    ExternalBucketFiles.rename(moved, directory.getName());
    assertThat(new File(root.toFile(), ".aside")).doesNotExist();
    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertValueIsReadAndWritten();
  }

  /** The setting names the directory of another database by now, one with the same name and the same types. */
  @Test
  void theFilesOfAnotherDatabaseWithTheSameNameAreNotTakenForThoseOfAClosedOne() throws IOException {
    database.close();
    final Path otherRoot = Files.createTempDirectory("arcadedb-tier-other-");
    try {
      GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(otherRoot.toString());
      final Path other = Files.createDirectories(otherRoot.resolve(tierDirectory().getName())).resolve(tieredFiles()[0].getName());
      Files.write(other, new byte[] { 1 });

      assertThat(ExternalBucketFiles.delete(new File(DATABASE_PATH))).isEmpty();

      assertThat(other).exists();
      // NOR ITS OWN: THE DIRECTORY IS NOT ONE THE DATABASE MAY USE ANY MORE
      assertThat(tieredFiles()).hasSize(1);
    } finally {
      FileUtils.deleteRecursively(otherRoot.toFile());
    }
    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertValueIsReadAndWritten();
  }

  /** Closed by a version that did not record where the files are: they may be of another database. An open records it. */
  @Test
  void theFilesOfAClosedDatabaseWithNoRecordAreLeft() throws IOException {
    database.close();
    ExternalBucketFiles.forget(new File(DATABASE_PATH));
    assertThat(ExternalBucketFiles.list(new File(DATABASE_PATH))).isEmpty();

    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    database.close();
    assertThat(ExternalBucketFiles.list(new File(DATABASE_PATH))).hasSize(1);

    // AN OPEN THAT DOES NOT FIND THEM DOES NOT FORGET WHERE THEY ARE
    reopen("", ComponentFile.MODE.READ_WRITE);
    changeTheSchema();
    database.close();
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(root.toString());
    assertThat(ExternalBucketFiles.list(new File(DATABASE_PATH))).hasSize(1);
  }

  /** The scan skips a damaged record, and this is not one. */
  @Test
  void anIterationWhoseListenerReadsAMissingBucketFailsInsteadOfSkippingTheRecord() {
    reopen("", ComponentFile.MODE.READ_WRITE);
    final AfterRecordReadListener listener = record -> {
      record.asDocument().get("blob");
      return record;
    };
    database.getEvents().registerListener(listener);
    try {
      assertThatThrownBy(() -> database.iterateType("Doc", false).forEachRemaining(r -> {
      })).hasStackTraceContaining(ExternalBucketNotFoundException.class.getName());
    } finally {
      database.getEvents().unregisterListener(listener);
    }
  }

  @Test
  void aReclaimWithoutARebuildKeepsTheDeclarationOfAMissingBucket() {
    reopen("", ComponentFile.MODE.READ_WRITE);
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType("Doc");
    type.getProperty("blob").setExternal(false);
    type.reclaimEmptyExternalBuckets();

    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertThat(database.lookupByRID(rid, true).asDocument().getString("blob")).isEqualTo(VALUE);
  }

  /** The scan of the rebuild goes on past a record its user may not update, which still points to the bucket. */
  @Test
  void aRebuildThatSkipsARecordKeepsTheDeclarationOfItsMissingBucket() {
    database.close();
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue("");
    database = new DatabaseFactory(DATABASE_PATH).setSecurity(db -> {
    }).open();
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType("Doc");
    type.getProperty("blob").setExternal(false);
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(((DatabaseInternal) database).getDatabasePath());
    context.setCurrentUser(userWhoCannotUpdate(rid.getBucketId()));
    try {
      database.command("sql", "REBUILD TYPE Doc").close();
    } finally {
      context.setCurrentUser(null);
    }
    assertThat(type.getMissingExternalBuckets()).hasSize(1);

    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertThat(database.lookupByRID(rid, true).asDocument().getString("blob")).isEqualTo(VALUE);
  }

  /** The scan of the rebuild does not reach a bucket detached from the type. */
  @Test
  void aRebuildKeepsTheDeclarationOfTheMissingBucketOfADetachedOne() {
    reopen("", ComponentFile.MODE.READ_WRITE);
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType("Doc");
    final Bucket populated = type.getBuckets(false).getFirst();
    type.getProperty("blob").setExternal(false);
    type.addBucket(database.getSchema().createBucket("Doc_empty"));
    type.removeBucket(populated);
    database.command("sql", "REBUILD TYPE Doc").close();
    assertThat(type.getMissingExternalBuckets()).hasSize(1);
  }

  /** The way out when the other volume is lost: once no record points to the bucket, its declaration goes. */
  @Test
  void aRebuildGivesUpAMissingBucketNoRecordPointsTo() {
    reopen("", ComponentFile.MODE.READ_WRITE);
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType("Doc");
    type.getProperty("blob").setExternal(false);
    database.transaction(() -> database.command("sql", "TRUNCATE TYPE Doc UNSAFE").close());
    assertThat(database.countType("Doc", false)).isZero();
    database.command("sql", "REBUILD TYPE Doc").close();
    assertThat(type.getMissingExternalBuckets()).isEmpty();
  }

  /** The setting is changed to the directory of another database with the same name and layout, and this one is opened with it. */
  @Test
  void anOpenThatFindsTheFilesOfAnotherDatabaseDoesNotMakeThemItsOwn() throws IOException {
    database.close();
    final Path otherRoot = Files.createTempDirectory("arcadedb-tier-other-");
    try {
      final Path other = Files.createDirectories(otherRoot.resolve(tierDirectory().getName())).resolve(tieredFiles()[0].getName());
      Files.copy(tieredFiles()[0].toPath(), other);

      reopen(otherRoot.toString(), ComponentFile.MODE.READ_WRITE);
      changeTheSchema();
      database.close();
      assertThat(ExternalBucketFiles.delete(new File(DATABASE_PATH))).isEmpty();
      assertThat(other).exists();
      assertThat(tieredFiles()).hasSize(1);

      // NOR DOES A DROP OF THE OPEN DATABASE TAKE THEM
      reopen(otherRoot.toString(), ComponentFile.MODE.READ_WRITE);
      database.drop();
      assertThat(other).exists();
      assertThat(tieredFiles()).hasSize(1);
    } finally {
      FileUtils.deleteRecursively(otherRoot.toFile());
    }
  }

  /** The files moved to another tier with the setting: nothing is left where they were, so they are the same ones. */
  @Test
  void theFilesMovedToAnotherPathWithTheSettingAreStillTheDatabaseOwn() throws IOException {
    database.close();
    final Path otherRoot = Files.createTempDirectory("arcadedb-tier-other-");
    try {
      Files.move(tierDirectory().toPath(), otherRoot.resolve(tierDirectory().getName()));
      reopen(otherRoot.toString(), ComponentFile.MODE.READ_WRITE);
      assertValueIsReadAndWritten();
      database.close();
      assertThat(ExternalBucketFiles.list(new File(DATABASE_PATH))).hasSize(1);
      reopen(otherRoot.toString(), ComponentFile.MODE.READ_WRITE);
      database.drop();
      assertThat(otherRoot.toFile().list()).isEmpty();
    } finally {
      FileUtils.deleteRecursively(otherRoot.toFile());
    }
  }

  /** What cannot be listed is not known to be empty. A file in the place of the directory is one, whoever runs the test. */
  @Test
  void theFilesFoundWhileTheRecordedDirectoryCannotBeListedAreNotMadeItsOwn() throws IOException {
    database.close();
    final Path otherRoot = Files.createTempDirectory("arcadedb-tier-other-");
    try {
      final Path tier = tierDirectory().toPath();
      final Path other = otherRoot.resolve(tier.getFileName());
      Files.move(tier, other);
      Files.createFile(tier);
      reopen(otherRoot.toString(), ComponentFile.MODE.READ_WRITE);
      database.drop();
      assertThat(other.toFile().list()).hasSize(1);
    } finally {
      FileUtils.deleteRecursively(otherRoot.toFile());
    }
  }

  @Test
  void theSameDirectoryWrittenInAnotherWayIsStillTheDatabaseOwn() {
    reopen(root.resolve("..").resolve(root.getFileName()).toString(), ComponentFile.MODE.READ_WRITE);
    assertValueIsReadAndWritten();
    database.drop();
    assertThat(root.toFile().list()).isEmpty();
  }

  /** What a damaged record holds is not known: a read answers what it could decode, without an error. */
  @Test
  void aReclaimKeepsTheDeclarationWhenARecordIsDamaged() {
    reopen("", ComponentFile.MODE.READ_WRITE);
    final DatabaseInternal db = (DatabaseInternal) database;
    final LocalDocumentType type = (LocalDocumentType) database.getSchema().getType("Doc");
    final LocalBucket bucket = (LocalBucket) type.getBuckets(false).getFirst();
    database.transaction(() -> {
      try {
        final MutablePage page = db.getTransaction().getPageToModify(new PageId(db, bucket.getFileId(), 0), bucket.getPageSize(), false);
        final int record = (int) page.readUnsignedInt(Binary.SHORT_SERIALIZED_SIZE);
        // AFTER THE SIZE AND THE TYPE OF THE RECORD: WHERE ITS HEADER ENDS
        page.writeInt(record + page.readNumberSize(record) + Binary.BYTE_SERIALIZED_SIZE, Integer.MAX_VALUE);
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    });
    assertThat(database.lookupByRID(rid, true).asDocument().toMap(false)).isEmpty();
    type.getProperty("blob").setExternal(false);
    type.reclaimEmptyExternalBuckets();
    assertThat(type.getMissingExternalBuckets()).hasSize(1);
  }

  /**
   * The bucket is loaded with no type, and a type takes it later. With and without another type that has files on the path, and an open
   * without the path in between, which finds neither the file nor a type that misses it.
   */
  @ParameterizedTest
  @CsvSource({ "true,false", "false,false", "true,true", "false,true" })
  void theFilesOfAnotherDatabaseAreNotMadeItsOwnWhenATypeTakesThemAfterTheOpen(final boolean anotherTieredType, final boolean openedWithoutThePath)
      throws IOException {
    final DocumentType type = database.getSchema().getType("Doc");
    final Bucket detached = type.getBuckets(false).getFirst();
    final File detachedExternal = tieredFiles()[0];
    type.addBucket(database.getSchema().createBucket("Doc_other"));
    type.removeBucket(detached);
    database.getSchema().dropType("Doc");
    if (anotherTieredType)
      database.getSchema().buildDocumentType().withName("Keep").withTotalBuckets(1).create().createProperty("blob", Type.STRING)
          .setExternal(true);
    if (openedWithoutThePath) {
      reopen("", ComponentFile.MODE.READ_WRITE);
      changeTheSchema();
    }
    database.close();
    assertThat(detachedExternal).exists();
    final Path otherRoot = Files.createTempDirectory("arcadedb-tier-other-");
    try {
      final Path other = Files.createDirectories(otherRoot.resolve(tierDirectory().getName())).resolve(detachedExternal.getName());
      Files.copy(detachedExternal.toPath(), other);

      reopen(otherRoot.toString(), ComponentFile.MODE.READ_WRITE);
      database.getSchema().buildDocumentType().withName("Again")
          .withBuckets(List.of(database.getSchema().getBucketByName(detached.getName()))).create().createProperty("blob", Type.STRING)
          .setExternal(true);
      assertThat(((LocalDocumentType) database.getSchema().getType("Again")).getExternalBuckets()).hasSize(1);
      database.drop();
      assertThat(other).exists();
    } finally {
      FileUtils.deleteRecursively(otherRoot.toFile());
    }
  }

  /** The record is there, so the database had its files somewhere: what an open finds does not take its place. */
  @Test
  void anOpenDoesNotReplaceARecordThatCannotBeRead() throws IOException {
    database.close();
    final Path record = Path.of(DATABASE_PATH, ExternalBucketFiles.RECORD_FILE_NAME);
    Files.writeString(record, "{");
    reopen(root.toString(), ComponentFile.MODE.READ_WRITE);
    assertValueIsReadAndWritten();
    changeTheSchema();
    assertThat(record).hasContent("{");
    database.drop();
    assertThat(tieredFiles()).hasSize(1);
  }

  /** Nothing is found and no type misses anything: the record goes when it can be read, and stays when it cannot. */
  @Test
  void anOpenThatFindsNoExternalBucketKeepsARecordThatCannotBeRead() throws IOException {
    final DocumentType type = database.getSchema().getType("Doc");
    type.addBucket(database.getSchema().createBucket("Doc_other"));
    type.removeBucket(type.getBuckets(false).getFirst());
    database.getSchema().dropType("Doc");
    database.close();
    final Path record = Path.of(DATABASE_PATH, ExternalBucketFiles.RECORD_FILE_NAME);
    Files.writeString(record, "{");
    reopen("", ComponentFile.MODE.READ_WRITE);
    changeTheSchema();
    assertThat(record).hasContent("{");
  }

  /** A file name of a version before 21.10.2 has no version in it. */
  @Test
  void theIdOfAComponentWithNoVersionInItsNameIsTheOneItIsLoadedWith() throws IOException {
    final Path incoming = Files.createDirectories(root.resolve("incoming"));
    Files.createFile(incoming.resolve("Doc.7.1.65536.bucket"));
    final File target = new File(DATABASE_PATH + "Target");
    final Path tier = Files.createDirectories(root.resolve(target.getName()));
    Files.createFile(tier.resolve("Foreign_0_ext.7.65536.v2.bucket"));
    ExternalBucketFiles.checkNoneInTheWay(incoming.toFile(), target, List.of());

    final Path inTheWay = Files.createFile(tier.resolve("Foreign_1_ext.1.65536.v2.bucket"));
    assertThatThrownBy(() -> ExternalBucketFiles.checkNoneInTheWay(incoming.toFile(), target, List.of()))
        .isInstanceOf(IOException.class).hasMessageContaining(inTheWay.getFileName().toString());
  }

  private static SecurityDatabaseUser userWhoCannotUpdate(final int bucketId) {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "limited";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return fileId != bucketId || access != ACCESS.UPDATE_RECORD;
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    };
  }

  private void assertValueIsReadAndWritten() {
    assertThat(database.lookupByRID(rid, true).asDocument().getString("blob")).isEqualTo(VALUE);
    database.transaction(() -> database.lookupByRID(rid, true).asDocument().modify().set("blob", "changed").save());
    assertThat(database.lookupByRID(rid, true).asDocument().getString("blob")).isEqualTo("changed");
  }

  private void changeTheSchema() {
    database.getSchema().buildDocumentType().withName("Other").withTotalBuckets(4).create();
    database.transaction(() -> database.newDocument("Other").set("k", 1).save());
  }

  private void reopen(final String path, final ComponentFile.MODE mode) {
    if (database.isOpen())
      database.close();
    GlobalConfiguration.EXTERNAL_PROPERTY_BUCKET_PATH.setValue(path);
    database = new DatabaseFactory(DATABASE_PATH).open(mode);
  }

  private File tierDirectory() {
    return new File(root.toFile(), new File(DATABASE_PATH).getName());
  }

  private File[] tieredFiles() {
    return tierDirectory().listFiles();
  }

  private static String[] externalFilesInDatabaseDirectory() {
    return new File(DATABASE_PATH).list((dir, name) -> name.contains("_ext."));
  }
}
