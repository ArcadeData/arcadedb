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
import com.arcadedb.exception.DatabaseIsReadOnlyException;
import com.arcadedb.function.java.JavaClassFunctionLibraryDefinition;
import com.arcadedb.function.sql.SQLFunctionLibraryDefinition;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A database opened READ_ONLY refuses every write. The SQL statements and the record writes did, but the Java schema API
 * (dropType, dropIndex, createVertexType, createEdgeType, createBucket, ...) was not asked: a drop deleted the bucket and the index
 * files of the type from the directory (the next read-write open found a schema naming files that are gone and the type empty), and a
 * create left new files in a directory the handle does not own.
 */
class ReadOnlySchemaChangesRefusedTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("Knows");
    final DocumentType doc = database.getSchema().createDocumentType("Note");
    doc.createProperty("rank", Type.INTEGER);
    doc.createProperty("score", Type.INTEGER);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "Note", "rank");
    database.getSchema().createBucket("loose");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Person").set("name", "a").save();
      final MutableVertex b = database.newVertex("Person").set("name", "b").save();
      a.newEdge("Knows", b);
      database.newDocument("Note").set("rank", 1).save();
    });
  }

  @Test
  void dropTypeIsRefusedAndKeepsTheFiles() {
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().dropType("Note"));
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().dropType("Person"));
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().dropType("Knows"));
  }

  @Test
  void dropIndexIsRefusedAndKeepsTheFile() {
    assertRefusedWithoutTouchingTheDirectory(
        () -> database.getSchema().dropIndex(database.getSchema().getType("Note").getAllIndexes(false).iterator().next().getName()));
  }

  @Test
  void typeAndBucketCreationsAreRefusedAndLeaveNoFile() {
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().createVertexType("Other"));
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().createEdgeType("Other"));
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().createDocumentType("Other"));
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().getOrCreateEdgeType("Other"));
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().createBucket("other_bucket"));
  }

  @Test
  void propertyAndTypeAttributeChangesAreRefused() {
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().getType("Note").createProperty("title", Type.STRING));
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().getType("Note").setCustomValue("key", "value"));
  }

  @Test
  void indexCreationIsRefusedAsReadOnlyAndLeavesNoFile() {
    // NOT WRAPPED IN THE IndexException OF A FAILED BUILD: THE CALLER IS TOLD THE DATABASE IS READ-ONLY, AS BY EVERY OTHER SCHEMA CHANGE
    assertRefusedWithoutTouchingTheDirectory(
        () -> database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "Note", "score"));
  }

  @Test
  void bucketDropAndAttachmentsAreRefused() {
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().dropBucket("loose"));
    assertRefusedWithoutTouchingTheDirectory(
        () -> database.getSchema().getType("Note").addBucket(database.getSchema().getBucketByName("loose")));
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().getType("Person")
        .removeBucket(database.getSchema().getType("Person").getBuckets(false).getFirst()));
  }

  @Test
  void aBatchOfSchemaChangesIsRefusedBeforeItsFirstStatement() {
    final boolean[] entered = new boolean[1];
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().bulkChange(() -> {
      entered[0] = true;
      database.getSchema().createVertexType("Other");
    }));
    assertThat(entered[0]).as("the batch of a read-only database is refused before its callback runs").isFalse();
  }

  @Test
  void renameOfATypeIsRefusedBeforeAnyFileIsMoved() {
    // THE RENAME MOVES THE FILES OF THE TYPE FIRST AND PUBLISHES THE NEW NAME AFTER: A REFUSAL FROM THE PUBLISH ALONE WOULD HAVE MOVED THEM
    // UNDER THE NEW NAME AND BACK, IN A DIRECTORY THE HANDLE DOES NOT OWN (THE DIRECTORY'S MODIFICATION TIME IS CHECKED BY THE HELPER)
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().getType("Note").rename("Renamed"));
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().getType("Person").rename("Renamed"));
    assertRefusedWithoutTouchingTheDirectory(() -> database.getSchema().getType("Knows").rename("Renamed"));
  }

  @Test
  void dropOfATypeIndexIsRefusedBeforeItTakesTheIndexAway() {
    // THE DROP OF A TypeIndex TAKES ITS SUB-INDEXES OUT OF SERVICE BEFORE IT ASKS THE SCHEMA TO DROP THEM: REFUSED ONLY BY THE SCHEMA, THE
    // INDEX STAYED MARKED AS BEING DROPPED, WITH EVERY SUB-INDEX UNAVAILABLE, AND NO DROP COULD EVER RUN AGAIN ON A READ-ONLY HANDLE
    reopenDatabaseInReadOnlyMode();
    final List<String> before = listDirectory();
    final TypeIndex index = database.getSchema().getType("Note").getAllIndexes(false).iterator().next();

    assertThatThrownBy(index::drop).isInstanceOf(DatabaseIsReadOnlyException.class);

    assertThat(index.isDropping()).as("the index is not being dropped").isFalse();
    assertThat(index.isReadyForQueries()).as("the index still serves the queries").isTrue();
    for (final IndexInternal subIndex : index.getIndexesOnBuckets())
      assertThat(subIndex.isUsable()).as("the sub-index " + subIndex.getName() + " is usable").isTrue();
    assertThat(index.get(new Object[] { 1 }).hasNext()).as("a lookup through the index").isTrue();
    assertThat(database.query("sql", "select from Note where rank = 1").stream().count()).isEqualTo(1);
    assertThat(listDirectory()).as("the files of a database open in read-only mode").isEqualTo(before);

    reopenDatabase();
    assertThat(database.getSchema().getType("Note").getAllIndexes(false)).hasSize(1);
    assertThat(database.countType("Note", true)).isEqualTo(1);
  }

  @Test
  void aFunctionLibraryOfTheSchemaFileIsRefusedAndANativeOneStaysInMemory() throws Exception {
    // A LIBRARY WRITTEN TO THE SCHEMA FILE (SQL, JAVASCRIPT, CYPHER) IS A SCHEMA CHANGE AND IS REFUSED, AS THE SQL STATEMENT IS
    assertRefusedWithoutTouchingTheDirectory(
        () -> database.getSchema().registerFunctionLibrary(new SQLFunctionLibraryDefinition(database, "sqllib")));

    // A LIBRARY BACKED BY NATIVE JAVA CODE IS NEVER IN THE SCHEMA FILE: ITS REGISTRATION IS IN MEMORY ONLY AND TOUCHES NO FILE, AS BEFORE
    reopenDatabaseInReadOnlyMode();
    final List<String> before = listDirectory();
    database.getSchema().registerFunctionLibrary(new JavaClassFunctionLibraryDefinition("javalib", Math.class));
    assertThat(database.getSchema().hasFunctionLibrary("javalib")).isTrue();
    assertThat(listDirectory()).as("the files of a database open in read-only mode").isEqualTo(before);

    reopenDatabase();
    assertThat(database.getSchema().hasFunctionLibrary("javalib")).isFalse();
    assertThat(database.getSchema().hasFunctionLibrary("sqllib")).isFalse();
  }

  /**
   * The refusal leaves the directory as it was, the read-only handle keeps answering its reads, and a read-write open finds every
   * record in place.
   */
  private void assertRefusedWithoutTouchingTheDirectory(final ThrowingCallable schemaChange) {
    reopenDatabaseInReadOnlyMode();
    final List<String> before = listDirectory();
    final FileTime directoryModifiedBefore = directoryModificationTime();

    assertThatThrownBy(schemaChange).isInstanceOf(DatabaseIsReadOnlyException.class);

    assertThat(listDirectory()).as("the files of a database open in read-only mode").isEqualTo(before);
    // A FILE MOVED AND MOVED BACK LEAVES THE LISTING AS IT WAS AND THE DIRECTORY'S MODIFICATION TIME NOT
    assertThat(directoryModificationTime()).as("no file was created, deleted or moved, not even to be put back").isEqualTo(directoryModifiedBefore);

    // THE REFUSAL LEFT NOTHING BEHIND IN THE HANDLE EITHER: THE SCHEMA IT ANSWERS AND THE READS IT SERVES ARE THE ONES OF BEFORE
    assertThat(database.getSchema().existsType("Other")).isFalse();
    assertThat(database.getSchema().existsType("Renamed")).isFalse();
    assertThat(database.getSchema().existsBucket("other_bucket")).isFalse();
    assertThat(database.getSchema().existsBucket("loose")).isTrue();
    assertThat(database.getSchema().getType("Note").existsProperty("title")).isFalse();
    assertThat(database.getSchema().getType("Note").getAllIndexes(false)).hasSize(1);
    assertThat(database.getSchema().getType("Note").getBuckets(false)).doesNotContain(database.getSchema().getBucketByName("loose"));
    assertThat(database.getSchema().getType("Person").getBuckets(false)).isNotEmpty();
    assertThat(database.query("sql", "select from Person").stream().count()).isEqualTo(2);
    assertThat(database.query("sql", "select from Knows").stream().count()).isEqualTo(1);
    assertThat(database.query("sql", "select from Note where rank = 1").stream().count()).isEqualTo(1);

    reopenDatabase();
    assertThat(database.countType("Person", true)).isEqualTo(2);
    assertThat(database.countType("Knows", true)).isEqualTo(1);
    assertThat(database.countType("Note", true)).isEqualTo(1);
    assertThat(database.getSchema().existsType("Other")).isFalse();
  }

  private FileTime directoryModificationTime() {
    try {
      return Files.getLastModifiedTime(Path.of(database.getDatabasePath()));
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private List<String> listDirectory() {
    final File[] files = new File(database.getDatabasePath()).listFiles();
    assertThat(files).isNotNull();
    return Arrays.stream(files).sorted(Comparator.comparing(File::getName)).map(f -> f.getName() + ":" + f.length())
        .collect(Collectors.toList());
  }
}
