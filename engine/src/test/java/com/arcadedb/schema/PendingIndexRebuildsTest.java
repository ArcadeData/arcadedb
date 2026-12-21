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
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The index definitions a truncate keeps in the schema while the indexes are gone (issue #14339): the extension
 * {@code pendingIndexRebuild} is written in the save that drops the indexes, follows the type through a rename or a drop, is emptied
 * by the creation of the index, and keeps a definition that cannot be built as failed instead of trying it at every open.
 */
class PendingIndexRebuildsTest extends TestHelper {

  @AfterEach
  void disarmFailPoints() {
    FailPoints.disarmAll();
  }

  @Test
  void theDropAndTheDefinitionsAreOneSave() throws IOException {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    final List<PendingIndexRebuild> definitions = definitionsOf("Doc");

    final long before = schema.getVersion();
    schema.dropIndexesKeepingDefinitions(definitions);
    assertThat(schema.getVersion()).as("the drop and the definitions are published by one write of schema.json").isEqualTo(before + 1);

    final JSONObject onDisk = schemaOnDisk();
    assertThat(onDisk.getJSONObject("types").getJSONObject("Doc").getJSONObject("indexes", new JSONObject()).keySet())
        .as("the save that holds the definitions holds no index of the type").isEmpty();
    final JSONObject pending = onDisk.getJSONObject("extensions").getJSONObject(LocalSchema.PENDING_INDEX_REBUILD);
    assertThat(pending.getInt("version")).isEqualTo(1);
    assertThat(pending.getJSONObject("indexes").keySet()).containsExactlyInAnyOrder("Doc[k]", "Doc[v]");

    assertThat(schema.getType("Doc").getAllIndexes(false)).isEmpty();
    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name).containsExactlyInAnyOrder("Doc[k]", "Doc[v]");
    assertThat(schema.getPendingIndexRebuild("Doc[k]").propertyNames()).containsExactly("k");

    // read back by an open that cannot write, which leaves them alone (issue #14339)
    database.close();
    database = factory.open(ComponentFile.MODE.READ_ONLY);
    assertThat(localSchema().getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name)
        .containsExactlyInAnyOrder("Doc[k]", "Doc[v]");

    // and created again by the next open that can
    database.close();
    database = factory.open();
    assertThat(localSchema().getPendingIndexRebuilds()).isEmpty();
    assertThat(localSchema().getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName)
        .containsExactlyInAnyOrder("Doc[k]", "Doc[v]");
  }

  @Test
  void theExtensionHoldsOnlyTheDefinition() throws IOException {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.body STRING");
    database.command("sql", "CREATE PROPERTY Doc.embedding ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Doc (body) FULL_TEXT METADATA {\"similarity\": \"BM25\"}");
    database.command("sql", "CREATE INDEX ON Doc (embedding) LSM_VECTOR METADATA {\"dimensions\": 3}");
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET body = 'the quick brown fox', embedding = [1.0, 2.0, 3.0]"));

    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    final JSONObject indexes = schemaOnDisk().getJSONObject("extensions").getJSONObject(LocalSchema.PENDING_INDEX_REBUILD)
        .getJSONObject("indexes");
    assertThat(indexes.keySet()).hasSize(2);
    for (final String name : indexes.keySet()) {
      final JSONObject definition = indexes.getJSONObject(name);
      assertThat(definition.has("buildState")).as("the build state of the dropped vector index is no definition").isFalse();
      assertThat(definition.has("indexName")).as("the file of the dropped vector index is no definition").isFalse();
      for (final String key : definition.keySet())
        assertThat(key.startsWith("ft_") && !key.equals("ft_fieldAnalyzersApplied"))
            .as("the corpus counters of the dropped full-text index are no definition: " + key).isFalse();
    }

    assertThat(schema.rebuildPendingIndexes(definition -> true)).isNull();
    assertThat(schema.getType("Doc").getAllIndexes(false)).hasSize(2);
  }

  @Test
  void creatingTheIndexRemovesItsDefinitionInTheSameSave() throws IOException {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    final long before = schema.getVersion();
    database.command("sql", "CREATE INDEX ON Doc (k) UNIQUE");
    assertThat(schema.getVersion()).isEqualTo(before + 1);
    assertThat(schema.getPendingIndexRebuild("Doc[k]")).isNull();
    assertThat(pendingOnDisk()).containsExactly("Doc[v]");

    // the same family on the same properties, under another name, replaces the definition too
    database.command("sql", "CREATE INDEX otherName ON Doc (v) NOTUNIQUE");
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
    assertThat(schemaOnDisk().getJSONObject("extensions", new JSONObject()).has(LocalSchema.PENDING_INDEX_REBUILD))
        .as("the extension is absent when it is empty").isFalse();
  }

  @Test
  void anIndexOfAnotherFamilyOnTheSamePropertiesLeavesTheDefinition() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    database.command("sql", "CREATE INDEX ON Doc (v) FULL_TEXT");
    assertThat(schema.getPendingIndexRebuild("Doc[v]")).as("a FULL_TEXT index does not replace a key index").isNotNull();
    database.command("sql", "CREATE INDEX ON Doc (k) COLUMNAR");
    assertThat(schema.getPendingIndexRebuild("Doc[k]")).as("a COLUMNAR index does not replace a key index").isNotNull();

    assertThat(schema.rebuildPendingIndexes(definition -> true)).isNull();
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
    final LocalDocumentType type = schema.getType("Doc");
    assertThat(type.getIndexByProperties(List.of("v"), Schema.INDEX_TYPE.LSM_TREE)).isNotNull();
    assertThat(type.getIndexByProperties(List.of("v"), Schema.INDEX_TYPE.FULL_TEXT)).isNotNull();
    assertThat(type.getIndexByProperties(List.of("k"), Schema.INDEX_TYPE.LSM_TREE).isUnique()).isTrue();
  }

  @Test
  void droppingTheTypeRemovesItsDefinitions() throws IOException {
    docWithTwoIndexes();
    database.command("sql", "CREATE DOCUMENT TYPE Other");
    database.command("sql", "CREATE PROPERTY Other.k STRING");
    database.command("sql", "CREATE INDEX ON Other (k) NOTUNIQUE");
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));
    schema.dropIndexesKeepingDefinitions(definitionsOf("Other"));

    database.command("sql", "DROP TYPE Doc");

    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name).containsExactly("Other[k]");
    assertThat(pendingOnDisk()).containsExactly("Other[k]");
  }

  @Test
  void renamingTheTypeMovesThem() throws IOException {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.k STRING");
    database.command("sql", "CREATE PROPERTY Doc.v STRING");
    database.command("sql", "CREATE INDEX ON Doc (k) UNIQUE");
    database.command("sql", "CREATE INDEX manualName ON Doc (v) NOTUNIQUE");
    database.command("sql", "ALTER TYPE Doc ALIASES DocAlias");
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    database.command("sql", "ALTER TYPE Doc NAME Renamed");

    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name)
        .as("a derived name follows the type, a manual one stays").containsExactlyInAnyOrder("Renamed[k]", "manualName");
    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::typeName).containsOnly("Renamed");
    assertThat(pendingOnDisk()).containsExactlyInAnyOrder("Renamed[k]", "manualName");

    // by an alias of the type
    database.command("sql", "ALTER TYPE DocAlias NAME Again");
    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name)
        .containsExactlyInAnyOrder("Again[k]", "manualName");
    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::typeName).containsOnly("Again");

    reopenDatabase();
    assertThat(localSchema().rebuildPendingIndexes(definition -> true)).isNull();
    assertThat(database.getSchema().getType("Again").getAllIndexes(false)).extracting(TypeIndex::getName)
        .containsExactlyInAnyOrder("Again[k]", "manualName");
    assertThat(localSchema().getPendingIndexRebuilds()).isEmpty();
  }

  @Test
  void aFailedRebuildIsMarkedAndNotTriedAgain() {
    docWithTwoIndexes();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'");
      database.command("sql", "INSERT INTO Doc SET k = 'b', v = 'y'");
    });
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));
    // written while the UNIQUE index is gone
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'z'"));

    final RuntimeException failure = schema.rebuildPendingIndexes(definition -> true);

    assertThat(failure).as("the first failure is answered").isNotNull();
    final PendingIndexRebuild failed = schema.getPendingIndexRebuild("Doc[k]");
    assertThat(failed).isNotNull();
    assertThat(failed.failure()).as("the cause is kept").containsIgnoringCase("duplicate");
    assertThat(schema.getPendingIndexRebuild("Doc[v]")).as("the other definitions are rebuilt").isNull();
    assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactly("Doc[v]");

    reopenDatabase();
    final LocalSchema reopened = localSchema();
    assertThat(reopened.getPendingIndexRebuild("Doc[k]").failure()).as("the mark survives a reopen").isEqualTo(failed.failure());
    assertThat(reopened.rebuildPendingIndexes(definition -> true)).as("a failed definition is not tried again").isNull();
    assertThat(reopened.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactly("Doc[v]");
    assertThat(reopened.getPendingIndexRebuild("Doc[k]").failure()).isEqualTo(failed.failure());
  }

  @Test
  void aRetryableFailureIsNotMarked() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      throw new ConcurrentModificationException("try again later");
    });
    final RuntimeException failure = schema.rebuildPendingIndexes(definition -> true);
    FailPoints.disarmAll();

    assertThat(failure).isInstanceOf(ConcurrentModificationException.class);
    assertThat(schema.getPendingIndexRebuild("Doc[k]").failure()).isNull();
    assertThat(schema.getPendingIndexRebuild("Doc[v]").failure()).isNull();

    // and the next attempt builds them
    assertThat(schema.rebuildPendingIndexes(definition -> true)).isNull();
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
    assertThat(schema.getType("Doc").getAllIndexes(false)).hasSize(2);
  }

  @Test
  void aDefinitionCreatedByAnotherCallerMeanwhileIsSkipped() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    // created after the list was read, before the definition is read again
    final RuntimeException failure = schema.rebuildPendingIndexes(definition -> {
      if (definition.name().equals("Doc[k]"))
        database.command("sql", "CREATE INDEX ON Doc (k) UNIQUE");
      return true;
    });

    assertThat(failure).as("an index another caller created is no failure").isNull();
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
    assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactlyInAnyOrder("Doc[k]", "Doc[v]");
  }

  @Test
  void aDefinitionCreatedByAnotherCallerDuringTheBuildIsSkipped() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    // created after the definition was read again, right before this caller builds it
    final AtomicBoolean once = new AtomicBoolean();
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (once.compareAndSet(false, true)) {
        database.command("sql", "CREATE INDEX ON Doc (k) UNIQUE");
        database.command("sql", "CREATE INDEX ON Doc (v) NOTUNIQUE");
      }
    });
    final RuntimeException failure = schema.rebuildPendingIndexes(definition -> true);
    FailPoints.disarmAll();

    assertThat(failure).as("an index another caller created is no failure").isNull();
    assertThat(schema.getPendingIndexRebuilds()).as("nothing marked as failed").isEmpty();
    assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactlyInAnyOrder("Doc[k]", "Doc[v]");
  }

  @Test
  void aRebuildInsideASchemaChangeIsRefused() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    // the build would wait for the async workers, which wait for the write lock the frame holds
    assertThatThrownBy(() -> schema.recordChange(() -> schema.rebuildPendingIndexes(definition -> true)))
        .satisfies(e -> assertThat(messagesOf(e)).contains("from inside a schema change"));
    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::failure).containsOnlyNulls();
    assertThat(schema.getPendingIndexRebuilds()).hasSize(2);
  }

  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // a hang detector: the walk of a cyclic cause chain used to never end
  void aFailureWithACyclicCauseChainIsMarked() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      final RuntimeException outer = new RuntimeException("outer");
      final RuntimeException inner = new RuntimeException("inner", outer);
      outer.initCause(inner);
      throw outer;
    });
    final RuntimeException failure = schema.rebuildPendingIndexes(definition -> true);
    FailPoints.disarmAll();

    assertThat(failure).hasMessage("outer");
    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::failure).containsOnly("outer");
  }

  @Test
  void aRenameOntoTheNameOfAnotherDefinitionKeepsBoth() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.k STRING");
    database.command("sql", "CREATE INDEX ON Doc (k) UNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE Other");
    database.command("sql", "CREATE PROPERTY Other.k STRING");
    // a manual name that is the one Doc renamed to Renamed derives
    database.getSchema().buildTypeIndex("Other", new String[] { "k" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false)
        .withIndexName("Renamed[k]").create();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));
    schema.dropIndexesKeepingDefinitions(definitionsOf("Other"));

    database.command("sql", "ALTER TYPE Doc NAME Renamed");

    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name)
        .as("neither definition is lost").containsExactlyInAnyOrder("Doc[k]", "Renamed[k]");
    assertThat(schema.getPendingIndexRebuild("Doc[k]").typeName()).isEqualTo("Renamed");
    assertThat(schema.getPendingIndexRebuild("Renamed[k]").typeName()).isEqualTo("Other");

    assertThat(schema.rebuildPendingIndexes(definition -> true)).isNull();
    assertThat(schema.getType("Renamed").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactly("Doc[k]");
    assertThat(schema.getType("Renamed").getAllIndexes(false).iterator().next().isUnique()).isTrue();
    assertThat(schema.getType("Other").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactly("Renamed[k]");
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
  }

  private static String messagesOf(final Throwable failure) {
    final StringBuilder messages = new StringBuilder();
    for (Throwable cause = failure; cause != null && messages.length() < 10_000; cause = cause.getCause())
      messages.append(cause.getMessage()).append('\n');
    return messages.toString();
  }

  @Test
  void aRunningTruncateHoldsItsDefinitionsFromOtherThreads() throws Exception {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    try (final AutoCloseable running = schema.truncateRunning(List.of("Doc[k]"))) {
      final RuntimeException[] other = new RuntimeException[1];
      final Thread thread = new Thread(() -> other[0] = schema.rebuildPendingIndexes(definition -> true));
      thread.start();
      thread.join();
      assertThat(other[0]).isNull();
      assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name)
          .as("another thread skips the definitions of a running truncate").containsExactly("Doc[k]");
    }
    assertThat(schema.rebuildPendingIndexes(definition -> true)).isNull();
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
  }

  @Test
  void forgettingADefinitionRemovesIt() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    assertThat(schema.forgetPendingIndexRebuild("Doc[k]")).isTrue();
    assertThat(schema.forgetPendingIndexRebuild("Doc[k]")).isFalse();
    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name).containsExactly("Doc[v]");
  }

  @Test
  void theReservedExtensionCannotBeSet() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    assertThatThrownBy(() -> schema.setExtension(LocalSchema.PENDING_INDEX_REBUILD, new JSONObject()))
        .isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> schema.setExtension(LocalSchema.PENDING_INDEX_REBUILD, null)).isInstanceOf(SchemaException.class);
    assertThat(schema.getPendingIndexRebuilds()).hasSize(2);

    final JSONObject copy = schema.getExtension(LocalSchema.PENDING_INDEX_REBUILD);
    assertThat(copy.getJSONObject("indexes").keySet()).containsExactlyInAnyOrder("Doc[k]", "Doc[v]");
    copy.getJSONObject("indexes").remove("Doc[k]");
    assertThat(schema.getPendingIndexRebuilds()).as("getExtension answers a copy").hasSize(2);
  }

  private void docWithTwoIndexes() {
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.k STRING");
    database.command("sql", "CREATE PROPERTY Doc.v STRING");
    database.command("sql", "CREATE INDEX ON Doc (k) UNIQUE");
    database.command("sql", "CREATE INDEX ON Doc (v) NOTUNIQUE");
  }

  private List<PendingIndexRebuild> definitionsOf(final String typeName) {
    return database.getSchema().getType(typeName).getAllIndexes(false).stream().map(PendingIndexRebuild::of).toList();
  }

  private LocalSchema localSchema() {
    return (LocalSchema) database.getSchema().getEmbedded();
  }

  private JSONObject schemaOnDisk() throws IOException {
    return new JSONObject(FileUtils.readFileAsString(localSchema().getConfigurationFile()));
  }

  private List<String> pendingOnDisk() throws IOException {
    return List.copyOf(schemaOnDisk().getJSONObject("extensions").getJSONObject(LocalSchema.PENDING_INDEX_REBUILD)
        .getJSONObject("indexes").keySet());
  }
}
