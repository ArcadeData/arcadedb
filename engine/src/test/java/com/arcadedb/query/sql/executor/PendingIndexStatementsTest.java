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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.index.Index;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.PendingIndexRebuild;
import com.arcadedb.schema.Schema;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FailPoints;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.arcadedb.query.sql.executor.TruncateTypeCrashTest.assertADuplicateIsRefused;
import static com.arcadedb.query.sql.executor.TruncateTypeCrashTest.createIndexedType;
import static com.arcadedb.query.sql.executor.TruncateTypeCrashTest.definitions;
import static com.arcadedb.query.sql.executor.TruncateTypeCrashTest.schema;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The statements that act on the definition of an index a truncate dropped and could not create again (issue #14339): it is listed,
 * rebuilt, dropped, replaced, or created again by the next truncate, and an open that cannot write leaves it alone.
 */
class PendingIndexStatementsTest extends TestHelper {
  private static final String UNIQUE_INDEX = "Doc[id]";

  enum Remedy {REBUILD_INDEX, DROP_INDEX, CREATE_INDEX, TRUNCATE_AGAIN}

  @AfterEach
  void cleanUp() {
    FailPoints.disarmAll();
    factory.setReplicatedNode(false);
  }

  @ParameterizedTest
  @EnumSource(Remedy.class)
  void aDefinitionThatCannotBeRebuiltLivesUntilItIsHandled(final Remedy remedy) {
    createIndexedType(database, "Doc");
    final Map<String, Map<String, Object>> before = definitions(database);
    truncateWithDuplicatesWrittenMeanwhile();

    // the open neither fails nor tries again
    reopenDatabase();
    final PendingIndexRebuild failed = schema(database).getPendingIndexRebuild(UNIQUE_INDEX);
    assertThat(failed).isNotNull();
    assertThat(failed.failure()).isNotNull();
    assertThat(database.getSchema().existsIndex(UNIQUE_INDEX)).isFalse();
    assertThat(database.getSchema().existsIndex("Doc[text]")).isTrue();

    // the type is served by scan
    try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE id = -1")) {
      assertThat(rs.stream().count()).isEqualTo(2);
    }

    // and the definition is listed, not valid, with its cause
    final Result listed = listedIndex(UNIQUE_INDEX);
    assertThat(listed).isNotNull();
    assertThat(listed.<Boolean>getProperty("valid")).isFalse();
    assertThat(listed.<Boolean>getProperty("unique")).isTrue();
    assertThat(listed.<String>getProperty("upgradeWarning")).contains(failed.failure());

    switch (remedy) {
    case REBUILD_INDEX -> {
      // refused for the duplicates still there, not for any other reason
      assertThatThrownBy(() -> database.command("sql", "REBUILD INDEX `" + UNIQUE_INDEX + "`").close())
          .hasStackTraceContaining("Duplicated key");
      assertThat(schema(database).getPendingIndexRebuild(UNIQUE_INDEX)).isNotNull();

      database.transaction(() -> database.command("sql", "DELETE FROM Doc WHERE id = -1 LIMIT 1").close());
      try (final ResultSet rs = database.command("sql", "REBUILD INDEX `" + UNIQUE_INDEX + "`")) {
        assertThat(rs.next().<List<String>>getProperty("indexes")).containsExactly(UNIQUE_INDEX);
      }
      assertThat(definitions(database)).isEqualTo(before);
      assertADuplicateIsRefused(database, "Doc");
    }
    case DROP_INDEX -> {
      database.command("sql", "DROP INDEX `" + UNIQUE_INDEX + "`").close();
      assertThat(database.getSchema().existsIndex(UNIQUE_INDEX)).isFalse();
      assertThat(listedIndex(UNIQUE_INDEX)).isNull();
    }
    case CREATE_INDEX -> {
      database.command("sql", "CREATE INDEX ON Doc (id) NOTUNIQUE").close();
      assertThat(database.getSchema().getIndexByName(UNIQUE_INDEX).isUnique()).isFalse();
      assertThat(listedIndex(UNIQUE_INDEX).<Boolean>getProperty("valid")).isTrue();
    }
    case TRUNCATE_AGAIN -> {
      database.command("sql", "TRUNCATE TYPE Doc").close();
      assertThat(database.countType("Doc", false)).isZero();
      assertThat(definitions(database)).isEqualTo(before);
      assertADuplicateIsRefused(database, "Doc");
    }
    }

    assertThat(schema(database).getPendingIndexRebuilds()).isEmpty();
    assertThat(schema(database).getExtension(LocalSchema.PENDING_INDEX_REBUILD)).isNull();
    reopenDatabase();
    assertThat(schema(database).getPendingIndexRebuilds()).isEmpty();
  }

  @Test
  void dropIndexStarForgetsThemAll() {
    createIndexedType(database, "Doc");
    truncateWithDuplicatesWrittenMeanwhile();
    // one more, not failed: its index is gone and the definition waits
    final LocalSchema schema = schema(database);
    schema.dropIndexesKeepingDefinitions(List.of(PendingIndexRebuild.of((TypeIndex) database.getSchema().getIndexByName("Doc[code]"))));
    assertThat(schema.getPendingIndexRebuilds()).hasSize(2);

    try (final ResultSet rs = database.command("sql", "DROP INDEX *")) {
      final List<String> dropped = new ArrayList<>();
      rs.stream().forEach(r -> dropped.add(r.getProperty("indexName")));
      assertThat(dropped).contains(UNIQUE_INDEX, "Doc[code]", "Doc[text]");
    }

    assertThat(database.getSchema().getIndexes()).isEmpty();
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
    assertThat(schema.getExtension(LocalSchema.PENDING_INDEX_REBUILD)).isNull();
    reopenDatabase();
    assertThat(database.getSchema().getIndexes()).isEmpty();
  }

  @Test
  void aReadOnlyOpenRebuildsNothing() {
    createIndexedType(database, "Doc");
    final Map<String, Map<String, Object>> before = definitions(database);
    keepEveryDefinitionAndDropTheIndexes();

    database.close();
    database = factory.open(ComponentFile.MODE.READ_ONLY);
    assertThat(database.getSchema().getIndexes()).isEmpty();
    assertThat(schema(database).getPendingIndexRebuilds()).hasSize(before.size());

    database.close();
    database = factory.open();
    assertThat(definitions(database)).isEqualTo(before);
    assertThat(schema(database).getPendingIndexRebuilds()).isEmpty();
  }

  /** On a node of a cluster the leader creates them, through the replicated schema. */
  @Test
  void anOpenOnAReplicatedNodeRebuildsNothing() {
    createIndexedType(database, "Doc");
    final Map<String, Map<String, Object>> before = definitions(database);
    keepEveryDefinitionAndDropTheIndexes();

    database.close();
    factory.setReplicatedNode(true);
    database = factory.open();
    assertThat(database.getSchema().getIndexes()).isEmpty();
    assertThat(schema(database).getPendingIndexRebuilds()).hasSize(before.size());

    database.close();
    factory.setReplicatedNode(false);
    database = factory.open();
    assertThat(definitions(database)).isEqualTo(before);
  }

  /** The entry is internal: an import does not install the one of another database, and keeps the one of this database. */
  @Test
  void anImportLeavesTheReservedExtensionOut() {
    createIndexedType(database, "Doc");
    final LocalSchema schema = schema(database);
    schema.dropIndexesKeepingDefinitions(List.of(PendingIndexRebuild.of((TypeIndex) database.getSchema().getIndexByName("Doc[code]"))));
    final JSONObject own = schema.getExtension(LocalSchema.PENDING_INDEX_REBUILD);

    final JSONObject foreign = new JSONObject(own.toString());
    foreign.getJSONObject("indexes").put("Other[x]", foreign.getJSONObject("indexes").getJSONObject("Doc[code]"));
    final JSONObject exported = new JSONObject().put("extensions",
        new JSONObject().put(LocalSchema.PENDING_INDEX_REBUILD, foreign).put("someModule", new JSONObject().put("mode", "fast")));

    assertThat(schema.restoreSchemaMembersFromJSON(exported, LocalSchema.SchemaMemberSource.IMPORTED_FILE)).isZero();

    assertThat(schema.getExtension("someModule").getString("mode")).isEqualTo("fast");
    assertThat(schema.getExtension(LocalSchema.PENDING_INDEX_REBUILD).toMap()).isEqualTo(own.toMap());
  }

  /**
   * The index REBUILD INDEX creates from a definition is not always named as the definition: a FULL_TEXT index created on the same
   * properties meanwhile takes the derived name. The statement answers the index it created and counts the type of the definition.
   */
  @Test
  void rebuildIndexAnswersTheIndexItCreated() {
    database.command("sql", "CREATE DOCUMENT TYPE Note");
    database.command("sql", "CREATE PROPERTY Note.k STRING");
    database.command("sql", "CREATE INDEX ON Note (k) NOTUNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO Note SET k = 'a'"));
    final LocalSchema schema = schema(database);
    schema.dropIndexesKeepingDefinitions(List.of(PendingIndexRebuild.of((TypeIndex) database.getSchema().getIndexByName("Note[k]"))));

    // after the statement found no index of the name, before the definition is built
    final AtomicBoolean once = new AtomicBoolean();
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (once.compareAndSet(false, true))
        database.command("sql", "CREATE INDEX ON Note (k) FULL_TEXT").close();
    });
    final Result result;
    try (final ResultSet rs = database.command("sql", "REBUILD INDEX `Note[k]`")) {
      result = rs.next();
    } finally {
      FailPoints.disarmAll();
    }

    assertThat(database.getSchema().getIndexByName("Note[k]").getType()).isEqualTo(Schema.INDEX_TYPE.FULL_TEXT);
    final TypeIndex created = schema.getType("Note").getIndexByProperties(List.of("k"), Schema.INDEX_TYPE.LSM_TREE);
    assertThat(created).isNotNull();
    assertThat(created.getName()).isNotEqualTo("Note[k]");
    assertThat(result.<List<String>>getProperty("indexes")).containsExactly(created.getName());
    assertThat(result.<Long>getProperty("totalIndexed")).isEqualTo(1L);
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
  }

  /**
   * REBUILD INDEX of a definition counts the records the build indexed: those of the subtypes too, as an index of a type covers them.
   * It counted the records of the declaring type alone, and answered 0 for a parent with no record of its own.
   */
  @Test
  void rebuildIndexOfADefinitionCountsTheRecordsOfTheSubtypes() {
    database.command("sql", "CREATE DOCUMENT TYPE Parent");
    database.command("sql", "CREATE PROPERTY Parent.k STRING");
    database.command("sql", "CREATE DOCUMENT TYPE Child EXTENDS Parent");
    database.command("sql", "CREATE INDEX ON Parent (k) NOTUNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO Child SET k = 'a'"));
    final LocalSchema schema = schema(database);
    schema.dropIndexesKeepingDefinitions(List.of(PendingIndexRebuild.of((TypeIndex) database.getSchema().getIndexByName("Parent[k]"))));

    final Result result;
    try (final ResultSet rs = database.command("sql", "REBUILD INDEX `Parent[k]`")) {
      result = rs.next();
    }

    assertThat(result.<Long>getProperty("totalIndexed")).isEqualTo(1L);
    try (final ResultSet rs = database.query("sql", "SELECT FROM Parent WHERE k = 'a'")) {
      assertThat(rs.stream().count()).isEqualTo(1L);
    }
  }

  /** The truncate drops the indexes, then two records with the same key are written before the unique index is created again. */
  private void truncateWithDuplicatesWrittenMeanwhile() {
    final AtomicBoolean written = new AtomicBoolean();
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (written.compareAndSet(false, true))
        database.transaction(() -> {
          database.newDocument("Doc").set("id", -1, "text", "dup", "code", "dup").save();
          database.newDocument("Doc").set("id", -1, "text", "dup", "code", "dup").save();
        });
    });
    try {
      assertThatThrownBy(() -> database.command("sql", "TRUNCATE TYPE Doc").close()).hasStackTraceContaining("Duplicated key");
    } finally {
      FailPoints.disarmAll();
    }

    // the definition stays, marked as failed, and the other indexes are there
    assertThat(schema(database).getPendingIndexRebuild(UNIQUE_INDEX).failure()).isNotNull();
    assertThat(database.getSchema().existsIndex(UNIQUE_INDEX)).isFalse();
    assertThat(database.getSchema().existsIndex("Doc[text]")).isTrue();
    assertThat(database.getSchema().existsIndex("Doc[code]")).isTrue();
  }

  private void keepEveryDefinitionAndDropTheIndexes() {
    final List<PendingIndexRebuild> definitions = new ArrayList<>();
    for (final Index index : database.getSchema().getIndexes())
      if (index instanceof TypeIndex typeIndex)
        definitions.add(PendingIndexRebuild.of(typeIndex));
    schema(database).dropIndexesKeepingDefinitions(definitions);
    assertThat(database.getSchema().getIndexes()).isEmpty();
  }

  private Result listedIndex(final String name) {
    try (final ResultSet rs = database.query("sql", "SELECT FROM schema:indexes WHERE name = ?", name)) {
      return rs.hasNext() ? rs.next() : null;
    }
  }
}
