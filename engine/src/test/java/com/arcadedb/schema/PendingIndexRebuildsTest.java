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
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.File;
import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.logging.Level;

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

  /**
   * A definition marked as failed is reported with a SEVERE line the first time this process sees it, and only at FINE by the next runs
   * (each election of a leader, each open), which would otherwise repeat the same SEVERE line every time.
   */
  @Test
  void aFailedDefinitionIsLoggedSevereOncePerProcess() {
    docWithTwoIndexes();
    // a key of its own, so no other test of this process logged the same failure before
    final String key = "k-" + UUID.randomUUID();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = ?, v = 'x'", key));
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = ?, v = 'z'", key));
    assertThat(schema.rebuildPendingIndexes(definition -> true)).isNotNull();
    assertThat(schema.getPendingIndexRebuild("Doc[k]").failure()).isNotNull();

    final List<String> logged = new CopyOnWriteArrayList<>();
    final Logger original = LogManager.instance().getLogger();
    LogManager.instance().setLogger(capturing(original, logged));
    try {
      schema.rebuildPendingIndexesAsLeader(definition -> true);
      schema.rebuildPendingIndexesAsLeader(definition -> true);
      database.close();
      database = factory.open();
      localSchema().rebuildPendingIndexesAsLeader(definition -> true);
    } finally {
      LogManager.instance().setLogger(original);
    }

    final List<String> reports = logged.stream().filter(line -> line.contains("is not tried again") && line.contains("Doc[k]")).toList();
    assertThat(reports).as("one report per run").hasSize(4);
    assertThat(reports.stream().filter(line -> line.startsWith("SEVERE "))).as("SEVERE the first time only").hasSize(1);
    assertThat(reports.stream().filter(line -> line.startsWith("FINE "))).as("FINE afterwards").hasSize(3);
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

  /**
   * A transaction block that committed part of its work reports a retryable refusal as a {@link TransactionException} carrying it as
   * a SUPPRESSED exception, not as its cause: how the build of an index on a leader that is stopping fails. The definition stays
   * unmarked, for the next leader to build.
   */
  @Test
  void aRetryableFailureSuppressedByAPartialCommitIsNotMarked() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      final TransactionException partial = new TransactionException("Transaction block committed part of its work before failing");
      partial.addSuppressed(new NeedRetryException("Raft transaction broker is not available (server may be stopping)"));
      throw new SchemaException("Error on creating index", partial);
    });
    final RuntimeException failure = schema.rebuildPendingIndexes(definition -> true);
    FailPoints.disarmAll();

    assertThat(failure).isInstanceOf(SchemaException.class);
    assertThat(schema.getPendingIndexRebuilds()).hasSize(2).extracting(PendingIndexRebuild::failure).containsOnlyNulls();

    assertThat(schema.rebuildPendingIndexes(definition -> true)).isNull();
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
  }

  /**
   * A build interrupted by the shutdown of the node that runs it: whatever it fails with (the interrupt in the chain, a channel closed
   * by it, or a generic error while the thread is interrupted), the definition stays unmarked, for the next leader or open to build. A
   * FAILED mark would need an operator's REBUILD INDEX.
   */
  @Test
  void aBuildInterruptedByAShutdownIsNotMarked() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    assertNotMarkedWhenTheBuildFails(schema, () -> new SchemaException("Error on creating index", new InterruptedException("stopping")));

    assertNotMarkedWhenTheBuildFails(schema, () -> {
      final TransactionException partial = new TransactionException("Transaction block committed part of its work before failing");
      partial.addSuppressed(new ClosedByInterruptException());
      return new SchemaException("Error on creating index", partial);
    });

    assertNotMarkedWhenTheBuildFails(schema, () -> {
      Thread.currentThread().interrupt();
      return new IndexException("Error on building the index: the page could not be read");
    });
    assertThat(Thread.interrupted()).as("the build left the interrupt for its caller").isTrue();

    assertThat(schema.rebuildPendingIndexes(definition -> true)).isNull();
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
  }

  private static void assertNotMarkedWhenTheBuildFails(final LocalSchema schema, final Supplier<RuntimeException> failure) {
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      throw failure.get();
    });
    final RuntimeException thrown;
    try {
      thrown = schema.rebuildPendingIndexes(definition -> true);
    } finally {
      FailPoints.disarmAll();
    }
    assertThat(thrown).isNotNull();
    assertThat(schema.getPendingIndexRebuilds()).hasSize(2).extracting(PendingIndexRebuild::failure).containsOnlyNulls();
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

  /**
   * A truncate of the type while a rebuild (the leader's recovery, a REBUILD INDEX) is about to build one of its definitions: the
   * rebuild holds the definition while it builds it, so the truncate is refused with a retryable conflict before it drops or deletes
   * anything. Before, the truncate claimed and dropped between the rebuild's check and its build, the build then made the index live
   * under the truncate's deletes (#4352) and removed the definition the truncate had just recorded.
   */
  @Test
  @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // a hang detector, not a bound
  void aTruncateDuringTheRebuildOfItsDefinitionIsRefusedBeforeItDropsAnything() {
    docWithTwoIndexes();
    database.transaction(() -> {
      database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'");
      database.command("sql", "INSERT INTO Doc SET k = 'b', v = 'y'");
    });
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    // the rebuild of this thread checked and read its first definition, and has not built it yet: a truncate of the type runs now
    final Thread rebuilder = Thread.currentThread();
    final Throwable[] truncateFailure = new Throwable[1];
    final AtomicBoolean once = new AtomicBoolean();
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (Thread.currentThread() != rebuilder || !once.compareAndSet(false, true))
        return;
      final CountDownLatch ended = new CountDownLatch(1);
      final Thread truncate = new Thread(() -> {
        try {
          database.command("sql", "TRUNCATE TYPE Doc").close();
        } catch (final Throwable e) {
          truncateFailure[0] = e;
        } finally {
          ended.countDown();
        }
      });
      truncate.start();
      awaitLatch(ended);
    });

    final RuntimeException failure;
    try {
      failure = schema.rebuildPendingIndexes(definition -> true);
    } finally {
      FailPoints.disarmAll();
    }

    assertThat(once.get()).as("the truncate ran during the rebuild").isTrue();
    assertThat(truncateFailure[0]).as("the truncate is refused").isNotNull();
    assertThat(causesOf(truncateFailure[0])).as("with a retryable conflict").anyMatch(ConcurrentModificationException.class::isInstance);
    assertThat(database.countType("Doc", false)).as("nothing deleted").isEqualTo(2);
    assertThat(failure).as("the rebuild built its definitions").isNull();
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
    assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactlyInAnyOrder("Doc[k]", "Doc[v]");

    // once the rebuild ended, the truncate runs
    database.command("sql", "TRUNCATE TYPE Doc").close();
    assertThat(database.countType("Doc", false)).isZero();
    assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactlyInAnyOrder("Doc[k]", "Doc[v]");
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

  /**
   * A truncate that finds the indexes of the type claimed by a truncate running in another thread is refused before it drops
   * anything: taking the claim over made the running one skip the definitions when it created its indexes again, and report
   * success with the UNIQUE index missing.
   */
  @Test
  void aSecondTruncateOfTheSameIndexesIsRefusedBeforeItDropsAnything() throws Exception {
    docWithTwoIndexes();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'"));
    final LocalSchema schema = localSchema();

    // the truncate of this thread, which claimed the index and has not dropped it yet
    try (final LocalSchema.TruncateClaim running = schema.truncateRunning(List.of("Doc[k]"))) {
      final Throwable[] refused = new Throwable[1];
      final Thread second = new Thread(() -> {
        try {
          database.command("sql", "TRUNCATE TYPE Doc").close();
        } catch (final Throwable e) {
          refused[0] = e;
        }
      });
      second.start();
      second.join();

      assertThat(refused[0]).as("the second truncate is refused").isNotNull();
      assertThat(causesOf(refused[0])).as("with a retryable conflict").anyMatch(ConcurrentModificationException.class::isInstance);
      assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName)
          .as("nothing dropped").containsExactlyInAnyOrder("Doc[k]", "Doc[v]");
      assertThat(schema.getPendingIndexRebuilds()).isEmpty();
      assertThat(scannedCount("Doc")).as("nothing deleted").isEqualTo(1);

      // what the refused one claimed is released: another thread claims it
      final Throwable[] claimed = new Throwable[1];
      final Thread third = new Thread(() -> {
        try (final LocalSchema.TruncateClaim claim = schema.truncateRunning(List.of("Doc[v]"))) {
          // claimed
        } catch (final Throwable e) {
          claimed[0] = e;
        }
      });
      third.start();
      third.join();
      assertThat(claimed[0]).isNull();
    }

    // once the first one ends, the truncate runs
    database.command("sql", "TRUNCATE TYPE Doc").close();
    assertThat(scannedCount("Doc")).isZero();
    assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactlyInAnyOrder("Doc[k]", "Doc[v]");
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
  }

  /**
   * A rename moves the definitions to the names the new type derives, while the running truncate creates its indexes again by the
   * names it claimed: nothing would create them. Refused while the truncate runs, on the type and on a type above the one truncated.
   */
  @Test
  void aRenameIsRefusedWhileATruncateOfTheTypeRuns() {
    docWithTwoIndexes();
    database.command("sql", "CREATE DOCUMENT TYPE Sub EXTENDS Doc");
    database.command("sql", "CREATE PROPERTY Sub.s STRING");
    database.command("sql", "CREATE INDEX ON Sub (s) NOTUNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE Other");
    final LocalSchema schema = localSchema();

    // claimed, the indexes not dropped yet
    try (final LocalSchema.TruncateClaim running = schema.truncateRunning(List.of("Doc[k]", "Doc[v]"))) {
      assertThatThrownBy(() -> database.command("sql", "ALTER TYPE Doc NAME Renamed"))
          .satisfies(e -> assertThat(messagesOf(e)).contains("while a TRUNCATE TYPE runs on 'Doc'"));
    }

    // claimed, the indexes dropped and their definitions held
    schema.dropIndexesKeepingDefinitions(definitionsOf("Sub"));
    try (final LocalSchema.TruncateClaim running = schema.truncateRunning(List.of("Sub[s]"))) {
      assertThatThrownBy(() -> database.command("sql", "ALTER TYPE Sub NAME Renamed"))
          .satisfies(e -> assertThat(messagesOf(e)).contains("while a TRUNCATE TYPE runs on 'Sub'"));
      assertThatThrownBy(() -> database.command("sql", "ALTER TYPE Doc NAME Renamed"))
          .as("the type above the one truncated").satisfies(e -> assertThat(messagesOf(e)).contains("while a TRUNCATE TYPE runs on 'Sub'"));
      assertThat(schema.existsType("Doc")).isTrue();
      assertThat(schema.existsType("Sub")).isTrue();
      assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name).containsExactly("Sub[s]");

      // a type the truncate does not touch
      database.command("sql", "ALTER TYPE Other NAME Another");
      assertThat(schema.existsType("Another")).isTrue();
    }

    // once it ends, the rename moves the definition
    database.command("sql", "ALTER TYPE Sub NAME Renamed");
    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name).containsExactly("Renamed[s]");
  }

  /** A drop that is refused puts back the definitions held before as they were: a failed one stays marked as failed. */
  @Test
  void aRefusedDropKeepsTheFailureMarksItFound() {
    docWithTwoIndexes();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'"));
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'y'"));
    assertThat(schema.rebuildPendingIndexes(definition -> true)).isNotNull();
    final String failure = schema.getPendingIndexRebuild("Doc[k]").failure();
    assertThat(failure).isNotNull();

    // a truncate collects the held definition with its mark cleared, and an index whose drop is refused
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE EDGE TYPE Link UNIQUE");
    final TypeIndex constraint = (TypeIndex) database.getSchema().getIndexByName(LocalEdgeType.uniqueIndexName("Link"));
    assertThatThrownBy(() -> schema.dropIndexesKeepingDefinitions(
        List.of(schema.getPendingIndexRebuild("Doc[k]").withoutFailure(), PendingIndexRebuild.of(constraint))))
        .isInstanceOf(SchemaException.class);

    assertThat(schema.getPendingIndexRebuild("Doc[k]").failure()).as("the mark of the held definition").isEqualTo(failure);
    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name).containsExactly("Doc[k]");
    assertThat(database.getSchema().existsIndex(constraint.getName())).isTrue();
  }

  /**
   * A definition whose type has an index of its family on its properties already (what a node that does not know the definitions
   * leaves) is replaced by it, as a CREATE INDEX replaces it: the build is not tried, which was refused as a duplicate at every open
   * and marked the definition as failed.
   */
  @Test
  void aDefinitionWhoseIndexIsThereAlreadyIsForgotten() throws IOException {
    final List<String> logged = openWithADefinitionBesideAnIndexOfItsFamily(true);

    assertThat(localSchema().getPendingIndexRebuilds()).as("forgotten, not marked as failed").isEmpty();
    assertThat(localSchema().getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName)
        .containsExactlyInAnyOrder("otherName", "Doc[v]");
    assertThat(logged).as("no failure, no constraint lost").noneMatch(line -> line.startsWith("SEVERE"))
        .noneMatch(line -> line.startsWith("WARNING") && line.contains("UNIQUE"));
  }

  /** The same, when the index there is not UNIQUE and the definition was: the constraint lost is a WARNING that names it. */
  @Test
  void aUniqueDefinitionForgottenForANotUniqueIndexIsAWarning() throws IOException {
    final List<String> logged = openWithADefinitionBesideAnIndexOfItsFamily(false);

    assertThat(localSchema().getPendingIndexRebuilds()).isEmpty();
    assertThat(localSchema().getType("Doc").getIndexByProperties(List.of("k"), Schema.INDEX_TYPE.LSM_TREE).isUnique()).isFalse();
    assertThat(logged).anyMatch(line -> line.startsWith("WARNING") && line.contains("UNIQUE") && line.contains("Doc[k]"));
  }

  /** {@code Doc[k]} UNIQUE recorded as a definition in {@code schema.json} while {@code otherName} is on {@code k}, then an open. */
  private List<String> openWithADefinitionBesideAnIndexOfItsFamily(final boolean existingIsUnique) throws IOException {
    docWithTwoIndexes();
    final JSONObject definition = PendingIndexRebuild.of((TypeIndex) database.getSchema().getIndexByName("Doc[k]")).toJSON();
    database.command("sql", "DROP INDEX `Doc[k]`");
    database.command("sql", "CREATE INDEX otherName ON Doc (k) " + (existingIsUnique ? "UNIQUE" : "NOTUNIQUE"));
    writePendingOnDisk(new JSONObject().put("version", PendingIndexRebuilds.VERSION)
        .put("indexes", new JSONObject().put("Doc[k]", definition)));
    return openCapturingTheLog();
  }

  /** Closes the database, writes {@code pending} as the extension in its {@code schema.json}. */
  private void writePendingOnDisk(final JSONObject pending) throws IOException {
    final File file = localSchema().getConfigurationFile();
    database.close();
    final JSONObject onDisk = new JSONObject(FileUtils.readFileAsString(file));
    if (!onDisk.has("extensions"))
      onDisk.put("extensions", new JSONObject());
    onDisk.getJSONObject("extensions").put(LocalSchema.PENDING_INDEX_REBUILD, pending);
    FileUtils.writeFile(file, onDisk.toString());
  }

  /** Opens the database, and answers what was logged by the open, as {@code LEVEL message [args]}. */
  private List<String> openCapturingTheLog() {
    final List<String> logged = new CopyOnWriteArrayList<>();
    final Logger original = LogManager.instance().getLogger();
    LogManager.instance().setLogger(capturing(original, logged));
    try {
      database = factory.open();
    } finally {
      LogManager.instance().setLogger(original);
    }
    return logged;
  }

  private static Logger capturing(final Logger delegate, final List<String> logged) {
    return new Logger() {
      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6,
          final Object arg7, final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12,
          final Object arg13, final Object arg14, final Object arg15, final Object arg16, final Object arg17) {
        logged.add(level.getName() + " " + message + " " + Arrays.asList(arg1, arg2, arg3, arg4, arg5, arg6));
        delegate.log(requester, level, message, exception, context, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11,
            arg12, arg13, arg14, arg15, arg16, arg17);
      }

      @Override
      public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
          final Object... args) {
        logged.add(level.getName() + " " + message + " " + Arrays.toString(args));
        delegate.log(requester, level, message, exception, context, args);
      }

      @Override
      public void flush() {
        delegate.flush();
      }
    };
  }

  /**
   * A truncate that claims and drops the indexes between the checks of a rename and the frame that moves its files: the frame refuses
   * the rename. Before, the frame moved the definitions to the derived names of the new type, the truncate created nothing by the names
   * it claimed, and the type lost its UNIQUE index until the next open.
   */
  @Test
  @Timeout(value = 120, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // a hang detector, not a bound
  void aTruncateThatDropsBeforeTheFrameOfARenameRefusesTheRename() throws Exception {
    docWithTwoIndexes();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'"));
    final LocalSchema schema = localSchema();

    final CountDownLatch dropped = new CountDownLatch(1);
    final CountDownLatch renameEnded = new CountDownLatch(1);
    final Throwable[] truncateFailure = new Throwable[1];
    final Thread truncate = new Thread(() -> {
      try {
        database.command("sql", "TRUNCATE TYPE Doc").close();
      } catch (final Throwable e) {
        truncateFailure[0] = e;
      }
    });
    // the truncate stops once it dropped the indexes and deleted the records, before it creates the first index again
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (Thread.currentThread() == truncate && dropped.getCount() > 0) {
        dropped.countDown();
        awaitLatch(renameEnded);
      }
    });
    // the rename passed the checks before its frame: the truncate claims and drops now
    final AtomicBoolean once = new AtomicBoolean();
    FailPoints.arm(FailPoints.TYPE_RENAME_BEFORE_FRAME, point -> {
      if (once.compareAndSet(false, true)) {
        truncate.start();
        awaitLatch(dropped);
      }
    });

    try {
      assertThatThrownBy(() -> database.command("sql", "ALTER TYPE Doc NAME Renamed"))
          .satisfies(e -> assertThat(messagesOf(e)).contains("while a TRUNCATE TYPE runs on 'Doc'"));
    } finally {
      renameEnded.countDown();
      truncate.join();
      FailPoints.disarmAll();
    }

    assertThat(truncateFailure[0]).isNull();
    assertThat(schema.existsType("Renamed")).isFalse();
    assertThat(scannedCount("Doc")).isZero();
    assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactlyInAnyOrder("Doc[k]", "Doc[v]");
    assertThat(schema.getType("Doc").getIndexByProperties(List.of("k"), Schema.INDEX_TYPE.LSM_TREE).isUnique()).isTrue();
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
  }

  /**
   * A rename between the read of the definitions by a truncate and their drop: the definitions name indexes that are gone under those
   * names, of a type that is gone. The drop refuses them with a retryable conflict before it drops or records anything.
   */
  @Test
  void aRenameBeforeTheDropOfATruncateRefusesTheTruncate() {
    docWithTwoIndexes();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'"));
    final LocalSchema schema = localSchema();

    final AtomicBoolean once = new AtomicBoolean();
    FailPoints.arm(FailPoints.TRUNCATE_BEFORE_CLAIM, point -> {
      if (once.compareAndSet(false, true))
        database.command("sql", "ALTER TYPE Doc NAME Renamed");
    });
    try {
      assertThatThrownBy(() -> database.command("sql", "TRUNCATE TYPE Doc").close())
          .satisfies(e -> assertThat(causesOf(e)).anyMatch(ConcurrentModificationException.class::isInstance));
    } finally {
      FailPoints.disarmAll();
    }

    assertThat(schema.existsType("Renamed")).isTrue();
    assertThat(scannedCount("Renamed")).as("nothing deleted").isEqualTo(1);
    assertThat(schema.getType("Renamed").getAllIndexes(false)).extracting(TypeIndex::getName)
        .containsExactlyInAnyOrder("Renamed[k]", "Renamed[v]");
    assertThat(schema.getPendingIndexRebuilds()).as("nothing recorded").isEmpty();
    assertThat(schema.getExtension(LocalSchema.PENDING_INDEX_REBUILD)).isNull();
  }

  /** DROP INDEX of the name of an entry this version cannot read discards it, and so does DROP INDEX *. */
  @Test
  void anUnreadableEntryIsDiscardedByDropIndex() throws IOException {
    for (final String statement : new String[] { "DROP INDEX `Gone[g]`", "DROP INDEX *" }) {
      if (database.getSchema().existsType("Gone"))
        database.command("sql", "DROP TYPE Gone");
      if (database.getSchema().existsType("Doc"))
        database.command("sql", "DROP TYPE Doc");
      openWithAnUnreadableEntry();

      database.command("sql", statement).close();

      assertThat(localSchema().getExtension(LocalSchema.PENDING_INDEX_REBUILD)).as(statement).isNull();
      reopenDatabase();
      assertThat(localSchema().getExtension(LocalSchema.PENDING_INDEX_REBUILD)).as(statement).isNull();
    }
  }

  /** An entry this version cannot read is logged once per load of the schema, not at every read of the definitions. */
  @Test
  void anUnreadableEntryIsLoggedOncePerLoad() throws IOException {
    List<String> logged = openWithAnUnreadableEntry();
    for (int i = 0; i < 5; i++)
      localSchema().getPendingIndexRebuilds();
    database.command("sql", "CREATE PROPERTY Doc.w STRING");
    database.command("sql", "CREATE INDEX ON Doc (w) NOTUNIQUE");
    assertThat(logged.stream().filter(line -> line.contains("cannot be read"))).as("once by the open").hasSize(1);

    database.close();
    logged = openCapturingTheLog();
    assertThat(logged.stream().filter(line -> line.contains("cannot be read"))).as("once by the next open").hasSize(1);
  }

  /** {@code Gone[g]} held with an index kind this version does not know, and {@code Doc[k]}, {@code Doc[v]} held readable. Logs the open. */
  private List<String> openWithAnUnreadableEntry() throws IOException {
    docWithTwoIndexes();
    database.command("sql", "CREATE DOCUMENT TYPE Gone");
    database.command("sql", "CREATE PROPERTY Gone.g STRING");
    database.command("sql", "CREATE INDEX ON Gone (g) NOTUNIQUE");
    final JSONObject indexes = new JSONObject();
    for (final PendingIndexRebuild definition : definitionsOf("Doc"))
      indexes.put(definition.name(), definition.toJSON());
    indexes.put("Gone[g]", definitionsOf("Gone").getFirst().toJSON().put("type", "NO_SUCH_KIND"));
    localSchema().dropIndexesKeepingDefinitions(definitionsOf("Doc"));
    localSchema().dropIndexesKeepingDefinitions(definitionsOf("Gone"));
    writePendingOnDisk(new JSONObject().put("version", PendingIndexRebuilds.VERSION).put("indexes", indexes));
    return openCapturingTheLog();
  }

  /** A version that is not even a number is a version this one does not know. */
  @Test
  void aSetWhoseVersionIsNotANumberIsKeptAsItIs() {
    final JSONObject valid = PendingIndexRebuild.of(docWithTwoIndexesAndGetK()).toJSON();
    final JSONObject extension = new JSONObject().put("version", "two").put("indexes", new JSONObject().put("Doc[k]", valid));

    final PendingIndexRebuilds set = PendingIndexRebuilds.fromExtension(extension);
    assertThat(set.list()).isEmpty();
    assertThat(set.toExtension().toMap()).isEqualTo(extension.toMap());
    assertThatThrownBy(() -> set.add(PendingIndexRebuild.fromJSON("Doc[k]", valid))).isInstanceOf(SchemaException.class);
  }

  private static void awaitLatch(final CountDownLatch latch) {
    try {
      // a hang detector: the other side counts down in a finally
      if (!latch.await(60, TimeUnit.SECONDS))
        throw new IllegalStateException("the other side of the test never came");
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /** An entry this version cannot read is kept as it is, and breaks nothing: the others are read, written and created. */
  @Test
  void anUnreadableEntryIsKeptAndBreaksNothing() {
    final JSONObject valid = PendingIndexRebuild.of(docWithTwoIndexesAndGetK()).toJSON();
    final JSONObject unknownKind = valid.copy().put("type", "NO_SUCH_KIND");
    final JSONObject noType = valid.copy();
    noType.remove("typeName");
    final JSONObject extension = new JSONObject().put("version", PendingIndexRebuilds.VERSION).put("indexes",
        new JSONObject().put("Doc[k]", valid).put("Doc[x]", unknownKind).put("Doc[y]", noType).put("Doc[z]", "not a definition"));

    final PendingIndexRebuilds set = PendingIndexRebuilds.fromExtension(extension);
    assertThat(set.list()).extracting(PendingIndexRebuild::name).containsExactly("Doc[k]");
    assertThat(set.toExtension().toMap()).as("written back unchanged").isEqualTo(extension.toMap());

    // changed: the unreadable ones stay
    set.remove("Doc[k]");
    assertThat(set.toExtension().getJSONObject("indexes").keySet()).containsExactlyInAnyOrder("Doc[x]", "Doc[y]", "Doc[z]");
    assertThat(set.toExtension().getJSONObject("indexes").getJSONObject("Doc[x]").toMap()).isEqualTo(unknownKind.toMap());
  }

  /** The definitions of a version this one does not know are not read, and never rewritten in this version's format. */
  @Test
  void aSetOfAnUnknownVersionIsKeptAsItIs() {
    final JSONObject valid = PendingIndexRebuild.of(docWithTwoIndexesAndGetK()).toJSON();
    final JSONObject extension = new JSONObject().put("version", PendingIndexRebuilds.VERSION + 1).put("indexes",
        new JSONObject().put("Doc[k]", valid));

    final PendingIndexRebuilds set = PendingIndexRebuilds.fromExtension(extension);
    assertThat(set.list()).isEmpty();
    assertThat(set.removeType(List.of("Doc"))).isFalse();
    assertThat(set.toExtension().toMap()).isEqualTo(extension.toMap());
    assertThatThrownBy(() -> set.add(PendingIndexRebuild.fromJSON("Doc[k]", valid))).isInstanceOf(SchemaException.class);
    assertThat(set.toExtension().toMap()).isEqualTo(extension.toMap());
  }

  /** Through a reopen: a truncate and a CREATE INDEX still run over a schema that holds an unreadable entry, which stays. */
  @Test
  void aSchemaWithAnUnreadableEntryStillTruncatesAndCreatesIndexes() throws IOException {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    database.command("sql", "CREATE DOCUMENT TYPE Gone");
    database.command("sql", "CREATE PROPERTY Gone.g STRING");
    database.command("sql", "CREATE INDEX ON Gone (g) NOTUNIQUE");
    schema.dropIndexesKeepingDefinitions(definitionsOf("Gone"));
    final File file = schema.getConfigurationFile();
    database.close();

    final JSONObject onDisk = new JSONObject(FileUtils.readFileAsString(file));
    onDisk.getJSONObject("extensions").getJSONObject(LocalSchema.PENDING_INDEX_REBUILD).getJSONObject("indexes")
        .getJSONObject("Gone[g]").put("type", "NO_SUCH_KIND");
    FileUtils.writeFile(file, onDisk.toString());

    database = factory.open();
    assertThat(localSchema().getPendingIndexRebuilds()).isEmpty();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'"));
    database.command("sql", "TRUNCATE TYPE Doc").close();
    assertThat(scannedCount("Doc")).isZero();
    assertThat(localSchema().getType("Doc").getAllIndexes(false)).hasSize(2);
    database.command("sql", "CREATE PROPERTY Doc.w STRING");
    database.command("sql", "CREATE INDEX ON Doc (w) NOTUNIQUE");

    assertThat(pendingOnDisk()).as("the unreadable entry stays").containsExactly("Gone[g]");
  }

  /**
   * A DROP INDEX of a definition a truncate running in another thread holds is refused with a retryable conflict, by name and by DROP
   * INDEX *: the truncate creates the index from it when it ends. Discarded meanwhile, the truncate ended with neither the index nor
   * the definition. A definition no truncate holds is still discarded.
   */
  @Test
  void aDropIndexIsRefusedWhileATruncateHoldsTheDefinition() throws Exception {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    try (final LocalSchema.TruncateClaim running = schema.truncateRunning(List.of("Doc[k]"))) {
      final List<Throwable> refused = new CopyOnWriteArrayList<>();
      final Thread other = new Thread(() -> {
        for (final String statement : new String[] { "DROP INDEX `Doc[k]`", "DROP INDEX *" })
          try {
            database.command("sql", statement).close();
          } catch (final Throwable e) {
            refused.add(e);
          }
      });
      other.start();
      other.join();

      assertThat(refused).as("both refused").hasSize(2)
          .allSatisfy(e -> assertThat(causesOf(e)).anyMatch(ConcurrentModificationException.class::isInstance));
      assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name).containsExactlyInAnyOrder("Doc[k]", "Doc[v]");

      final Throwable[] unclaimed = new Throwable[1];
      final Thread third = new Thread(() -> {
        try {
          database.command("sql", "DROP INDEX `Doc[v]`").close();
        } catch (final Throwable e) {
          unclaimed[0] = e;
        }
      });
      third.start();
      third.join();
      assertThat(unclaimed[0]).isNull();
      assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name).containsExactly("Doc[k]");
    }

    assertThat(schema.rebuildPendingIndexes(definition -> true)).isNull();
    assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactly("Doc[k]");
  }

  /**
   * A build of a definition (the open, the leader of a cluster, a REBUILD INDEX) holds it the way a truncate does: a DROP INDEX of it,
   * or a DROP INDEX *, from another thread is refused with the same retryable error while the build runs, and the build then creates
   * the index.
   */
  @Test
  void aDropIndexIsRefusedWhileABuildHoldsTheDefinition() throws Exception {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    final CountDownLatch building = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicBoolean first = new AtomicBoolean(true);
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (first.compareAndSet(true, false)) {
        building.countDown();
        try {
          release.await(30, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
    });
    final RuntimeException[] buildFailure = new RuntimeException[1];
    final Thread builder = new Thread(() -> buildFailure[0] = schema.rebuildPendingIndexes(definition -> definition.name().equals("Doc[k]")));
    final List<Throwable> refused = new CopyOnWriteArrayList<>();
    try {
      builder.start();
      assertThat(building.await(30, TimeUnit.SECONDS)).as("the build reached its definition").isTrue();

      for (final String statement : new String[] { "DROP INDEX `Doc[k]`", "DROP INDEX *" })
        try {
          database.command("sql", statement).close();
        } catch (final Throwable e) {
          refused.add(e);
        }
    } finally {
      release.countDown();
      builder.join();
      FailPoints.disarmAll();
    }

    assertThat(refused).as("both refused").hasSize(2)
        .allSatisfy(e -> assertThat(causesOf(e)).anyMatch(ConcurrentModificationException.class::isInstance));
    assertThat(buildFailure[0]).isNull();
    assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactly("Doc[k]");
    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name).containsExactly("Doc[v]");
  }

  /**
   * A REBUILD INDEX of a definition claims it for its build, as a truncate does: a DROP INDEX of another thread meanwhile is refused with
   * a retryable conflict. It discarded the definition and returned, and the build published the index anyway.
   */
  @Test
  void aDropIndexIsRefusedWhileARebuildIndexBuildsTheDefinition() throws Exception {
    docWithTwoIndexes();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'"));
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    final CountDownLatch building = new CountDownLatch(1);
    final CountDownLatch dropEnded = new CountDownLatch(1);
    final Throwable[] rebuildFailure = new Throwable[1];
    final Thread rebuild = new Thread(() -> {
      try {
        database.command("sql", "REBUILD INDEX `Doc[k]`").close();
      } catch (final Throwable e) {
        rebuildFailure[0] = e;
      }
    });
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (Thread.currentThread() == rebuild && building.getCount() > 0) {
        building.countDown();
        awaitLatch(dropEnded);
      }
    });

    final Throwable[] dropFailure = new Throwable[1];
    try {
      rebuild.start();
      awaitLatch(building);
      try {
        database.command("sql", "DROP INDEX `Doc[k]`").close();
      } catch (final Throwable e) {
        dropFailure[0] = e;
      }
    } finally {
      dropEnded.countDown();
      rebuild.join();
      FailPoints.disarmAll();
    }

    assertThat(dropFailure[0]).as("the DROP INDEX is refused").isNotNull();
    assertThat(causesOf(dropFailure[0])).anyMatch(ConcurrentModificationException.class::isInstance);
    assertThat(rebuildFailure[0]).isNull();
    assertThat(schema.getPendingIndexRebuild("Doc[k]")).isNull();
    assertThat(schema.getType("Doc").getIndexByProperties(List.of("k"), Schema.INDEX_TYPE.LSM_TREE).isUnique()).isTrue();
  }

  /**
   * A REBUILD INDEX of a definition whose type is dropped and created again under its name once the build started does not attach the
   * index to the new type: the build finds the definition gone under the schema lock, and the statement says it is discarded.
   */
  @Test
  void aRebuildIndexDoesNotAttachTheIndexToATypeCreatedWhileItStarted() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    final AtomicBoolean once = new AtomicBoolean();
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (once.compareAndSet(false, true)) {
        database.command("sql", "DROP TYPE Doc");
        database.command("sql", "CREATE DOCUMENT TYPE Doc");
        database.command("sql", "CREATE PROPERTY Doc.k STRING");
      }
    });
    try {
      assertThatThrownBy(() -> database.command("sql", "REBUILD INDEX `Doc[k]`").close()).isInstanceOf(SchemaException.class)
          .hasMessageContaining("discarded");
    } finally {
      FailPoints.disarmAll();
    }

    assertThat(schema.getType("Doc").getAllIndexes(false)).as("nothing attached to the new type").isEmpty();
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
  }

  /**
   * While a truncate holds the definition of a UNIQUE index, a CREATE INDEX of another thread of the same family on the same properties
   * is refused with a retryable conflict. A NOT UNIQUE one was published, consumed the definition, and the truncate reported success
   * without the UNIQUE constraint.
   */
  @Test
  void aCreateIndexReplacingADefinitionATruncateHoldsIsRefused() throws Exception {
    docWithTwoIndexes();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'"));
    final LocalSchema schema = localSchema();

    final CountDownLatch dropped = new CountDownLatch(1);
    final CountDownLatch createEnded = new CountDownLatch(1);
    final Throwable[] truncateFailure = new Throwable[1];
    final Thread truncate = new Thread(() -> {
      try {
        database.command("sql", "TRUNCATE TYPE Doc").close();
      } catch (final Throwable e) {
        truncateFailure[0] = e;
      }
    });
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_PENDING_INDEX_REBUILD, point -> {
      if (Thread.currentThread() == truncate && dropped.getCount() > 0) {
        dropped.countDown();
        awaitLatch(createEnded);
      }
    });

    final Throwable[] createFailure = new Throwable[1];
    try {
      truncate.start();
      awaitLatch(dropped);
      try {
        database.command("sql", "CREATE INDEX ON Doc (k) NOTUNIQUE").close();
      } catch (final Throwable e) {
        createFailure[0] = e;
      }
    } finally {
      createEnded.countDown();
      truncate.join();
      FailPoints.disarmAll();
    }

    assertThat(createFailure[0]).as("the CREATE INDEX is refused").isNotNull();
    assertThat(causesOf(createFailure[0])).anyMatch(ConcurrentModificationException.class::isInstance);
    assertThat(truncateFailure[0]).isNull();
    assertThat(schema.getType("Doc").getIndexByProperties(List.of("k"), Schema.INDEX_TYPE.LSM_TREE).isUnique())
        .as("the truncate ends with the UNIQUE index").isTrue();
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
  }

  /**
   * A truncate whose definition is discarded while it runs (here by its own thread, the one a claim does not refuse) reports it, rather
   * than ending as a success with neither the index nor the definition.
   */
  @Test
  void aTruncateReportsADefinitionDiscardedWhileItRan() {
    docWithTwoIndexes();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'"));
    final LocalSchema schema = localSchema();

    // once the first index is created again, the definition of the second is discarded
    final String[] discarded = new String[1];
    FailPoints.arm(FailPoints.TRUNCATE_AFTER_INDEX, point -> {
      if (discarded[0] == null) {
        discarded[0] = schema.getPendingIndexRebuilds().getFirst().name();
        assertThat(schema.forgetPendingIndexRebuild(discarded[0])).isTrue();
      }
    });
    try {
      assertThatThrownBy(() -> database.command("sql", "TRUNCATE TYPE Doc").close())
          .satisfies(e -> assertThat(messagesOf(e)).contains("'" + discarded[0] + "'").contains("discarded while the TRUNCATE TYPE ran"));
    } finally {
      FailPoints.disarmAll();
    }

    assertThat(scannedCount("Doc")).isZero();
    assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).hasSize(1).doesNotContain(discarded[0]);
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
  }

  /**
   * A definition whose type was dropped and created again under its name, by a version that keeps the definitions without reading them
   * (a downgrade), is not attached to the new type at the next open: it names the buckets of the type it was taken from, and the new
   * type has none of them. It is discarded with a WARNING.
   */
  @Test
  void aDefinitionOfATypeDroppedAndCreatedAgainIsNotAttachedToTheNewOne() throws IOException {
    docWithTwoIndexes();
    final JSONObject indexes = new JSONObject();
    for (final PendingIndexRebuild definition : definitionsOf("Doc"))
      indexes.put(definition.name(), definition.toJSON());
    // what the older version does: the type goes, a type of the same name comes, and the extension is kept as it is
    database.command("sql", "DROP TYPE Doc");
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.k STRING");
    database.command("sql", "CREATE PROPERTY Doc.v STRING");
    writePendingOnDisk(new JSONObject().put("version", PendingIndexRebuilds.VERSION).put("indexes", indexes));

    final List<String> logged = openCapturingTheLog();

    assertThat(localSchema().getType("Doc").getAllIndexes(false)).as("nothing attached to the new type").isEmpty();
    assertThat(localSchema().getPendingIndexRebuilds()).as("discarded").isEmpty();
    assertThat(logged).anyMatch(line -> line.contains("Doc[k]") && line.contains("not the one it was taken from"));
  }

  /**
   * A parent with no bucket of its own still has an index, over the buckets of its subtypes: the definition names those buckets and
   * belongs to the parent all the same. It was compared with the parent's own buckets only, found to be of another type, and
   * discarded.
   */
  @Test
  void theIndexOfAParentWithNoBucketIsRebuiltAfterATruncate() {
    database.command("sql", "CREATE DOCUMENT TYPE Parent BUCKETS 0");
    database.command("sql", "CREATE PROPERTY Parent.k STRING");
    database.command("sql", "CREATE DOCUMENT TYPE Child EXTENDS Parent");
    database.command("sql", "CREATE INDEX ON Parent (k) UNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO Child SET k = 'a'"));
    assertThat(database.getSchema().getType("Parent").getBucketIds(false)).isEmpty();

    database.command("sql", "TRUNCATE TYPE Parent POLYMORPHIC UNSAFE");

    assertThat(localSchema().getPendingIndexRebuilds()).isEmpty();
    assertThat(database.getSchema().getType("Parent").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactly("Parent[k]");
    database.transaction(() -> database.command("sql", "INSERT INTO Child SET k = 'b'"));
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO Child SET k = 'b'")))
        .as("the UNIQUE constraint is back").isInstanceOf(DuplicatedKeyException.class);
  }

  /**
   * {@code REBUILD INDEX} of a definition whose type was dropped and created again under its name discards the definition and creates
   * nothing: it must say so. It reported the index rebuilt, and no index was there.
   */
  @Test
  void aRebuildIndexOfADiscardedDefinitionFails() throws IOException {
    docWithTwoIndexes();
    final JSONObject indexes = new JSONObject();
    // marked failed, so the open leaves it for the statement instead of discarding it
    for (final PendingIndexRebuild definition : definitionsOf("Doc"))
      indexes.put(definition.name(), definition.withFailure("an earlier build failed").toJSON());
    database.command("sql", "DROP TYPE Doc");
    database.command("sql", "CREATE DOCUMENT TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.k STRING");
    database.command("sql", "CREATE PROPERTY Doc.v STRING");
    writePendingOnDisk(new JSONObject().put("version", PendingIndexRebuilds.VERSION).put("indexes", indexes));
    database = factory.open();
    assertThat(localSchema().getPendingIndexRebuild("Doc[k]")).isNotNull();

    assertThatThrownBy(() -> database.command("sql", "REBUILD INDEX `Doc[k]`").close()).isInstanceOf(SchemaException.class)
        .hasMessageContaining("Doc[k]").hasMessageContaining("discarded");

    assertThat(localSchema().getPendingIndexRebuild("Doc[k]")).as("the stale definition stays discarded").isNull();
    assertThat(localSchema().getType("Doc").getAllIndexes(false)).as("nothing attached to the new type").isEmpty();
  }

  /** The same type keeps its definitions through a rename: its buckets are the ones they name. */
  @Test
  void aRenamedTypeKeepsItsDefinitionsAcrossAReopen() {
    docWithTwoIndexes();
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));
    database.command("sql", "ALTER TYPE Doc NAME Renamed");

    reopenDatabase();

    assertThat(localSchema().getPendingIndexRebuilds()).isEmpty();
    assertThat(localSchema().getType("Renamed").getAllIndexes(false)).extracting(TypeIndex::getName)
        .containsExactlyInAnyOrder("Renamed[k]", "Renamed[v]");
  }

  /**
   * A cleanup that fails after the index is published (the spill workspace of a sorted build) keeps the index: it is the one the
   * definition was replaced by in the same save. It dropped the index, and the definition was gone with it.
   */
  @Test
  void aCleanupFailureAfterTheIndexIsPublishedKeepsTheIndex() {
    docWithTwoIndexes();
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_BUILD_SORTED_UNIQUE_MIN_RECORDS, 1);
    database.getConfiguration().setValue(GlobalConfiguration.INDEX_BUILD_SORTED_NON_UNIQUE_MIN_RECORDS, 1);
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'"));
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    final AtomicBoolean hit = new AtomicBoolean();
    FailPoints.arm(FailPoints.INDEX_SORTED_BUILD_AFTER_PUBLISH, point -> {
      hit.set(true);
      throw new FailPoints.FailPointException(point);
    });
    try {
      assertThat(schema.rebuildPendingIndexes(definition -> true)).isNull();
    } finally {
      FailPoints.disarmAll();
    }

    assertThat(hit.get()).as("the build was a sorted one").isTrue();
    assertThat(schema.getType("Doc").getAllIndexes(false)).extracting(TypeIndex::getName).containsExactlyInAnyOrder("Doc[k]", "Doc[v]");
    assertThat(schema.getPendingIndexRebuilds()).isEmpty();
    try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE k = 'a'")) {
      assertThat(rs.stream().count()).isEqualTo(1L);
    }
  }

  /**
   * A set whose {@code indexes} is no object is kept as it is, as one of an unknown version: every reader of the set (a DROP TYPE, a
   * rename, an index creation) still runs, and an addition is refused. The read threw, and DROP TYPE failed after it had dropped the
   * indexes and buckets of the type.
   */
  @Test
  void aSetWhoseIndexesAreNoObjectIsKeptAsItIs() throws IOException {
    final JSONObject valid = PendingIndexRebuild.of(docWithTwoIndexesAndGetK()).toJSON();
    final JSONObject extension = new JSONObject().put("version", PendingIndexRebuilds.VERSION).put("indexes", "bad");

    final PendingIndexRebuilds set = PendingIndexRebuilds.fromExtension(extension);
    assertThat(set.list()).isEmpty();
    assertThat(set.names()).isEmpty();
    assertThat(set.remove("Doc[k]")).isFalse();
    assertThat(set.removeType(List.of("Doc"))).isFalse();
    assertThat(set.renameType("Doc", "Other")).isFalse();
    assertThat(set.toExtension().toMap()).isEqualTo(extension.toMap());
    assertThatThrownBy(() -> set.add(PendingIndexRebuild.fromJSON("Doc[k]", valid))).isInstanceOf(SchemaException.class)
        .hasMessageContaining("malformed");

    writePendingOnDisk(extension);
    database = factory.open();
    database.command("sql", "CREATE PROPERTY Doc.w STRING");
    database.command("sql", "CREATE INDEX ON Doc (w) NOTUNIQUE");
    database.command("sql", "ALTER TYPE Doc NAME Renamed");
    database.command("sql", "DROP TYPE Renamed");
    assertThat(database.getSchema().existsType("Renamed")).isFalse();
    assertThat(schemaOnDisk().getJSONObject("extensions").getJSONObject(LocalSchema.PENDING_INDEX_REBUILD).toMap())
        .as("kept as it is").isEqualTo(extension.toMap());
  }

  /** An entry held as JSON null is one this version cannot read, and it is removed like the others. */
  @Test
  void aNullEntryIsRemoved() {
    final PendingIndexRebuilds set = PendingIndexRebuilds.fromExtension(
        new JSONObject("{\"version\":" + PendingIndexRebuilds.VERSION + ",\"indexes\":{\"Doc[k]\":null}}"));
    assertThat(set.holds("Doc[k]")).isTrue();

    assertThat(set.remove("Doc[k]")).as("reported as removed, so the change is stored").isTrue();
    assertThat(set.holds("Doc[k]")).isFalse();
    assertThat(set.toExtension()).isNull();
  }

  /**
   * A rename where a definition with a derived name ({@code A[x]}) would take the manual name of another definition that moves with it
   * ({@code B[x]}, on {@code y}): both are kept, whichever comes first. The derived one took the name while the manual one was out of
   * the set, and the manual one then overwrote it.
   */
  @Test
  void aRenameKeepsADerivedDefinitionWhoseNewNameIsTheManualNameOfAnotherThatMoves() {
    database.command("sql", "CREATE DOCUMENT TYPE A");
    database.command("sql", "CREATE PROPERTY A.x STRING");
    database.command("sql", "CREATE PROPERTY A.y STRING");
    database.command("sql", "CREATE INDEX ON A (x) NOTUNIQUE");
    database.getSchema().buildTypeIndex("A", new String[] { "y" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(false)
        .withIndexName("B[x]").create();
    final JSONObject derived = PendingIndexRebuild.of((TypeIndex) database.getSchema().getIndexByName("A[x]")).toJSON();
    final JSONObject manual = PendingIndexRebuild.of((TypeIndex) database.getSchema().getIndexByName("B[x]")).toJSON();

    for (final boolean derivedFirst : new boolean[] { true, false }) {
      final JSONObject indexes = new JSONObject();
      if (derivedFirst)
        indexes.put("A[x]", derived).put("B[x]", manual);
      else
        indexes.put("B[x]", manual).put("A[x]", derived);
      final PendingIndexRebuilds set = PendingIndexRebuilds.fromExtension(
          new JSONObject().put("version", PendingIndexRebuilds.VERSION).put("indexes", indexes));

      assertThat(set.renameType("A", "B")).isTrue();

      assertThat(set.names()).as("derived first: " + derivedFirst).containsExactlyInAnyOrder("A[x]", "B[x]");
      assertThat(set.get("A[x]").propertyNames()).containsExactly("x");
      assertThat(set.get("A[x]").typeName()).isEqualTo("B");
      assertThat(set.get("B[x]").propertyNames()).containsExactly("y");
      assertThat(set.get("B[x]").typeName()).isEqualTo("B");
    }
  }

  /**
   * The build of a definition takes the settings it is given ({@code REBUILD INDEX ... WITH maxAttempts}): a conflict met by the first
   * attempt is cured by the next. They were dropped, and the build ran with the one attempt of the builder.
   */
  @Test
  void theBuildOfADefinitionTakesTheSettingsItIsGiven() {
    docWithTwoIndexes();
    database.transaction(() -> database.command("sql", "INSERT INTO Doc SET k = 'a', v = 'x'"));
    final LocalSchema schema = localSchema();
    schema.dropIndexesKeepingDefinitions(definitionsOf("Doc"));

    final AtomicInteger indexed = new AtomicInteger();
    assertThat(schema.rebuildPendingIndex("Doc[k]", builder -> builder.withMaxAttempts(3).withCallback((document, total) -> {
      if (indexed.incrementAndGet() == 1)
        throw new ConcurrentModificationException("a conflict the next attempt cures");
    }))).isTrue();

    assertThat(indexed.get()).as("indexed again by the second attempt").isEqualTo(2);
    assertThat(schema.existsIndex("Doc[k]")).isTrue();
    assertThat(schema.getPendingIndexRebuilds()).extracting(PendingIndexRebuild::name).containsExactly("Doc[v]");
    try (final ResultSet rs = database.query("sql", "SELECT FROM Doc WHERE k = 'a'")) {
      assertThat(rs.stream().count()).isEqualTo(1L);
    }
  }

  private long scannedCount(final String typeName) {
    // a scan, not the cached counter of the buckets that countType() reads: the record state is what these assertions are about
    try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM `" + typeName + "` WHERE @type = ?", typeName)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private TypeIndex docWithTwoIndexesAndGetK() {
    docWithTwoIndexes();
    return (TypeIndex) database.getSchema().getIndexByName("Doc[k]");
  }

  private static List<Throwable> causesOf(final Throwable failure) {
    final List<Throwable> causes = new ArrayList<>();
    for (Throwable cause = failure; cause != null && causes.size() < 100; cause = cause.getCause())
      causes.add(cause);
    return causes;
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
