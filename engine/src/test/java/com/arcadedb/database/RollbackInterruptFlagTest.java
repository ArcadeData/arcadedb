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
package com.arcadedb.database;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.log.WarningCapture;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13431: a rollback reads and writes files (the dictionary and every modified record are reloaded, the schema a transaction
 * postponed is saved), and an NIO channel used by a thread with the interrupt flag set is closed under it
 * ({@code ClosedByInterruptException}). A thread rolls back with the flag set whenever the work it rolls back was cancelled: a
 * session request that failed because it was interrupted, a terminated statement. The rollback now runs with the flag cleared and
 * hands it back afterwards, as the conclusion of a 2nd phase does (#10521), and so does the schema save every transaction end owes
 * (#10416), and the callbacks a rollback owes when the replication layer defers them (#12251).
 * <p>
 * The flag is read where the I/O happens, through the hooks the engine offers there (an after-read listener for the reload, the file
 * sync hook for the schema publication): the bucket and dictionary files are made uninterruptible when the JVM runs with
 * {@code --add-opens java.base/java.nio.channels.spi}, as the test JVM does, so their channel surviving would prove nothing here.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class RollbackInterruptFlagTest extends TestHelper {
  private static final String TYPE        = "Doc13431";
  private static final String SCHEMA_TYPE = "Postponed13431";

  @Override
  protected void beginTest() {
    // the unit-test lanes turn fsync off (arcadedb.fileSync), and with it the fsync of the schema file these tests observe
    GlobalConfiguration.FILE_SYNC.setValue(true);
  }

  @Override
  protected void endTest() {
    FileUtils.TEST_FILE_SYNC_HOOK = null;
    GlobalConfiguration.FILE_SYNC.reset();
  }

  @Test
  void aRollbackReloadsTheModifiedRecordsWithTheFlagCleared() {
    final DocumentType type = database.getSchema().createDocumentType(TYPE);
    database.begin();
    final RID rid = database.newDocument(TYPE).set("name", "before").save().getIdentity();
    database.commit();

    // the reload of the modified record by the rollback goes through the after-read listeners: the flag the read sees is the one the
    // page read of the bucket file runs with
    final List<Boolean> interruptedOnRead = new CopyOnWriteArrayList<>();
    final boolean[] armed = { false };
    final AfterRecordReadListener probe = record -> {
      if (armed[0])
        interruptedOnRead.add(Thread.currentThread().isInterrupted());
      return record;
    };
    type.getEvents().registerListener(probe);
    try {
      database.begin();
      rid.asDocument().modify().set("name", "changed").save();

      armed[0] = true;
      Thread.currentThread().interrupt();
      final boolean interruptedAfterRollback;
      try {
        database.rollback();
      } finally {
        armed[0] = false;
        interruptedAfterRollback = Thread.interrupted();
      }

      assertThat(interruptedAfterRollback).as("the cancellation is handed back to the thread").isTrue();
      assertThat(interruptedOnRead).as("the rollback reloaded the modified record").isNotEmpty();
      assertThat(interruptedOnRead).as("the rollback must not read files with the interrupt flag up").containsOnly(false);
    } finally {
      type.getEvents().unregisterListener(probe);
    }

    assertThat(rid.asDocument().getString("name")).isEqualTo("before");
  }

  /**
   * The schema file is published by an fsync'd temporary file, an atomic rename and an fsync of the directory through a
   * {@code FileChannel}, which a thread with the flag set closes before the fsync: the failure is tolerated by design (a weaker
   * durability is not a failed save), so the save of a rollback on an interrupted thread silently published a schema whose rename a
   * power failure could lose. The flag is read where the save fsyncs the file it publishes.
   */
  @Test
  void aRollbackSavesTheSchemaChangeItPostponedWithTheFlagCleared() throws IOException {
    database.begin();
    database.getSchema().createDocumentType(SCHEMA_TYPE);
    assertThat(schema().isDirty()).as("the open transaction postponed the save").isTrue();

    final List<Boolean> interruptedOnSchemaSync = new CopyOnWriteArrayList<>();
    final List<String> severe;
    final boolean interruptedAfterRollback;
    FileUtils.TEST_FILE_SYNC_HOOK = path -> recordSchemaSync(path, interruptedOnSchemaSync);
    Thread.currentThread().interrupt();
    try {
      severe = WarningCapture.captureSevere(() -> database.rollback());
    } finally {
      interruptedAfterRollback = Thread.interrupted();
      FileUtils.TEST_FILE_SYNC_HOOK = null;
    }

    assertSchemaSaved(severe, interruptedAfterRollback, interruptedOnSchemaSync);
  }

  @Test
  void aRollbackOfEveryNestedTransactionSavesTheSchemaChangeWithTheFlagCleared() throws IOException {
    database.begin();
    database.begin();
    database.getSchema().createDocumentType(SCHEMA_TYPE);
    assertThat(schema().isDirty()).as("the open transaction postponed the save").isTrue();

    final List<Boolean> interruptedOnSchemaSync = new CopyOnWriteArrayList<>();
    final List<String> severe;
    final boolean interruptedAfterRollback;
    FileUtils.TEST_FILE_SYNC_HOOK = path -> recordSchemaSync(path, interruptedOnSchemaSync);
    Thread.currentThread().interrupt();
    try {
      severe = WarningCapture.captureSevere(() -> database.rollbackAllNested());
    } finally {
      interruptedAfterRollback = Thread.interrupted();
      FileUtils.TEST_FILE_SYNC_HOOK = null;
    }

    assertThat(database.isTransactionActive()).isFalse();
    assertSchemaSaved(severe, interruptedAfterRollback, interruptedOnSchemaSync);
  }

  /**
   * The replication layer defers the callbacks a rollback owes and runs them once it has left the engine's locks (#12251): they are
   * work of their own, with a commit of their own, and run with the flag cleared wherever they run, as they do without the deferral
   * (#12805).
   */
  @Test
  void theCallbacksADeferredRollbackOwesRunWithTheFlagCleared() {
    final List<Boolean> interruptedInCallback = new CopyOnWriteArrayList<>();

    database.begin();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    tx.deferCallbacks();
    assertThat(tx.addAfterCompletionCallbackIfAbsent("issue13431",
        () -> interruptedInCallback.add(Thread.currentThread().isInterrupted()))).isTrue();

    Thread.currentThread().interrupt();
    final boolean interruptedAfterCallbacks;
    try {
      database.rollback();
      assertThat(interruptedInCallback).as("deferred: the rollback hands them back instead of running them").isEmpty();

      final Runnable owed = tx.takeDeferredCallbacks();
      assertThat(owed).isNotNull();
      owed.run();
    } finally {
      interruptedAfterCallbacks = Thread.interrupted();
    }

    assertThat(interruptedInCallback).as("the callback runs with the flag cleared").containsExactly(false);
    assertThat(interruptedAfterCallbacks).as("the flag is handed back to the thread").isTrue();
  }

  @Test
  void aRollbackDoesNotInventACancellation() {
    database.getSchema().createDocumentType(TYPE);
    database.begin();
    database.newDocument(TYPE).set("name", "rolledBack").save();
    database.getSchema().createDocumentType(SCHEMA_TYPE);

    database.rollback();

    assertThat(Thread.currentThread().isInterrupted()).isFalse();
    assertThat(database.countType(TYPE, false)).isZero();
    assertThat(schema().isDirty()).isFalse();
  }

  private static void recordSchemaSync(final Path path, final List<Boolean> interruptedOnSchemaSync) {
    if (path.getFileName().toString().equals("schema.json"))
      interruptedOnSchemaSync.add(Thread.currentThread().isInterrupted());
  }

  private void assertSchemaSaved(final List<String> severe, final boolean interruptedAfterRollback,
      final List<Boolean> interruptedOnSchemaSync) throws IOException {
    assertThat(interruptedAfterRollback).as("the cancellation is handed back to the thread").isTrue();
    assertThat(interruptedOnSchemaSync).as("the rollback published the schema").isNotEmpty();
    assertThat(interruptedOnSchemaSync).as("the schema must not be published with the interrupt flag up").containsOnly(false);
    assertThat(severe).as("the save of the schema must not fail on a channel the interrupt closed: %s", severe).isEmpty();
    assertThat(schema().isDirty()).as("the schema change stands after a rollback and is written by it").isFalse();
    final String onDisk = Files.readString(new File(database.getDatabasePath(), "schema.json").toPath(), StandardCharsets.UTF_8);
    assertThat(onDisk).as("the file on disk names the type").contains(SCHEMA_TYPE);
  }

  private LocalSchema schema() {
    return database.getSchema().getEmbedded();
  }
}
