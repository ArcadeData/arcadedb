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
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FailPoints;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A save that a thread without the database lock asks for during a schema change of another thread (issue #14339): the half-changed
 * schema does not reach the disk, and the save is not lost. The save is the one of a view whose status changed.
 */
class SaveDuringSchemaChangeTest extends TestHelper {
  private LocalSchema schema;

  @BeforeEach
  void createView() {
    schema = (LocalSchema) database.getSchema().getEmbedded();
    schema.createDocumentType("Source").createProperty("id", Type.INTEGER);
    database.transaction(() -> {
      for (int i = 0; i < 10; i++)
        database.newDocument("Source").set("id", i).save();
    });
    for (final String name : new String[] { "View", "Other" })
      schema.buildMaterializedView().withName(name).withQuery("SELECT id FROM Source").create();
  }

  @AfterEach
  void deleteImages() {
    CrashImages.deleteAll();
  }

  /** The view is gone from the schema, the drop of its backing type has not started and no file is queued. */
  @Test
  void aSaveBetweenTheTwoHalvesOfADroppedViewLeavesTheStateBefore() throws Exception {
    final String before = CrashImages.describe(CrashImages.now(database));
    final AtomicReference<Path> image = new AtomicReference<>();
    final Field scheduler = LocalSchema.class.getDeclaredField("materializedViewScheduler");
    scheduler.setAccessible(true);
    scheduler.set(schema, new MaterializedViewScheduler("test") {
      @Override
      public void cancel(final String viewName) {
        assertThat(schema.existsMaterializedView("View")).isFalse();
        assertThat(schema.existsType("View")).isTrue();
        saveOnAnotherThread("Other");
        image.set(CrashImages.now(database));
      }
    });

    schema.dropMaterializedView("View");

    assertThat(CrashImages.describe(image.get())).isEqualTo(before);
    assertThat(schemaFileContent()).doesNotContain("\"View\"");
    assertThat(statusInTheSchemaFile("Other")).isEqualTo("ERROR");
  }

  @Test
  void theSchemaChangeWritesItWithItsOwnSave() throws Exception {
    final long version = schema.getVersion();

    schema.recordFileChanges(() -> {
      saveOnAnotherThread("View");
      assertThat(statusInTheSchemaFile("View")).isEqualTo("VALID");
      return null;
    });

    assertThat(statusInTheSchemaFile("View")).isEqualTo("ERROR");
    assertThat(schema.getVersion()).as("one save").isEqualTo(version + 1);
    assertThat(schema.isDirty()).isFalse();
  }

  @Test
  void aSchemaChangeThatFailsWritesIt() throws Exception {
    assertThatThrownBy(() -> schema.recordFileChanges(() -> {
      saveOnAnotherThread("View");
      throw new IllegalStateException("nothing changed");
    })).hasStackTraceContaining("nothing changed");

    assertThat(statusInTheSchemaFile("View")).isEqualTo("ERROR");
    assertThat(schema.isDirty()).isFalse();
  }

  @Test
  void aNestedSchemaChangeThatFailsLeavesTheSchemaDirtyForIt() throws Exception {
    schema.recordFileChanges(() -> {
      // Saved, so the nested one finds a clean schema and takes its own mark back when it fails
      schema.saveConfiguration();
      assertThat(schema.isDirty()).isFalse();

      assertThatThrownBy(() -> schema.recordFileChanges(() -> {
        saveOnAnotherThread("View");
        throw new IllegalStateException("nothing changed");
      })).hasStackTraceContaining("nothing changed");

      assertThat(schema.isDirty()).isTrue();
      return null;
    });

    assertThat(statusInTheSchemaFile("View")).isEqualTo("ERROR");
    assertThat(schema.isDirty()).isFalse();
  }

  @Test
  void aSchemaChangeInsideATransactionWritesItAtOnce() throws Exception {
    database.begin();
    try {
      schema.recordFileChanges(() -> {
        saveOnAnotherThread("View");
        return null;
      });

      assertThat(statusInTheSchemaFile("View")).isEqualTo("ERROR");
    } finally {
      database.rollback();
    }
  }

  @Test
  void aSaveAfterTheLastOneOfTheSchemaChangeIsWrittenBeforeTheLockIsReleased() throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    final Callable<Void> save = () -> {
      saveOnAnotherThread("View");
      assertThat(statusInTheSchemaFile("View")).isEqualTo("VALID");
      return null;
    };
    db.registerCallback(DatabaseInternal.CALLBACK_EVENT.SCHEMA_AFTER_FILE_CHANGES, save);
    try {
      db.executeInWriteLock(() -> {
        schema.recordFileChanges(() -> null);
        // This thread still has the lock
        assertThat(statusInTheSchemaFile("View")).isEqualTo("ERROR");
        return null;
      });
    } finally {
      db.unregisterCallback(DatabaseInternal.CALLBACK_EVENT.SCHEMA_AFTER_FILE_CHANGES, save);
    }
  }

  @Test
  void aSchemaChangeThatCannotWriteItLeavesTheSchemaDirty() throws Exception {
    final Path file = schemaFile();
    final Path aside = file.resolveSibling("schema.aside");

    try {
      assertThatThrownBy(() -> schema.recordFileChanges(() -> {
        saveOnAnotherThread("View");
        // A directory in the place of the file: it cannot be written
        Files.move(file, aside);
        Files.createDirectory(file);
        throw new IllegalStateException("nothing changed");
      })).hasStackTraceContaining("nothing changed");
    } finally {
      Files.delete(file);
      Files.move(aside, file);
    }

    assertThat(statusInTheSchemaFile("View")).isEqualTo("VALID");
    assertThat(schema.isDirty()).isTrue();

    database.transaction(() -> database.newDocument("Source").set("id", 10).save());
    assertThat(statusInTheSchemaFile("View")).isEqualTo("ERROR");
  }

  /**
   * An {@link Error} out of the save the schema change owes another thread (an OutOfMemoryError while serializing the schema is the
   * plausible one) still ends the change: the schema changes that follow reach the file.
   */
  @Test
  void anErrorInTheOwedSaveStillEndsTheSchemaChange() throws Exception {
    schema.createDocumentType("Doomed");
    // The save of the change itself and the owed one both fail
    FailPoints.arm(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST, point -> {
      throw new InjectedError();
    });
    try {
      // A bulk change, which postpones the saves of its steps: the postponement has to end with it too
      assertThatThrownBy(() -> schema.bulkChange(() -> {
        saveOnAnotherThread("View");
        schema.dropType("Doomed");
      })).hasStackTraceContaining(InjectedError.MESSAGE);
    } finally {
      FailPoints.disarm(FailPoints.SCHEMA_BEFORE_DROP_MANIFEST);
    }

    // A change that leaves its save to the end of its frame: the frame is an outermost one again
    schema.recordFileChanges(() -> {
      ((MaterializedViewImpl) schema.getMaterializedView("Other")).setStatus(MaterializedViewStatus.ERROR);
      return null;
    });

    assertThat(statusInTheSchemaFile("Other")).isEqualTo("ERROR");
    assertThat(statusInTheSchemaFile("View")).isEqualTo("ERROR");
    assertThat(schemaFileContent()).doesNotContain("\"Doomed\"");
    assertThat(schema.isDirty()).isFalse();

    schema.createDocumentType("Later");
    assertThat(schemaFileContent()).contains("\"Later\"");
  }

  /** Sets the status of the view and saves the schema, as a refresh that failed does, and waits for it: the save never blocks. */
  private void saveOnAnotherThread(final String viewName) {
    final FutureTask<Void> save = new FutureTask<>(() -> {
      ((MaterializedViewImpl) schema.getMaterializedView(viewName)).setStatus(MaterializedViewStatus.ERROR);
      schema.saveConfiguration();
      return null;
    });
    final Thread thread = new Thread(save);
    thread.setDaemon(true);
    thread.start();
    try {
      save.get(60, TimeUnit.SECONDS);
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private String statusInTheSchemaFile(final String viewName) throws IOException {
    return new JSONObject(schemaFileContent()).getJSONObject("materializedViews").getJSONObject(viewName).getString("status");
  }

  private String schemaFileContent() throws IOException {
    return Files.readString(schemaFile());
  }

  private Path schemaFile() {
    return Path.of(getDatabasePath()).resolve(LocalSchema.SCHEMA_FILE_NAME);
  }

  private static final class InjectedError extends Error {
    private static final String MESSAGE = "error injected by the test";

    private InjectedError() {
      super(MESSAGE);
    }
  }
}
