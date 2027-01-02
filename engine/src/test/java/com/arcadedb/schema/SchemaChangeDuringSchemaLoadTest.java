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
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.utility.FailPoints;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16274: while a thread reads the schema from file, which a follower does for the schema entries it applies, the changes of
 * the OTHER threads are schema changes like any other. They used to be taken for steps of the load: run at once, without the write lock
 * and without asking the database that replicates them, so a node that does not lead changed its own schema.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class SchemaChangeDuringSchemaLoadTest extends TestHelper {
  private static final String TYPE  = "Loaded";
  private static final String INDEX = TYPE + "[id]";

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE " + TYPE).close();
    database.command("sql", "CREATE PROPERTY " + TYPE + ".id INTEGER").close();
    database.transaction(() -> {
      for (int i = 0; i < 5; i++)
        database.newDocument(TYPE).set("id", i).save();
    });
  }

  @AfterEach
  void disarm() {
    FailPoints.disarmAll();
  }

  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  void aChangeOfAnotherThreadDuringALoadIsRefusedWhereTheDatabaseRefusesIt() throws Exception {
    final LocalDatabase local = (LocalDatabase) database;
    final LocalSchema schema = local.getSchema().getEmbedded();
    final DatabaseInternal previous = local.getWrappedDatabaseInstance();
    local.setWrappedDatabaseInstance(refusingSchemaChanges(local));
    try {
      whileALoadIsHeld(schema, () -> {
        assertThatThrownBy(() -> schema.buildTypeIndex(TYPE, new String[] { "id" }).withType(Schema.INDEX_TYPE.LSM_TREE).withUnique(true)
            .create()).isInstanceOf(NeedRetryException.class).hasMessageContaining("not the leader");
        assertThatThrownBy(() -> schema.createDocumentType("CreatedDuringTheLoad")).hasStackTraceContaining("not the leader");
      });
    } finally {
      local.setWrappedDatabaseInstance(previous);
    }

    assertThat(schema.existsIndex(INDEX)).as("nothing was created on this node").isFalse();
    assertThat(schema.existsType("CreatedDuringTheLoad")).isFalse();
  }

  /** The leniency of a load (a definition an earlier release accepted must not block the open) is of the loading thread only. */
  @Test
  @Timeout(value = 2, unit = TimeUnit.MINUTES)
  void onlyTheLoadingThreadReadsTheSchemaFromFile() throws Exception {
    final LocalSchema schema = ((DatabaseInternal) database).getSchema().getEmbedded();
    final AtomicBoolean readingOnTheLoader = new AtomicBoolean();
    final AtomicBoolean loadedOnTheLoader = new AtomicBoolean(true);
    whileALoadIsHeld(schema, () -> {
      assertThat(schema.isReadingFromFile()).isFalse();
      assertThat(schema.isSchemaLoaded()).isTrue();
      assertThatThrownBy(() -> LocalProperty.resolveOfType(schema, TYPE, "link", Type.LINK, "NoSuchType")).isInstanceOf(
          SchemaException.class).hasMessageContaining("not defined");
    }, () -> {
      readingOnTheLoader.set(schema.isReadingFromFile());
      loadedOnTheLoader.set(schema.isSchemaLoaded());
    });

    assertThat(readingOnTheLoader).as("the loading thread reads from file").isTrue();
    assertThat(loadedOnTheLoader).as("and has no loaded schema yet").isFalse();
    assertThat(schema.isReadingFromFile()).isFalse();
    assertThat(schema.isSchemaLoaded()).isTrue();
    assertThat(schema.existsType(TYPE)).isTrue();
  }

  private static void whileALoadIsHeld(final LocalSchema schema, final Runnable work) throws Exception {
    whileALoadIsHeld(schema, work, () -> {
    });
  }

  /** Runs {@code work} on this thread while another one is held inside the incremental load a follower runs for an applied entry. */
  private static void whileALoadIsHeld(final LocalSchema schema, final Runnable work, final Runnable onTheLoader) throws Exception {
    final CountDownLatch held = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicBoolean releasedByTheTest = new AtomicBoolean();
    FailPoints.arm(FailPoints.SCHEMA_READING_CONFIGURATION, point -> {
      if (!schema.isLoadingOnCurrentThread())
        return;
      onTheLoader.run();
      held.countDown();
      try {
        // bounded: a change that runs as a step of this load ends up waiting for the monitor of the schema, which the load holds
        releasedByTheTest.set(release.await(20, TimeUnit.SECONDS));
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });

    final ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      final Future<Boolean> load = executor.submit(
          () -> schema.loadIncremental(ComponentFile.MODE.READ_WRITE, Set.of(), Set.of()));
      try {
        assertThat(held.await(1, TimeUnit.MINUTES)).as("the load reaches the schema file").isTrue();
        work.run();
      } finally {
        release.countDown();
      }
      assertThat(load.get(1, TimeUnit.MINUTES)).as("the load is incremental").isTrue();
      assertThat(releasedByTheTest).as("the other thread did not wait for the load").isTrue();
    } finally {
      executor.shutdown();
      assertThat(executor.awaitTermination(1, TimeUnit.MINUTES)).isTrue();
    }
  }

  /** The database as the HA module wraps it on a node that does not lead: every schema change is refused. */
  private static DatabaseInternal refusingSchemaChanges(final DatabaseInternal delegate) {
    return (DatabaseInternal) Proxy.newProxyInstance(DatabaseInternal.class.getClassLoader(), new Class<?>[] { DatabaseInternal.class },
        (proxy, method, args) -> {
          if ("recordFileChanges".equals(method.getName()))
            throw new NeedRetryException("This server is not the leader");
          try {
            return method.invoke(delegate, args);
          } catch (final InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }
}
