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
package com.arcadedb.index.vector;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.index.IndexException;
import com.arcadedb.log.LogManager;
import com.arcadedb.log.Logger;
import com.arcadedb.schema.Type;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

import java.io.File;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;
import java.util.logging.Level;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14000: a close that lands after a graph build took its build pool and before it submitted its first task. The close
 * ({@code releaseBackgroundResources()}) has shut the pool down, so the pool refuses the task with a
 * {@link RejectedExecutionException} instead of cancelling it. It is the same expected shutdown as a close during the build: an
 * INFO line and a {@link CancellationException}, not a SEVERE line and an {@link IndexException}. A pool that refuses work on an
 * index nobody closed is still a build failure.
 */
class Issue14000CloseBeforeBuildSubmitTest {
  private static final String DB_ROOT    = "target/test-databases/Issue14000CloseBeforeBuildSubmitTest";
  private static final int    DIMENSIONS = 8;
  private static final int    VECTORS    = 200;

  private String dbPath;

  @BeforeEach
  void setUp(final TestInfo testInfo) {
    dbPath = DB_ROOT + "-" + testInfo.getTestMethod().orElseThrow().getName();
    FileUtils.deleteRecursively(new File(dbPath));
  }

  @AfterEach
  void tearDown() {
    FileUtils.deleteRecursively(new File(dbPath));
  }

  @Test
  void aCloseBeforeTheFirstSubmitIsACancellationNotABuildFailure() {
    withIndex(index -> {
      final List<String> lines = new CopyOnWriteArrayList<>();
      index.setAfterBuildPoolTakenForTest(index::releaseBackgroundResources);
      final Logger original = LogManager.instance().getLogger();
      LogManager.instance().setLogger(new CapturingLogger(lines, original));
      try {
        assertThatThrownBy(index::buildVectorGraphNow)
            .as("the close is an expected shutdown, not a build failure")
            .isInstanceOf(CancellationException.class)
            .hasCauseInstanceOf(RejectedExecutionException.class);
      } finally {
        LogManager.instance().setLogger(original);
        index.setAfterBuildPoolTakenForTest(null);
      }

      assertThat(index.isValid()).isFalse();
      assertThat(lines).as("no SEVERE line for an expected shutdown").noneMatch(line -> line.startsWith("SEVERE"));
      assertThat(lines).anyMatch(line -> line.startsWith("INFO") && line.contains("cancelled: index is closing"));
    });
  }

  @Test
  void aPoolRefusingWorkOnAValidIndexIsStillABuildFailure() {
    withIndex(index -> {
      final List<String> lines = new CopyOnWriteArrayList<>();
      // Shut the pool down without closing the index: nothing invalidated it, so the refusal is not a close
      index.setAfterBuildPoolTakenForTest(() -> buildPool(index).shutdownNow());
      final Logger original = LogManager.instance().getLogger();
      LogManager.instance().setLogger(new CapturingLogger(lines, original));
      try {
        assertThatThrownBy(index::buildVectorGraphNow).isInstanceOf(IndexException.class)
            .hasRootCauseInstanceOf(RejectedExecutionException.class);
      } finally {
        LogManager.instance().setLogger(original);
        index.setAfterBuildPoolTakenForTest(null);
      }

      assertThat(index.isValid()).isTrue();
      assertThat(lines).anyMatch(line -> line.startsWith("SEVERE") && line.contains("Error building graph from scratch"));
    });
  }

  private void withIndex(final Consumer<LSMVectorIndex> test) {
    try (final DatabaseFactory factory = new DatabaseFactory(dbPath)) {
      final Database db = factory.create();
      try {
        db.transaction(() -> {
          db.getSchema().createDocumentType("Doc", 1).createProperty("vector", Type.ARRAY_OF_FLOATS);
          db.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": " + DIMENSIONS
              + ", \"similarity\": \"COSINE\", \"mutationsBeforeRebuild\": 100000000, \"inactivityRebuildTimeoutMs\": 3600000 }");
        });
        final Random random = new Random(14000);
        db.transaction(() -> {
          for (int i = 0; i < VECTORS; i++) {
            final float[] vector = new float[DIMENSIONS];
            for (int d = 0; d < DIMENSIONS; d++)
              vector[d] = random.nextFloat();
            db.newDocument("Doc").set("vector", vector).save();
          }
        });
        final LSMVectorIndex index = (LSMVectorIndex) db.getSchema().getType("Doc").getPolymorphicIndexByProperties("vector")
            .getIndexesOnBuckets()[0];
        // A first build creates the pool the build under test takes
        index.buildVectorGraphNow();
        test.accept(index);
      } finally {
        db.drop();
      }
    }
  }

  private static ForkJoinPool buildPool(final LSMVectorIndex index) {
    try {
      final Field field = LSMVectorIndex.class.getDeclaredField("graphBuildPool");
      field.setAccessible(true);
      return (ForkJoinPool) field.get(index);
    } catch (final ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Records every line as "LEVEL message", and forwards it to the logger it replaces. */
  private static final class CapturingLogger implements Logger {
    private final List<String> lines;
    private final Logger       delegate;

    CapturingLogger(final List<String> lines, final Logger delegate) {
      this.lines = lines;
      this.delegate = delegate;
    }

    private void capture(final Level level, final String message, final Object... args) {
      if (message == null)
        return;
      String formatted = message;
      if (args != null && args.length > 0) {
        try {
          formatted = message.formatted(args);
        } catch (final Exception ignored) {
          // the raw template is enough for the substring checks
        }
      }
      lines.add(level.getName() + " " + formatted);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object arg1, final Object arg2, final Object arg3, final Object arg4, final Object arg5, final Object arg6, final Object arg7,
        final Object arg8, final Object arg9, final Object arg10, final Object arg11, final Object arg12, final Object arg13, final Object arg14,
        final Object arg15, final Object arg16, final Object arg17) {
      capture(level, message, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11, arg12, arg13, arg14, arg15, arg16, arg17);
      delegate.log(requester, level, message, exception, context, arg1, arg2, arg3, arg4, arg5, arg6, arg7, arg8, arg9, arg10, arg11, arg12,
          arg13, arg14, arg15, arg16, arg17);
    }

    @Override
    public void log(final Object requester, final Level level, final String message, final Throwable exception, final String context,
        final Object... args) {
      capture(level, message, args);
      delegate.log(requester, level, message, exception, context, args);
    }

    @Override
    public void flush() {
      delegate.flush();
    }
  }
}
