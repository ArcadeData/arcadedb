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
package com.arcadedb.schema.trigger;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A JavaScript trigger keeps one script context for all its firings, whichever thread fires it. The record a firing sees
 * has to be the one that firing was given: the bindings of a run are set, used and removed as one step, so that
 * concurrent writers each get the verdict of their own record and a run leaves nothing behind for the next one.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Timeout(value = 180, unit = TimeUnit.SECONDS)
class ScriptTriggerSharedContextTest extends TestHelper {
  private static final int THREADS           = 8;
  private static final int WRITES_PER_THREAD = 40;

  @Test
  void concurrentWritesAreEachCheckedAgainstTheirOwnRecord() throws Exception {
    database.command("sql", "CREATE DOCUMENT TYPE Sample");
    // The loop keeps the script busy long enough for the writers to overlap
    database.command("sql", """
        CREATE TRIGGER sample_guard BEFORE CREATE ON TYPE Sample \
        EXECUTE JAVASCRIPT 'var s = 0; for (var i = 0; i < 20000; i++) s += i; record.get("x") >= 0'""");

    final ExecutorService executor = Executors.newFixedThreadPool(THREADS);
    try {
      final CountDownLatch start = new CountDownLatch(1);
      final List<Future<?>> writers = new ArrayList<>(THREADS);
      for (int t = 0; t < THREADS; t++) {
        final int thread = t;
        writers.add(executor.submit(() -> {
          start.await();
          for (int i = 0; i < WRITES_PER_THREAD; i++) {
            // Even writes are valid (x >= 0), odd ones must be refused by the trigger (x < 0)
            final int x = i % 2 == 0 ? thread * 1000 + i : -(thread * 1000 + i) - 1;
            database.transaction(() -> database.newDocument("Sample").set("x", x).save(), true, 50);
          }
          return null;
        }));
      }

      start.countDown();
      for (final Future<?> writer : writers)
        writer.get(150, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }

    assertThat(count("SELECT count() AS c FROM Sample WHERE x < 0")).as("records the trigger had to refuse").isZero();
    assertThat(count("SELECT count() AS c FROM Sample WHERE x >= 0")).as("records the trigger had to accept")
        .isEqualTo((long) THREADS * (WRITES_PER_THREAD / 2));
  }

  @Test
  void aNestedFiringKeepsTheRecordOfTheOuterOne() {
    database.command("sql", "CREATE DOCUMENT TYPE Nested");
    // The first record writes a second one of the same type from inside its own trigger, which fires the trigger again
    // on the same thread. Once that returns, the outer run must still be looking at its own record.
    // Inside a function, so that the depth each run reads is its own and not a global both runs write
    database.command("sql", """
        CREATE TRIGGER nested_guard BEFORE CREATE ON TYPE Nested EXECUTE JAVASCRIPT '\
        (function () {\
        var mine = record.get("depth");\
        if (mine == 0) database.newDocument("Nested").set("depth", 1).save();\
        return record.get("depth") == mine;\
        })()'""");

    database.transaction(() -> database.newDocument("Nested").set("depth", 0).save());

    assertThat(count("SELECT count() AS c FROM Nested")).isEqualTo(2);
  }

  @Test
  void theRecordOfARunIsNotBoundAfterwards() {
    database.command("sql", "CREATE DOCUMENT TYPE Probe");
    final MutableDocument document = database.newDocument("Probe").set("x", 1);
    final RID rid = savedProbe();

    final ScriptTriggerExecutor executor = new ScriptTriggerExecutor("record_probe",
        "typeof record === 'undefined' && typeof $record === 'undefined'");
    try {
      // The record is bound for this run, so the script answers false
      assertThat(executor.execute(database, document, null)).isFalse();
      // A run that binds no record must find none
      assertThat(executor.executeBeforeRead(database, rid)).isTrue();
    } finally {
      executor.close();
    }
  }

  @Test
  void theIdentityOfARunIsNotBoundAfterwards() {
    database.command("sql", "CREATE DOCUMENT TYPE Probe");
    final MutableDocument document = database.newDocument("Probe").set("x", 1);
    final RID rid = savedProbe();

    final ScriptTriggerExecutor executor = new ScriptTriggerExecutor("identity_probe",
        "typeof rid === 'undefined' && typeof $rid === 'undefined'");
    try {
      // The identity is bound for this run, so the script answers false
      assertThat(executor.executeBeforeRead(database, rid)).isFalse();
      // A run that binds no identity must find none
      assertThat(executor.execute(database, document, null)).isTrue();
    } finally {
      executor.close();
    }
  }

  @Test
  void twoTriggersWritingToEachOtherBothReturn() throws Exception {
    // Shortened from the default so the test does not spend five seconds waiting
    database.getConfiguration().setValue(GlobalConfiguration.COMMIT_LOCK_TIMEOUT, 1_000L);
    database.command("sql", "CREATE DOCUMENT TYPE Left");
    database.command("sql", "CREATE DOCUMENT TYPE Right");
    createMirrorTrigger("left_mirror", "Left", "Right");
    createMirrorTrigger("right_mirror", "Right", "Left");

    // Both scripts are running before either writes to the other type, so each one asks for a script that is busy
    final CountDownLatch bothRunning = new CountDownLatch(2);
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final Future<?> left = executor.submit(
          () -> database.transaction(() -> database.newDocument("Left").set("barrier", bothRunning).save()));
      final Future<?> right = executor.submit(
          () -> database.transaction(() -> database.newDocument("Right").set("barrier", bothRunning).save()));

      assertThat(failureOf(left) + failureOf(right)).contains("waiting for the script of trigger");
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void aWriteOutsideAnyScriptWaitsForABusyOneAsLongAsItTakes() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.COMMIT_LOCK_TIMEOUT, 200L);
    database.command("sql", "CREATE DOCUMENT TYPE Held");
    // Every record is refused, so there is nothing to commit and no commit lock to wait for
    database.command("sql", """
        CREATE TRIGGER held_guard BEFORE CREATE ON TYPE Held EXECUTE JAVASCRIPT '\
        (function () {\
        var release = record.get("release");\
        if (release != null) {\
        record.get("inside").countDown();\
        release.await();\
        }\
        return false;\
        })()'""");

    final CountDownLatch inside = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      final Future<?> holder = executor.submit(() -> database.transaction(
          () -> database.newDocument("Held").set("inside", inside).set("release", release).save()));
      assertThat(inside.await(60, TimeUnit.SECONDS)).isTrue();

      final AtomicReference<Thread> waiting = new AtomicReference<>();
      final Future<?> waiter = executor.submit(() -> {
        waiting.set(Thread.currentThread());
        database.transaction(() -> database.newDocument("Held").save());
      });
      // Only once it is parked on the busy script does the time it spends there say something
      await().atMost(60, TimeUnit.SECONDS).until(() -> isParkedOnTheTrigger(waiting.get()));
      // Several times the commit lock timeout: still waiting, not failed
      assertThatThrownBy(() -> waiter.get(1, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class);

      release.countDown();
      holder.get(60, TimeUnit.SECONDS);
      waiter.get(60, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  /** A trigger that, for a record carrying a barrier, meets the other writer at it and then writes to the other type. */
  private void createMirrorTrigger(final String name, final String type, final String otherType) {
    database.command("sql", """
        CREATE TRIGGER %s BEFORE CREATE ON TYPE %s EXECUTE JAVASCRIPT '\
        (function () {\
        var barrier = record.get("barrier");\
        if (barrier == null) return true;\
        barrier.countDown();\
        barrier.await();\
        database.newDocument("%s").save();\
        return false;\
        })()'""".formatted(name, type, otherType));
  }

  private static boolean isParkedOnTheTrigger(final Thread thread) {
    if (thread == null || (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING))
      return false;
    return Arrays.stream(thread.getStackTrace())
        .anyMatch(frame -> ScriptTriggerExecutor.class.getName().equals(frame.getClassName()));
  }

  /** The message the write failed with, empty when it went through. Not returning at all fails the test. */
  private static String failureOf(final Future<?> writer) throws InterruptedException, TimeoutException {
    try {
      writer.get(60, TimeUnit.SECONDS);
      return "";
    } catch (final ExecutionException e) {
      return String.valueOf(e.getCause().getMessage());
    }
  }

  private RID savedProbe() {
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Probe").set("x", 2).save().getIdentity());
    return rid[0];
  }

  private long count(final String sql) {
    return database.query("sql", sql).next().<Number>getProperty("c").longValue();
  }
}
