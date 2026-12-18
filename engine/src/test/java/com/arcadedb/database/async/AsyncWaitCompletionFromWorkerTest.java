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
package com.arcadedb.database.async;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.exception.NeedRetryException;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code async().waitCompletion()} called by one of the executor's own workers waits for a queue only the caller drains: it
 * parked the worker for good, or, with a timeout, always answered false after waiting the whole time. It is refused instead,
 * as {@code Database.waitForAsyncCompletion()} and the quiescence already do.
 */
class AsyncWaitCompletionFromWorkerTest extends TestHelper {

  @Test
  void waitingFromARecordCallbackIsRefused() {
    database.getSchema().createDocumentType("T");
    database.async().setParallelLevel(2);

    final AtomicReference<Throwable> refusal = new AtomicReference<>();
    final AtomicReference<Boolean> waited = new AtomicReference<>();

    // a bounded wait inside the callback: before the refusal it came back false after the whole timeout
    database.async().createRecord(database.newDocument("T").set("x", 1), record -> {
      try {
        waited.set(database.async().waitCompletion(200));
      } catch (final Throwable e) {
        refusal.set(e);
      }
    });

    database.async().waitCompletion();

    assertThat(waited.get()).isNull();
    assertThat(refusal.get()).isInstanceOf(NeedRetryException.class).hasMessageContaining("own worker threads");
  }

  @Test
  void waitingFromTheExecutorWideCallbackIsRefused() {
    database.getSchema().createDocumentType("T");

    final AtomicReference<Throwable> refusal = new AtomicReference<>();
    database.async().onOk(() -> {
      try {
        database.async().waitCompletion(200);
      } catch (final Throwable e) {
        refusal.compareAndSet(null, e);
      }
    });

    database.async().createRecord(database.newDocument("T").set("x", 1), null);
    database.async().waitCompletion();

    assertThat(refusal.get()).isInstanceOf(NeedRetryException.class);
  }

  @Test
  void anUnboundedWaitFromAnAsyncTransactionIsRefused() {
    database.getSchema().createDocumentType("T");

    final AtomicReference<Throwable> refusal = new AtomicReference<>();
    final AtomicReference<Boolean> returned = new AtomicReference<>();

    // the no-timeout overload inside a transaction block: before the refusal it parked the worker for good, so the bounded
    // wait below is what turns that into a failure instead of a hang
    database.async().transaction(() -> {
      database.newDocument("T").set("x", 1).save();
      try {
        database.async().waitCompletion();
        returned.set(Boolean.TRUE);
      } catch (final NeedRetryException e) {
        refusal.set(e);
      }
    });

    assertThat(database.async().waitCompletion(30_000)).isTrue();
    assertThat(returned.get()).isNull();
    assertThat(refusal.get()).isInstanceOf(NeedRetryException.class).hasMessageContaining("own worker threads");
    assertThat(database.countType("T", true)).isEqualTo(1);
  }

  @Test
  void aWorkerOfAnotherDatabaseCanStillWait() {
    database.getSchema().createDocumentType("T");

    final Database other = createDatabase(getDatabasePath() + "-other");
    try {
      other.getSchema().createDocumentType("O");
      other.async().createRecord(other.newDocument("O").set("x", 1), null);

      // a worker of THIS database waiting for the executor of ANOTHER one: not its own queue, so not refused
      final AtomicReference<Object> outcome = new AtomicReference<>();
      database.async().createRecord(database.newDocument("T").set("x", 1), record -> {
        try {
          outcome.set(other.async().waitCompletion(30_000));
        } catch (final Throwable e) {
          outcome.set(e);
        }
      });

      assertThat(database.async().waitCompletion(60_000)).isTrue();
      assertThat(outcome.get()).isEqualTo(Boolean.TRUE);
      assertThat(other.countType("O", true)).isEqualTo(1);
    } finally {
      other.drop();
    }
  }

  @Test
  void waitingFromOutsideTheExecutorStillWorks() {
    database.getSchema().createDocumentType("T");
    for (int i = 0; i < 100; i++)
      database.async().createRecord(database.newDocument("T").set("x", i), null);

    assertThat(database.async().waitCompletion(60_000)).isTrue();
    assertThat(database.countType("T", true)).isEqualTo(100);
  }
}
