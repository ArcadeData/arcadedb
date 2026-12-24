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
import com.arcadedb.engine.Bucket;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Reclaiming the paired {@code _ext} buckets of a type unpairs each of them and marks the bucket maps stale, and it used to do
 * both outside any schema frame, so without the database write lock. A rebuild of the maps the frame of another thread was
 * running at that moment (a DROP BUCKET rebuilds them when it saves) had read the types while the pair was still there: it
 * published those maps and reset the mark. Until the reclaim got the write lock to drop the bucket, the published maps said
 * the type still involved a bucket it had let go, and the next refresh of that other frame, which trusts the maps while
 * nothing marks them, found them different from the types: under {@code -ea} the unrelated DDL failed with "the bucket maps
 * maintained in place differ from the ones the types describe" (issue #13736).
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
@Tag("slow")
class ReclaimExternalBucketsConcurrentSchemaChangeTest extends TestHelper {

  private static final long   RUN_MS        = 30_000L;
  private static final int    PADDING_TYPES = 100;
  private static final int    BUCKETS       = 8;
  private static final String TYPE          = "Doc";
  /**
   * Fewer reclaim cycles than this means the loop was starved rather than raced, and a green run below it proves nothing: the
   * fixed code runs about 3000 cycles in 30 s on a laptop, so a slow CI runner still clears it.
   */
  private static final long   MIN_CYCLES    = 50L;

  @Test
  void aReclaimedExternalBucketNeverStaysInvolvedWhileAnotherThreadChangesTheSchema() throws Exception {
    // more types make each rebuild of the bucket maps longer, which widens the window the race needs
    for (int i = 0; i < PADDING_TYPES; i++)
      database.getSchema().createDocumentType("Padding" + i);

    final LocalDocumentType type = (LocalDocumentType) database.getSchema().createDocumentType(TYPE, BUCKETS);
    final Property blob = type.createProperty("blob", Type.STRING);

    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicLong schemaChanges = new AtomicLong();
    final ConcurrentLinkedQueue<Throwable> adversaryFailures = new ConcurrentLinkedQueue<>();
    final Thread adversary = new Thread(() -> {
      // a DROP BUCKET marks the maps stale, rebuilds them at its own save and refreshes them again when its frame ends: the
      // rebuild is the one the unpairing used to race, the refresh the one that then found the maps behind the types
      for (long n = 0; !stop.get(); n++)
        try {
          database.command("sql", "CREATE BUCKET Scratch" + n).close();
          database.command("sql", "DROP BUCKET Scratch" + n).close();
          schemaChanges.incrementAndGet();
        } catch (final Throwable e) {
          // an adversary that died would let the test pass with nothing racing it
          adversaryFailures.add(e);
          return;
        }
    }, "schema-changer");

    final List<String> staleEntries = new ArrayList<>();
    final List<Throwable> reclaimFailures = new ArrayList<>();
    final AtomicLong cycles = new AtomicLong();

    adversary.start();
    try {
      final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(RUN_MS);
      while (System.nanoTime() < deadline && staleEntries.isEmpty() && reclaimFailures.isEmpty() && adversaryFailures.isEmpty()) {
        blob.setExternal(true);
        final List<Integer> externalBucketIds = new ArrayList<>(BUCKETS);
        for (final Bucket bucket : type.getBuckets(false))
          externalBucketIds.add(type.getExternalBucketIdFor(bucket.getFileId()));
        assertThat(externalBucketIds).as("every bucket of the type got its paired bucket").hasSize(BUCKETS).doesNotContainNull();

        blob.setExternal(false);
        try {
          type.reclaimEmptyExternalBuckets();
        } catch (final AssertionError | RuntimeException e) {
          // under -ea a frame compares the maps it did not rebuild with the ones the types describe
          reclaimFailures.add(e);
        }

        // only the type under test is asked for: the other thread's types come and go, and never answer for these files
        for (final Integer externalBucketId : externalBucketIds)
          if (database.getSchema().getInvolvedTypeByBucketId(externalBucketId) == type)
            staleEntries.add("file " + externalBucketId + " at cycle " + cycles.get());
        cycles.incrementAndGet();
      }
    } finally {
      stop.set(true);
      adversary.join(30_000L);
    }

    final StringWriter reclaimStack = new StringWriter();
    if (!reclaimFailures.isEmpty())
      reclaimFailures.getFirst().printStackTrace(new PrintWriter(reclaimStack));
    assertThat(reclaimFailures).as("failures of the reclaim over %d cycles%n%s", cycles.get(), reclaimStack).isEmpty();
    assertThat(staleEntries).as("dropped external buckets still answering to the type '%s' over %d cycles", TYPE, cycles.get())
        .isEmpty();

    // the adversary was there for the whole run: it changed the schema, it did not die, and it ended when asked
    final StringWriter adversaryStack = new StringWriter();
    if (!adversaryFailures.isEmpty())
      adversaryFailures.peek().printStackTrace(new PrintWriter(adversaryStack));
    assertThat(adversaryFailures).as("unexpected failures of the schema-changing thread%n%s", adversaryStack).isEmpty();
    assertThat(schemaChanges.get()).as("schema changes made by the other thread over %d cycles", cycles.get()).isPositive();
    assertThat(adversary.isAlive()).as("the schema-changing thread ended after the loop").isFalse();
    assertThat(cycles.get()).as("reclaim cycles run against %d concurrent schema changes", schemaChanges.get())
        .isGreaterThanOrEqualTo(MIN_CYCLES);
  }
}
