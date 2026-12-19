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
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A callback of {@code async().scanType()} that returns false ends the scan of the type: the other buckets must not go on
 * delivering records to it. It used to end only the scan of the bucket the record came from (#14456).
 */
class AsyncScanTypeStopsAllBucketsTest extends TestHelper {
  private static final String TYPE    = "Scanned";
  private static final int    RECORDS = 90;

  @BeforeEach
  void createRecords() {
    database.getSchema().buildDocumentType().withName(TYPE).withTotalBuckets(3).create();
    database.transaction(() -> {
      for (int i = 0; i < RECORDS; i++)
        database.newDocument(TYPE).set("i", i).save();
    });
  }

  @Test
  void callbackReturningFalseIsNotCalledAgainByTheOtherBuckets() {
    // one worker scans the three buckets one after the other, so the number of calls is deterministic
    database.async().setParallelLevel(1);

    final AtomicInteger calls = new AtomicInteger();
    database.async().scanType(TYPE, false, record -> {
      calls.incrementAndGet();
      return false;
    });

    assertThat(calls.get()).isEqualTo(1);
  }

  @Test
  void callbackReturningTrueStillSeesEveryRecordOnce() {
    database.async().setParallelLevel(3);

    final AtomicInteger calls = new AtomicInteger();
    final Set<RID> seen = ConcurrentHashMap.newKeySet();
    database.async().scanType(TYPE, false, record -> {
      calls.incrementAndGet();
      seen.add(record.getIdentity());
      return true;
    });

    assertThat(calls.get()).isEqualTo(RECORDS);
    assertThat(seen).hasSize(RECORDS);
  }

  @Test
  void bucketTaskRunAfterTheStopDoesNotTouchItsBucket() {
    // a bucket task that runs once another bucket's callback asked to stop returns before it scans: no page is loaded
    final Bucket untouchable = (Bucket) Proxy.newProxyInstance(Bucket.class.getClassLoader(), new Class<?>[] { Bucket.class },
        (proxy, method, args) -> {
          throw new AssertionError("the bucket was accessed after the scan was stopped: " + method.getName());
        });

    final AtomicInteger calls = new AtomicInteger();
    final CountDownLatch latch = new CountDownLatch(1);
    final DatabaseAsyncScanBucket task = new DatabaseAsyncScanBucket(latch, record -> {
      calls.incrementAndGet();
      return true;
    }, null, untouchable, null, new AtomicBoolean(true));

    task.execute(null, null);
    task.completed();

    assertThat(calls.get()).isZero();
    assertThat(latch.getCount()).isZero();
  }
}
