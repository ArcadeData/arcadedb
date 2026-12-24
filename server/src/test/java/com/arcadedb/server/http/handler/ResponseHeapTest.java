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
package com.arcadedb.server.http.handler;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.serializer.json.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a response takes from the heap budget all the queries share while its rows are added, and what it gives back.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class ResponseHeapTest {
  private static final long MB = 1024 * 1024;

  @AfterEach
  void resetBudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.reset();
  }

  /** A row of about {@code kilobytes} KB. */
  private static JSONObject row(final int kilobytes) {
    return new JSONObject().put("payload", "x".repeat(kilobytes * 1024));
  }

  @Test
  void theRowsOfAResponseAreChargedAndGivenBackWhenItIsClosed() {
    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 64);

    try (final ResponseHeap heap = new ResponseHeap("test response")) {
      for (int i = 0; i < 20; i++)
        heap.add(row(100));

      // twenty rows of 100KB, in the copies a response is held in
      assertThat(QueryHeapBudget.getReservedBytes() - baseline).isGreaterThanOrEqualTo(2 * MB * ResponseHeap.COPIES);
    }

    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }

  @Test
  void whatWasAddedSinceAPointCanBeGivenBack() {
    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 64);

    try (final ResponseHeap heap = new ResponseHeap("test response")) {
      heap.add(row(1_000));
      heap.add(row(1));
      final long held = heap.heldBytes();
      heap.add(row(2_000));
      heap.add(row(2));
      heap.giveBackTo(held);
      assertThat(heap.heldBytes()).isEqualTo(held);
      heap.giveBackTo(held);
      assertThat(heap.heldBytes()).isEqualTo(held);
      heap.giveBackTo(0L);
      assertThat(heap.heldBytes()).isZero();
    }
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }

  @Test
  void aRefusedChargeLeavesWhatWasAddedBeforeStillCounted() {
    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 4);

    try (final ResponseHeap heap = new ResponseHeap("test response")) {
      // below a batch: not handed to the tracker yet
      heap.add(row(10));
      final long held = heap.heldBytes();
      assertThatThrownBy(() -> heap.add(row(4_096))).isInstanceOf(HeapLimitExceededException.class);
      heap.giveBackTo(held);
      assertThat(heap.heldBytes()).isEqualTo(held);
    }
    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }

  @Test
  void aSmallResponseNeverReachesTheBudget() {
    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 64);

    try (final ResponseHeap heap = new ResponseHeap("test response")) {
      for (int i = 0; i < 100; i++)
        heap.add(row(0));

      assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
    }
  }

  @Test
  void aResponseLargerThanTheWholeBudgetIsRefusedAndWhatItTookIsGivenBack() {
    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 4);

    assertThatThrownBy(() -> {
      try (final ResponseHeap heap = new ResponseHeap("test response")) {
        for (int i = 0; i < 100; i++)
          heap.add(row(512));
      }
    }).isInstanceOf(HeapLimitExceededException.class);

    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }

  @Test
  void aResponseThatFindsTheBudgetHeldByOtherQueriesIsRefusedWithARetryableError() {
    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 16);

    final QueryHeapTracker others = new QueryHeapTracker();
    others.charge(QueryHeapTracker.UNRESERVED_BYTES + QueryHeapBudget.getLimitBytes() - QueryHeapBudget.getReservedBytes() - MB / 2,
        "other queries");
    try {
      assertThatThrownBy(() -> {
        try (final ResponseHeap heap = new ResponseHeap("test response")) {
          for (int i = 0; i < 100; i++)
            heap.add(row(100));
        }
      }).isInstanceOf(QueryHeapBudgetExceededException.class);
    } finally {
      others.close();
    }

    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }

  @Test
  void nothingIsChargedWhileTheBudgetIsDisabled() {
    final long baseline = QueryHeapBudget.getReservedBytes();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(0);

    try (final ResponseHeap heap = new ResponseHeap("test response")) {
      assertThat(heap.isEnabled()).isFalse();
      for (int i = 0; i < 20; i++)
        heap.add(row(100));

      assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
    }
  }

  @Test
  void aStreamedRowIsGivenBackBeforeTheNextOneIsAdded() {
    final long baseline = QueryHeapBudget.getReservedBytes();
    // a budget that holds one row at a time, in its copies, and not two
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(baseline / MB + 4);

    try (final ResponseHeap heap = new ResponseHeap("test row")) {
      for (int i = 0; i < 50; i++) {
        heap.add(row(512));
        heap.close();
      }
    }

    assertThat(QueryHeapBudget.getReservedBytes()).isEqualTo(baseline);
  }
}
