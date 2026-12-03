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
package com.arcadedb.server.monitor;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** The pool that cuts the delta segments of the vector indexes reaches the Studio "Executor Pools" card (issue #13954). */
class PoolMetricsVectorSegmentTest {

  @Test
  void segmentBuildPoolIsExportedWithItsRejections() {
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    new PoolMetrics().bindTo(registry);

    final Set<String> names = registry.getMeters().stream()
        .filter(m -> "vector_segment_build".equals(m.getId().getTag("pool")))
        .map(Meter::getId)
        .map(Meter.Id::getName)
        .collect(Collectors.toSet());
    assertThat(names).containsExactlyInAnyOrder(
        "arcadedb.executor.pool.size",
        "arcadedb.executor.pool.active",
        "arcadedb.executor.queue.depth",
        "arcadedb.executor.queue.capacity_remaining",
        "arcadedb.executor.tasks.completed",
        "arcadedb.executor.tasks.caller_run_fallbacks",
        "arcadedb.executor.tasks.reclaimed",
        PoolMetrics.REJECTED_GAUGE);
  }

  /** The pool refuses a task rather than running it on the submitter, so its free capacity is not described as a caller-runs margin. */
  @Test
  void segmentBuildPoolCapacityDescribesARefusalNotACallerRun() {
    final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    new PoolMetrics().bindTo(registry);

    final Meter capacity = registry.find("arcadedb.executor.queue.capacity_remaining").tag("pool", "vector_segment_build").meter();
    assertThat(capacity).isNotNull();
    assertThat(capacity.getId().getDescription()).as("capacity description").doesNotContain("caller-runs").contains("refused");
    final Meter rejected = registry.find(PoolMetrics.REJECTED_GAUGE).tag("pool", "vector_segment_build").meter();
    assertThat(rejected.getId().getDescription()).as("rejections description").contains("once a thread frees");
  }
}
