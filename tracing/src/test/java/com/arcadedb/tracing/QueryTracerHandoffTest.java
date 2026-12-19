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
package com.arcadedb.tracing;

import com.arcadedb.database.QueryTracer;
import com.arcadedb.server.monitor.MicrometerQueryTracer;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The span of a command that another thread runs for a request (an asynchronous command) has to continue the request's trace: it is a
 * child of the request's span, in its trace, instead of the root of a trace of its own that is sampled on its own.
 */
class QueryTracerHandoffTest {

  @Test
  void aCommandRunByAnotherThreadIsAChildOfTheRequestSpanEvenAfterTheRequestEnded() throws Exception {
    final ObservationRegistry registry = ObservationRegistry.create();
    final InMemorySpanExporter exporter = InMemorySpanExporter.create();
    final TracingPlugin plugin = new TracingPlugin();
    plugin.attachForTest(registry, exporter);
    try {
      final MicrometerQueryTracer tracer = new MicrometerQueryTracer(registry);

      // The request: its span is open while the command is submitted, and ended by the time a worker runs it (the 202 went out)
      final Observation request = Observation.createNotStarted("test.request", registry).start();
      final QueryTracer.Handoff handoff;
      try (final Observation.Scope ignored = request.openScope()) {
        handoff = tracer.capture();
      }
      request.stop();
      assertThat(handoff).as("an open span is a context to hand over").isNotNull();

      final Thread worker = new Thread(() -> {
        try (final QueryTracer.Scope ignored = handoff.attach();
            final QueryTracer.Span span = tracer.beginQuery("http", "db", "sql", "command", "INSERT INTO Doc SET a = 1")) {
          // the command
        }
      });
      worker.start();
      worker.join();

      final List<SpanData> spans = exporter.getFinishedSpanItems();
      final SpanData requestSpan = spans.stream().filter(s -> s.getName().contains("test.request")).findFirst().orElseThrow();
      final SpanData commandSpan = spans.stream().filter(s -> s.getName().contains("arcadedb.query")).findFirst().orElseThrow();
      assertThat(commandSpan.getTraceId()).isEqualTo(requestSpan.getTraceId());
      assertThat(commandSpan.getParentSpanId()).isEqualTo(requestSpan.getSpanId());
    } finally {
      plugin.stopService();
    }
  }

  @Test
  void theWorkerHasNoRequestSpanOnceTheHandoffScopeIsClosed() throws Exception {
    final ObservationRegistry registry = ObservationRegistry.create();
    final InMemorySpanExporter exporter = InMemorySpanExporter.create();
    final TracingPlugin plugin = new TracingPlugin();
    plugin.attachForTest(registry, exporter);
    try {
      final MicrometerQueryTracer tracer = new MicrometerQueryTracer(registry);
      final Observation request = Observation.createNotStarted("test.request", registry).start();
      final QueryTracer.Handoff handoff;
      try (final Observation.Scope ignored = request.openScope()) {
        handoff = tracer.capture();
      }
      request.stop();

      final boolean[] stillAttached = new boolean[1];
      final Thread worker = new Thread(() -> {
        try (final QueryTracer.Scope ignored = handoff.attach()) {
          // attached
        }
        stillAttached[0] = registry.getCurrentObservation() != null;
      });
      worker.start();
      worker.join();

      assertThat(stillAttached[0]).as("the worker is reused for the next command: nothing of the request stays on it").isFalse();
    } finally {
      plugin.stopService();
    }
  }

  @Test
  void thereIsNothingToHandOverWithoutATracerOrAnOpenSpan() {
    final ObservationRegistry noTracing = ObservationRegistry.create();
    assertThat(new MicrometerQueryTracer(noTracing).capture()).as("no handler: the registry is a no-op").isNull();

    final ObservationRegistry registry = ObservationRegistry.create();
    final TracingPlugin plugin = new TracingPlugin();
    plugin.attachForTest(registry, InMemorySpanExporter.create());
    try {
      assertThat(new MicrometerQueryTracer(registry).capture()).as("no span open on this thread").isNull();
    } finally {
      plugin.stopService();
    }
  }
}
