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
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.EventData;
import io.opentelemetry.sdk.trace.data.SpanData;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The statement of a query span is exported as the {@code db.statement} attribute. The spans of a few seconds travel in one OTLP
 * request, which a collector refuses as a whole above its receive limit (4 MiB by default), so an attribute with no limit let one
 * multi-megabyte statement drop every span exported with it (issue #15081). The status description of a failed span, which is the
 * message of its exception, is not an attribute and is bounded the same way.
 */
class TracingAttributeLimitTest {
  private static final int                 LIMIT     = 4096;
  private static final AttributeKey<String> STATEMENT = AttributeKey.stringKey("db.statement");

  @Test
  void aStatementLongerThanTheLimitIsCutToIt() {
    final SpanData span = exportedQuerySpan("SELECT '" + "x".repeat(100_000) + "'", null);

    final String exported = span.getAttributes().get(STATEMENT);
    assertThat(exported).hasSize(LIMIT);
    assertThat(exported).startsWith("SELECT 'xxx");
  }

  @Test
  void aShortStatementIsExportedWhole() {
    final SpanData span = exportedQuerySpan("SELECT FROM Doc WHERE a = 1", null);

    assertThat(span.getAttributes().get(STATEMENT)).isEqualTo("SELECT FROM Doc WHERE a = 1");
  }

  @Test
  void theExceptionOfAFailedQueryIsCutToo() {
    final SpanData span = exportedQuerySpan("SELECT FROM Doc", new IllegalStateException("m".repeat(100_000)));

    assertThat(span.getEvents()).hasSize(1);
    final EventData event = span.getEvents().get(0);
    assertThat(event.getAttributes().get(AttributeKey.stringKey("exception.message"))).hasSize(LIMIT);
    assertThat(event.getAttributes().get(AttributeKey.stringKey("exception.stacktrace")).length()).isLessThanOrEqualTo(LIMIT);

    // The bridge also copies the message into the status description, which the attribute limit does not reach
    assertThat(span.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
    assertThat(span.getStatus().getDescription()).hasSize(LIMIT);
    assertThat(span.getStatus().getDescription()).startsWith("mmm");
  }

  @Test
  void aShortErrorMessageIsKeptWholeInTheStatus() {
    final SpanData span = exportedQuerySpan("SELECT FROM Doc", new IllegalStateException("boom"));

    assertThat(span.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
    assertThat(span.getStatus().getDescription()).isEqualTo("boom");
  }

  @Test
  void theStatusDescriptionIsNeverCutInsideASurrogatePair() {
    // The limit falls between the two halves of the emoji: the cut drops the high half rather than leave it alone
    final String message = "m".repeat(LIMIT - 1) + "😀" + "m".repeat(10);
    final SpanData span = exportedQuerySpan("SELECT FROM Doc", new IllegalStateException(message));

    final String description = span.getStatus().getDescription();
    assertThat(description).hasSize(LIMIT - 1);
    assertThat(Character.isHighSurrogate(description.charAt(description.length() - 1))).isFalse();
  }

  private static SpanData exportedQuerySpan(final String statement, final Throwable failure) {
    final ObservationRegistry registry = ObservationRegistry.create();
    final InMemorySpanExporter exporter = InMemorySpanExporter.create();
    final TracingPlugin plugin = new TracingPlugin();
    plugin.attachForTest(registry, exporter);
    try {
      final MicrometerQueryTracer tracer = new MicrometerQueryTracer(registry);
      try (final QueryTracer.Span span = tracer.beginQuery("http", "db", "sql", "query", statement)) {
        if (failure != null)
          span.error(failure);
      }
      return exporter.getFinishedSpanItems().stream().filter(s -> s.getName().contains("arcadedb.query")).findFirst().orElseThrow();
    } finally {
      plugin.stopService();
    }
  }
}
