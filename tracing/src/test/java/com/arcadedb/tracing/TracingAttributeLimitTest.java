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
import io.opentelemetry.exporter.internal.otlp.traces.TraceRequestMarshaler;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.EventData;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The statement of a query span is exported as the {@code db.statement} attribute. The spans of a few seconds travel in one OTLP
 * request, which a collector refuses as a whole above its receive limit (4 MiB by default), so an attribute with no limit let one
 * multi-megabyte statement drop every span exported with it (issue #15081). The status description of a failed span, which is the
 * message of its exception, is not an attribute and is bounded the same way. And since the limit bounds one span, not a batch, a
 * batch that still adds up past the collector's limit goes out as several requests.
 */
class TracingAttributeLimitTest {
  private static final int                  LIMIT           = TracingPlugin.MAX_ATTRIBUTE_LENGTH;
  // Default receive limit of the OpenTelemetry Collector's OTLP receiver and of a gRPC server
  private static final int                  COLLECTOR_LIMIT = 4 * 1024 * 1024;
  private static final AttributeKey<String> STATEMENT       = AttributeKey.stringKey("db.statement");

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

  @Test
  void aBurstOfFailedQueriesIsSplitIntoRequestsTheCollectorAccepts() {
    // Every span is at the limit four times over: statement, exception message, stack trace and status description. One batch of
    // them, as the BatchSpanProcessor sends it, is more than the collector takes, so in one request it would be refused as a whole
    final List<SpanData> spans = exportedQuerySpans(400, "SELECT '" + "x".repeat(10_000) + "'", "m".repeat(10_000));
    assertThat(encodedSize(spans)).isGreaterThan(COLLECTOR_LIMIT);

    final RecordingExporter recorder = new RecordingExporter();
    final CompletableResultCode result = new TracingPlugin.BoundedSpanExporter(recorder).export(spans);

    assertThat(result.join(10, TimeUnit.SECONDS).isSuccess()).isTrue();
    assertThat(recorder.requests).hasSizeGreaterThan(1);
    final List<SpanData> exported = new ArrayList<>();
    for (final Collection<SpanData> request : recorder.requests) {
      assertThat(encodedSize(request)).isLessThanOrEqualTo(TracingPlugin.MAX_EXPORT_REQUEST_BYTES);
      exported.addAll(request);
    }
    // Nothing is lost or reordered by the split
    assertThat(exported).isEqualTo(spans);
  }

  @Test
  void aBatchWithinTheBudgetIsPassedOnAsItIs() {
    final List<SpanData> spans = exportedQuerySpans(50, "SELECT FROM Doc WHERE a = 1", "boom");

    final RecordingExporter recorder = new RecordingExporter();
    new TracingPlugin.BoundedSpanExporter(recorder).export(spans);

    assertThat(recorder.requests).hasSize(1);
    assertThat(recorder.requests.get(0)).isSameAs(spans);
  }

  @Test
  void theEstimateIsNeverBelowTheEncodedSize() {
    final List<SpanData> spans = new ArrayList<>();
    spans.addAll(exportedQuerySpans(20, "SELECT '" + "é😀".repeat(3_000) + "'", "ü".repeat(5_000)));
    spans.addAll(exportedQuerySpans(20, "SELECT FROM Doc", null));

    final TracingPlugin.EncodedSizeEstimate estimate = new TracingPlugin.EncodedSizeEstimate();
    for (final SpanData span : spans)
      estimate.add(span);

    assertThat(estimate.bytes).isGreaterThanOrEqualTo(encodedSize(spans));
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

  /**
   * {@code count} query spans as the plugin exports them, each failed with {@code errorMessage} unless it is null.
   */
  private static List<SpanData> exportedQuerySpans(final int count, final String statement, final String errorMessage) {
    final ObservationRegistry registry = ObservationRegistry.create();
    final InMemorySpanExporter exporter = InMemorySpanExporter.create();
    final TracingPlugin plugin = new TracingPlugin();
    plugin.attachForTest(registry, exporter);
    try {
      final MicrometerQueryTracer tracer = new MicrometerQueryTracer(registry);
      for (int i = 0; i < count; i++)
        try (final QueryTracer.Span span = tracer.beginQuery("http", "db", "sql", "query", statement)) {
          if (errorMessage != null)
            span.error(new IllegalStateException(errorMessage));
        }
      final List<SpanData> spans = exporter.getFinishedSpanItems();
      assertThat(spans).hasSize(count);
      return spans;
    } finally {
      plugin.stopService();
    }
  }

  /**
   * Size of the OTLP request the exporter would send for {@code spans}, measured with the encoder the OTLP exporter uses.
   */
  private static long encodedSize(final Collection<SpanData> spans) {
    return TraceRequestMarshaler.create(spans).getBinarySerializedSize();
  }

  private static final class RecordingExporter implements SpanExporter {
    private final List<Collection<SpanData>> requests = new ArrayList<>();

    @Override
    public CompletableResultCode export(final Collection<SpanData> spans) {
      requests.add(spans);
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode flush() {
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode shutdown() {
      return CompletableResultCode.ofSuccess();
    }
  }
}
