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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.QueryTracer;
import com.arcadedb.server.monitor.MicrometerQueryTracer;
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.EventData;
import io.opentelemetry.sdk.trace.data.SpanData;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The statement of a query span is exported as the {@code db.statement} attribute. The spans of a few seconds travel in one OTLP
 * request, which a collector refuses as a whole above its receive limit (4 MiB by default), so an attribute with no limit let one
 * multi-megabyte statement drop every span exported with it.
 */
class TracingAttributeLimitTest {
  private static final AttributeKey<String> STATEMENT = AttributeKey.stringKey("db.statement");

  @Test
  void aStatementLongerThanTheLimitIsCutToIt() {
    final int limit = 200;
    final SpanData span = exportedQuerySpan("SELECT '" + "x".repeat(100_000) + "'", limit, false);

    final String exported = span.getAttributes().get(STATEMENT);
    assertThat(exported).hasSize(limit);
    assertThat(exported).startsWith("SELECT 'xxx");
  }

  @Test
  void aShortStatementIsExportedWhole() {
    final SpanData span = exportedQuerySpan("SELECT FROM Doc WHERE a = 1", 200, false);

    assertThat(span.getAttributes().get(STATEMENT)).isEqualTo("SELECT FROM Doc WHERE a = 1");
  }

  @Test
  void theDefaultLimitIsFinite() {
    final String statement = "SELECT '" + "x".repeat(50_000) + "'";
    final SpanData span = exportedQuerySpan(statement, null, false);

    assertThat(span.getAttributes().get(STATEMENT)).hasSize(4096);
  }

  @Test
  void zeroMeansNoLimit() {
    final String statement = "SELECT '" + "x".repeat(50_000) + "'";
    final SpanData span = exportedQuerySpan(statement, 0, false);

    assertThat(span.getAttributes().get(STATEMENT)).isEqualTo(statement);
  }

  @Test
  void theMessageOfTheExceptionOfAFailedQueryIsCutToo() {
    final int limit = 300;
    final SpanData span = exportedQuerySpan("SELECT FROM Doc", limit, true);

    assertThat(span.getEvents()).hasSize(1);
    final EventData event = span.getEvents().get(0);
    assertThat(event.getAttributes().get(AttributeKey.stringKey("exception.message"))).hasSize(limit);
    assertThat(event.getAttributes().get(AttributeKey.stringKey("exception.stacktrace")).length()).isLessThanOrEqualTo(limit);
  }

  private static SpanData exportedQuerySpan(final String statement, final Integer limit, final boolean fail) {
    final ContextConfiguration configuration = new ContextConfiguration();
    if (limit != null)
      configuration.setValue(GlobalConfiguration.SERVER_METRICS_TRACING_MAX_ATTRIBUTE_LENGTH, limit);

    final ObservationRegistry registry = ObservationRegistry.create();
    final InMemorySpanExporter exporter = InMemorySpanExporter.create();
    final TracingPlugin plugin = new TracingPlugin();
    plugin.attachForTest(registry, exporter, configuration, Map.of());
    try {
      final MicrometerQueryTracer tracer = new MicrometerQueryTracer(registry);
      try (final QueryTracer.Span span = tracer.beginQuery("http", "db", "sql", "query", statement)) {
        if (fail)
          span.error(new IllegalStateException("m".repeat(100_000)));
      }
      return exporter.getFinishedSpanItems().stream().filter(s -> s.getName().contains("arcadedb.query")).findFirst().orElseThrow();
    } finally {
      plugin.stopService();
    }
  }
}
