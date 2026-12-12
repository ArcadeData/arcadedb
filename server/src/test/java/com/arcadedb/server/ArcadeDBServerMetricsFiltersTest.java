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
package com.arcadedb.server;

import com.arcadedb.server.http.handler.AbstractServerHttpHandler;
import com.arcadedb.server.monitor.MicrometerQueryMetricsRecorder;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for the registry-side cardinality backstops {@link ArcadeDBServer} installs on the RED timers.
 * The recorder and the HTTP handler already collapse client-influenced tag values onto constants, so these
 * filters exist for the case where that collapse is bypassed by a future route, a new wire protocol, or a
 * regression: past the budget the meter must be denied rather than registered forever (issues #6805, #7122).
 * The method tag of the HTTP timer is bounded the same way.
 * <p>
 * Applied to a throwaway registry rather than to {@code Metrics.globalRegistry}, because a
 * {@code MeterFilter} can never be removed from a registry once installed.
 */
class ArcadeDBServerMetricsFiltersTest {

  @Test
  void theLanguageTagOfTheQueryTimerIsCappedInTheRegistry() {
    final MeterRegistry registry = new SimpleMeterRegistry();
    ArcadeDBServer.installCardinalityMeterFilters(registry.config());

    final int budget = MicrometerQueryMetricsRecorder.MAX_LANGUAGE_TAG_VALUES
        + MicrometerQueryMetricsRecorder.RESERVED_LANGUAGE_TAG_VALUES;
    for (int i = 0; i < budget; i++)
      queryTimer(registry, "lang" + i, "graph");

    // Everything inside the budget is registered, so real languages keep their own series.
    assertThat(registry.find("arcadedb.query.duration").timers()).hasSize(budget);

    queryTimer(registry, "one-language-too-many", "graph");

    assertThat(registry.find("arcadedb.query.duration").tag("language", "one-language-too-many").timer())
        .as("past the budget the meter must be denied, never registered permanently").isNull();
    assertThat(registry.find("arcadedb.query.duration").timers()).hasSize(budget);
  }

  @Test
  void theDatabaseTagOfTheQueryTimerIsCappedInTheRegistry() {
    final MeterRegistry registry = new SimpleMeterRegistry();
    ArcadeDBServer.installCardinalityMeterFilters(registry.config());

    final int budget = MicrometerQueryMetricsRecorder.MAX_DB_TAG_VALUES
        + MicrometerQueryMetricsRecorder.RESERVED_DB_TAG_VALUES;
    for (int i = 0; i < budget; i++)
      queryTimer(registry, "sql", "db" + i);

    queryTimer(registry, "sql", "one-database-too-many");

    assertThat(registry.find("arcadedb.query.duration").tag("db", "one-database-too-many").timer())
        .as("database-name churn must not grow the registry without bound").isNull();
    assertThat(registry.find("arcadedb.query.duration").timers()).hasSize(budget);
  }

  /**
   * The filter above DENIES a meter whose db would be one name too many, and a denied meter records nothing. The recorder has to
   * collapse the names past the budget onto "other" before it gets there, or every sample of the 1,002nd database and of every one
   * after it is dropped: neither its own series nor the "other" one carries it. The registry here is the one the server installs the
   * filters on, added to the global one the recorder registers its timers in.
   */
  @Test
  void theQueriesOfDatabasesPastTheBudgetAreRecordedOnTheOverflowSeriesNotDropped() {
    final String protocol = "db-budget-test";
    final MeterRegistry registry = new SimpleMeterRegistry();
    ArcadeDBServer.installCardinalityMeterFilters(registry.config());
    MicrometerQueryMetricsRecorder.resetDatabaseBudget();
    MicrometerQueryMetricsRecorder.invalidateTimerCache();
    Metrics.addRegistry(registry);
    try {
      final MicrometerQueryMetricsRecorder recorder = new MicrometerQueryMetricsRecorder();
      final int extra = 50;
      final int databases = MicrometerQueryMetricsRecorder.MAX_DB_TAG_VALUES + extra;
      for (int i = 0; i < databases; i++)
        recorder.record(protocol, "db" + i, "sql", "query", 1_000L);

      long recorded = 0;
      for (final Timer timer : registry.find("arcadedb.query.duration").tag("protocol", protocol).timers())
        recorded += timer.count();
      assertThat(recorded).as("every query is counted on some series").isEqualTo(databases);

      final Timer overflow = registry.find("arcadedb.query.duration").tag("protocol", protocol).tag("db", "other").timer();
      assertThat(overflow).as("the names past the budget share the overflow series").isNotNull();
      assertThat(overflow.count()).isEqualTo(extra);

      // The names inside the budget keep their own series
      assertThat(registry.find("arcadedb.query.duration").tag("protocol", protocol).tag("db", "db0").timer()).isNotNull();
    } finally {
      Metrics.removeRegistry(registry);
      MicrometerQueryMetricsRecorder.invalidateTimerCache();
      MicrometerQueryMetricsRecorder.resetDatabaseBudget();
      for (final Meter meter : new ArrayList<>(Metrics.globalRegistry.find("arcadedb.query.duration").tag("protocol", protocol).meters()))
        Metrics.globalRegistry.remove(meter);
    }
  }

  @Test
  void thePathTagOfTheHttpTimerIsStillCapped() {
    // The #5025 filter must survive the extraction that moved all four into one method.
    final MeterRegistry registry = new SimpleMeterRegistry();
    ArcadeDBServer.installCardinalityMeterFilters(registry.config());

    for (int i = 0; i < 100; i++)
      Timer.builder("arcadedb.http.requests").tag("path", "/p" + i).tag("db", "none").register(registry);

    Timer.builder("arcadedb.http.requests").tag("path", "/one-too-many").tag("db", "none").register(registry);

    assertThat(registry.find("arcadedb.http.requests").tag("path", "/one-too-many").timer()).isNull();
  }

  @Test
  void theMethodTagOfTheHttpTimerIsCappedInTheRegistry() {
    final MeterRegistry registry = new SimpleMeterRegistry();
    ArcadeDBServer.installCardinalityMeterFilters(registry.config());

    final int budget = AbstractServerHttpHandler.MAX_METHOD_TAG_VALUES;
    for (int i = 0; i < budget; i++)
      Timer.builder("arcadedb.http.requests").tag("method", "M" + i).tag("path", "unmatched").tag("db", "none").register(registry);

    // Everything inside the budget is registered, so the standard methods keep their own series.
    assertThat(registry.find("arcadedb.http.requests").timers()).hasSize(budget);

    for (int i = 0; i < 100; i++)
      Timer.builder("arcadedb.http.requests").tag("method", "EXTRA" + i).tag("path", "unmatched").tag("db", "none")
          .register(registry);

    assertThat(registry.find("arcadedb.http.requests").timers())
        .as("past the budget the meter must be denied, never registered permanently").hasSize(budget);
    assertThat(registry.find("arcadedb.http.requests").tag("method", "EXTRA0").timer()).isNull();
  }

  private static void queryTimer(final MeterRegistry registry, final String language, final String db) {
    Timer.builder("arcadedb.query.duration")
        .tag("protocol", "http")
        .tag("db", db)
        .tag("language", language)
        .tag("type", "query")
        .register(registry);
  }
}
