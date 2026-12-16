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
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit test for the per-tuple timer cache in {@link MicrometerQueryMetricsRecorder} (issue #5025):
 * {@code record()} runs on the query hot path for every wire protocol, so a repeated tag tuple must
 * reuse the same cached {@link Timer} instead of rebuilding the builder/tags/id each time.
 * <p>
 * Also covers the bounds that keep that cache - and the meters it registers - finite (issue #7122):
 * the {@code language} tag arrives from the caller, so an unregistered value must collapse onto a
 * constant before it is ever used as a cache key, and the cache as a whole must have a ceiling.
 */
class MicrometerQueryMetricsRecorderTest {
  private static final String OVERFLOW_PROTOCOL = "overflow-test";

  @BeforeEach
  void startFromAnEmptyBudgetAndCache() {
    // Both are JVM-wide and the server tests share one fork: whatever ran before this class has admitted its own database names
    // and cached its own tuples, and the tests below count from zero.
    MicrometerQueryMetricsRecorder.invalidateTimerCache();
    MicrometerQueryMetricsRecorder.resetDatabaseBudget();
  }

  @AfterEach
  void dropTimersRegisteredByThisTest() {
    // The cache and Metrics.globalRegistry are both JVM-wide, so the overflow test below would otherwise
    // leave its fill behind for every later test sharing the fork.
    MicrometerQueryMetricsRecorder.invalidateTimerCache();
    MicrometerQueryMetricsRecorder.resetDatabaseBudget();
    final List<Meter> mine = new ArrayList<>();
    for (final Meter meter : Metrics.globalRegistry.find("arcadedb.query.duration").meters())
      if (meter.getId().getTag("protocol") != null && meter.getId().getTag("protocol").startsWith(OVERFLOW_PROTOCOL))
        mine.add(meter);
    mine.forEach(Metrics.globalRegistry::remove);
  }

  @Test
  void queryTimerIsCachedPerTagTuple() {
    final Timer first = MicrometerQueryMetricsRecorder.queryTimer("http", "graph", "sql", "query");
    final Timer second = MicrometerQueryMetricsRecorder.queryTimer("http", "graph", "sql", "query");

    // Same tag tuple -> the exact same cached Timer instance (cache hit, no per-call allocation).
    assertThat(second).isSameAs(first);

    // A different tuple resolves to a distinct timer.
    final Timer command = MicrometerQueryMetricsRecorder.queryTimer("http", "graph", "sql", "command");
    assertThat(command).isNotSameAs(first);
  }

  @Test
  void recordUsesTheCachedTimer() {
    final MicrometerQueryMetricsRecorder recorder = new MicrometerQueryMetricsRecorder();
    recorder.record("bolt", "graph", "cypher", "query", 1_000L);

    // The tuple recorded above must resolve to an already-cached timer (same instance returned).
    final Timer cached = MicrometerQueryMetricsRecorder.queryTimer("bolt", "graph", "cypher", "query");
    assertThat(MicrometerQueryMetricsRecorder.queryTimer("bolt", "graph", "cypher", "query")).isSameAs(cached);
  }

  @Test
  void anUnregisteredLanguageCollapsesToABoundedConstant() {
    // Issue #7122: the language reaches the recorder straight from the caller - db.query("<language>", ...),
    // the {lang} segment of the HTTP API - so echoing it verbatim registered one permanent
    // percentile-histogram Timer, plus one permanent cache entry, per invented name.
    final Timer bogus = MicrometerQueryMetricsRecorder.queryTimer("http", "graph", "not-a-language-12345", "query");

    assertThat(bogus.getId().getTag("language")).isEqualTo("unknown");

    // Two different invented names must land on the ONE collapsed timer, not on two.
    assertThat(MicrometerQueryMetricsRecorder.queryTimer("http", "graph", "not-a-language-67890", "query"))
        .isSameAs(bogus);
  }

  @Test
  void anUnregisteredLanguageIsNeverRetainedAsACacheKey() {
    // A MeterFilter can deny the meter but cannot stop computeIfAbsent from retaining the key, so the
    // collapse has to happen before anything is cached - otherwise the cache leaks even when the registry
    // does not (the third part of the #6805 fix).
    MicrometerQueryMetricsRecorder.invalidateTimerCache();

    for (int i = 0; i < 500; i++)
      MicrometerQueryMetricsRecorder.queryTimer("http", "graph", "bogus" + i, "query");

    // Exactly one entry: protocol|graph|unknown|query.
    assertThat(MicrometerQueryMetricsRecorder.cachedTimerCount()).isEqualTo(1);
  }

  @Test
  void aRegisteredLanguageKeepsItsOwnTagValue() {
    // sql is always registered, so the tag must stay useful - the collapse is a backstop, not the norm.
    assertThat(MicrometerQueryMetricsRecorder.queryTimer("http", "graph", "sql", "query").getId().getTag("language"))
        .isEqualTo("sql");
  }

  @Test
  void languageTagIsCaseNormalized() {
    // getEngine() lowercases before resolving, so "SQL" runs the sql engine. Without the same normalisation
    // here every case permutation of a real language would be its own tag value and its own cache entry.
    final Timer lower = MicrometerQueryMetricsRecorder.queryTimer("http", "graph", "sql", "query");

    assertThat(MicrometerQueryMetricsRecorder.queryTimer("http", "graph", "SQL", "query")).isSameAs(lower);
    assertThat(MicrometerQueryMetricsRecorder.queryTimer("http", "graph", "SqL", "query")).isSameAs(lower);
  }

  @Test
  void aNullLanguageCollapsesInsteadOfBeingTaggedNull() {
    assertThat(MicrometerQueryMetricsRecorder.queryTimer("http", "graph", null, "query").getId().getTag("language"))
        .isEqualTo("unknown");
  }

  @Test
  void theDatabaseTagCollapsesOnceTheCacheCeilingIsReached() {
    // With the language bounded and the database names bounded by their own budget, the cache is still the last backstop: names
    // within the budget times protocol/type combinations can outgrow it. So the fill below is the whole budget of names on as
    // many protocols as the ceiling needs.
    MicrometerQueryMetricsRecorder.invalidateTimerCache();

    final int protocols = MicrometerQueryMetricsRecorder.MAX_QUERY_TIMERS / MicrometerQueryMetricsRecorder.MAX_DB_TAG_VALUES;
    for (int p = 0; p < protocols; p++)
      for (int i = 0; i < MicrometerQueryMetricsRecorder.MAX_DB_TAG_VALUES; i++)
        MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL + p, "db" + i, "sql", "query");

    assertThat(MicrometerQueryMetricsRecorder.cachedTimerCount())
        .isGreaterThanOrEqualTo(MicrometerQueryMetricsRecorder.MAX_QUERY_TIMERS);

    // A name inside the budget, on a tuple that is new: the cache is full, so it collapses
    final Timer overflowed = MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL + "-new", "db0", "sql", "query");
    assertThat(overflowed.getId().getTag("db")).isEqualTo("other");

    // The collapsed tuple space is finite, so it is itself cacheable: a second overflowing tuple reuses it.
    assertThat(MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL + "-new", "db1", "sql", "query"))
        .isSameAs(overflowed);
  }

  @Test
  void aDatabaseNamePastTheBudgetCollapsesWithoutBeingCached() {
    MicrometerQueryMetricsRecorder.invalidateTimerCache();

    for (int i = 0; i < MicrometerQueryMetricsRecorder.MAX_DB_TAG_VALUES; i++)
      MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "db" + i, "sql", "query");
    final int cachedInsideTheBudget = MicrometerQueryMetricsRecorder.cachedTimerCount();

    final Timer first = MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "past-the-budget-1", "sql", "query");
    assertThat(first.getId().getTag("db")).isEqualTo("other");
    assertThat(MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "past-the-budget-2", "sql", "query")).isSameAs(first);

    // Only the one collapsed tuple was added, not one per name
    assertThat(MicrometerQueryMetricsRecorder.cachedTimerCount()).isEqualTo(cachedInsideTheBudget + 1);

    // A name admitted earlier is still its own series
    assertThat(MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "db0", "sql", "query").getId().getTag("db"))
        .isEqualTo("db0");
  }

  /**
   * The registry filter the server installs DENIES a meter whose db would be one name too many, and a denied meter records nothing.
   * The recorder has to collapse the names past the budget onto "other" before it gets there, or every sample of the 1,002nd
   * database and of every one after it is dropped: neither its own series nor the "other" one carries it (issue #15077).
   * <p>
   * The series the recorder chose are replayed on a registry of this test's own carrying that filter, rather than read back from
   * {@code Metrics.globalRegistry}: once any server has started in this fork the global registry carries the filter too, with the
   * names earlier tests used already counted and no way to forget them, so what it denies depends on the test order.
   */
  @Test
  void theQueriesOfDatabasesPastTheBudgetAreRecordedOnTheOverflowSeriesNotDropped() {
    final MeterRegistry registry = new SimpleMeterRegistry();
    registry.config().meterFilter(MeterFilter.maximumAllowableTags("arcadedb.query.duration", "db",
        MicrometerQueryMetricsRecorder.MAX_DB_TAG_VALUES + MicrometerQueryMetricsRecorder.RESERVED_DB_TAG_VALUES, MeterFilter.deny()));

    final int extra = 50;
    final int databases = MicrometerQueryMetricsRecorder.MAX_DB_TAG_VALUES + extra;
    for (int i = 0; i < databases; i++) {
      final Meter.Id id = MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "db" + i, "sql", "query").getId();
      assertThat(id.getTag("db")).isEqualTo(i < MicrometerQueryMetricsRecorder.MAX_DB_TAG_VALUES ? "db" + i : "other");
      Timer.builder(id.getName()).tags(id.getTags()).register(registry).record(1_000L, TimeUnit.NANOSECONDS);
    }

    long recorded = 0;
    for (final Timer timer : registry.find("arcadedb.query.duration").timers())
      recorded += timer.count();
    assertThat(recorded).as("every query is counted on some series").isEqualTo(databases);

    final Timer overflow = registry.find("arcadedb.query.duration").tag("db", "other").timer();
    assertThat(overflow).as("the names past the budget share the overflow series").isNotNull();
    assertThat(overflow.count()).isEqualTo(extra);

    // The names inside the budget keep their own series
    assertThat(registry.find("arcadedb.query.duration").tag("db", "db0").timer()).isNotNull();
  }
}
