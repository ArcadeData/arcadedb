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

import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.server.FakeArcadeDBServer;
import com.arcadedb.server.ServerDatabase;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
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

  /**
   * Issue #15083: the timers of a dropped database leave the cache and the registries, and nobody else's do.
   */
  @Test
  void aDroppedDatabaseTakesItsTimersWithIt() {
    MicrometerQueryMetricsRecorder.invalidateTimerCache();
    MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "dropped15083", "sql", "query");
    MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "dropped15083", "sql", "command");
    final Timer kept = MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "kept15083", "sql", "query");
    assertThat(queryTimersOf("dropped15083")).hasSize(2);

    DroppedDatabaseMetrics.remove("dropped15083");

    assertThat(queryTimersOf("dropped15083")).as("the series of the dropped database are out of the registry").isEmpty();
    assertThat(MicrometerQueryMetricsRecorder.cachedTimerCount()).as("and out of the cache").isEqualTo(1);
    assertThat(queryTimersOf("kept15083")).containsExactly(kept);
    assertThat(MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "kept15083", "sql", "query")).isSameAs(kept);
  }

  /**
   * The values of the tag that name no database are not removed by a drop, and it is one rule for the three caches: the
   * recorder skipped "other" only, the HTTP timers "other", "unknown" and "none".
   */
  @Test
  void aReservedTagValueIsNotTheNameOfADroppedDatabase() {
    MicrometerQueryMetricsRecorder.invalidateTimerCache();
    for (final String reserved : new String[] { "other", "unknown", "none" }) {
      assertThat(DroppedDatabaseMetrics.isReservedDbTag(reserved)).isTrue();
      final Timer timer = MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, reserved, "sql", "query");

      DroppedDatabaseMetrics.remove(reserved);

      assertThat(queryTimersOf(reserved)).as("db=%s", reserved).containsExactly(timer);
      assertThat(MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, reserved, "sql", "query")).isSameAs(timer);
    }
    assertThat(MicrometerQueryMetricsRecorder.cachedTimerCount()).isEqualTo(3);

    // No name at all is refused the same way, not a NullPointerException in the middle of a drop
    assertThat(DroppedDatabaseMetrics.isReservedDbTag(null)).isTrue();
    DroppedDatabaseMetrics.remove(null);
    assertThat(DroppedDatabaseMetrics.isReservedDbTag("graph")).isFalse();
  }

  /**
   * The engine records a query in a finally, so one in flight while its database is dropped records after the removal. That
   * sample must not register the series again: nothing would remove it a second time.
   */
  @Test
  void aSampleThatArrivesAfterTheDropDoesNotRegisterTheSeriesAgain() {
    MicrometerQueryMetricsRecorder.invalidateTimerCache();
    MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "late15083", "sql", "query");
    DroppedDatabaseMetrics.remove("late15083");

    final Timer late = MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "late15083", "sql", "query");

    assertThat(late.getId().getTag("db")).as("the late sample is counted, under the overflow value").isEqualTo("other");
    assertThat(queryTimersOf("late15083")).isEmpty();
    // through the recorder too, which is the path the engine takes
    new MicrometerQueryMetricsRecorder().record(OVERFLOW_PROTOCOL, "late15083", "sql", "command", 1_000L);
    assertThat(queryTimersOf("late15083")).isEmpty();
  }

  /**
   * A database created again under a dropped name is a database: the server says so, and its timers register again.
   */
  @Test
  void aDatabaseCreatedAgainUnderADroppedNameRecordsAgain(@TempDir final Path root) {
    MicrometerQueryMetricsRecorder.invalidateTimerCache();
    MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "again15083", "sql", "query");
    DroppedDatabaseMetrics.remove("again15083");

    final DatabaseInternal created = (DatabaseInternal) new DatabaseFactory(root.resolve("again15083").toString()).create();
    try {
      final FakeArcadeDBServer withoutIt = FakeArcadeDBServer.create();
      assertThat(MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "again15083", "sql", "query", withoutIt).getId()
          .getTag("db")).as("still dropped for a server that does not have it").isEqualTo("other");

      final FakeArcadeDBServer withIt = FakeArcadeDBServer.create().database("again15083", new ServerDatabase(null, created));
      final Timer again = MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "again15083", "sql", "query", withIt);
      assertThat(again.getId().getTag("db")).isEqualTo("again15083");
      assertThat(again.count()).as("from zero").isZero();

      // and the name is forgotten: another tuple of it needs no server to be believed
      assertThat(MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "again15083", "sql", "command").getId()
          .getTag("db")).isEqualTo("again15083");
    } finally {
      created.drop();
    }
  }

  /**
   * The caches are one for the JVM, and so is the recorder the engine publishes through: with several servers in it, a dropped
   * name is a database again when ANY server that still runs has it. The reference these caches kept was to the last server
   * started, so once that one stopped beside a sibling, a database created again on the sibling stayed under the overflow value.
   */
  @Test
  void aDatabaseCreatedAgainOnASiblingOfAStoppedServerRecordsAgain(@TempDir final Path root) {
    MicrometerQueryMetricsRecorder.invalidateTimerCache();
    MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "sibling15083", "sql", "query");
    DroppedDatabaseMetrics.remove("sibling15083");

    final DatabaseInternal created = (DatabaseInternal) new DatabaseFactory(root.resolve("sibling15083").toString()).create();
    // the sibling has the database created again; the server started last does not, and stops
    final FakeArcadeDBServer sibling = FakeArcadeDBServer.create().database("sibling15083", new ServerDatabase(null, created));
    final FakeArcadeDBServer startedLast = FakeArcadeDBServer.create();
    try {
      DroppedDatabaseMetrics.serverStarted(sibling);
      DroppedDatabaseMetrics.serverStarted(startedLast);
      DroppedDatabaseMetrics.serverStopped(startedLast);

      final MicrometerQueryMetricsRecorder recorder = new MicrometerQueryMetricsRecorder();
      recorder.record(OVERFLOW_PROTOCOL, "sibling15083", "sql", "query", 1_000L);
      assertThat(queryTimersOf("sibling15083")).as("the sibling that runs says the name is a database again").hasSize(1);

      // a server that stopped is not asked any more: a name only it had stays dropped
      DroppedDatabaseMetrics.remove("sibling15083");
      DroppedDatabaseMetrics.serverStopped(sibling);
      recorder.record(OVERFLOW_PROTOCOL, "sibling15083", "sql", "query", 1_000L);
      assertThat(queryTimersOf("sibling15083")).isEmpty();
    } finally {
      DroppedDatabaseMetrics.serverStopped(sibling);
      DroppedDatabaseMetrics.serverStopped(startedLast);
      created.drop();
    }
  }

  /**
   * The dropped names are remembered up to a ceiling and start over there: a server that drops databases for the life of its
   * JVM keeps a bounded set, not every name it ever dropped.
   */
  @Test
  void theDroppedNamesRememberedAreBounded() {
    MicrometerQueryMetricsRecorder.invalidateTimerCache();
    for (int i = 0; i < DroppedDatabaseMetrics.MAX_DROPPED_NAMES + 10; i++)
      DroppedDatabaseMetrics.remove("bounded15083-" + i);

    assertThat(DroppedDatabaseMetrics.droppedNameCount()).isEqualTo(10);
    assertThat(DroppedDatabaseMetrics.isDropped("bounded15083-" + (DroppedDatabaseMetrics.MAX_DROPPED_NAMES + 9), null)).isTrue();
    assertThat(DroppedDatabaseMetrics.isDropped("never-dropped15083", null)).isFalse();
    assertThat(DroppedDatabaseMetrics.isDropped(null, null)).isFalse();
  }

  private static Collection<Timer> queryTimersOf(final String database) {
    return Metrics.globalRegistry.find("arcadedb.query.duration").tag("protocol", OVERFLOW_PROTOCOL).tag("db", database).timers();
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
   * {@code Metrics.globalRegistry}, which carries the filter only once a server has started in this fork: what it denies would
   * depend on the test order.
   */
  @Test
  void theQueriesOfDatabasesPastTheBudgetAreRecordedOnTheOverflowSeriesNotDropped() {
    final MeterRegistry registry = new SimpleMeterRegistry();
    registry.config().meterFilter(MicrometerQueryMetricsRecorder.databaseTagFilter());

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

  /**
   * The budget bounds the databases that have series, not the ones the server ever had: a server that creates and drops databases
   * used the thousand names up, and from then on every new database was reported as "other" only, with a handful of databases
   * left, until the JVM restarted (issue #15077).
   */
  @Test
  void aDroppedDatabaseGivesItsPlaceInTheBudgetToTheNextOne() {
    final MeterRegistry registry = new SimpleMeterRegistry();
    registry.config().meterFilter(MicrometerQueryMetricsRecorder.databaseTagFilter());

    for (int i = 0; i < MicrometerQueryMetricsRecorder.MAX_DB_TAG_VALUES; i++)
      MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "db" + i, "sql", "query");
    assertThat(MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "created-later", "sql", "command").getId().getTag("db"))
        .isEqualTo("other");

    // Create, query and drop many more databases than the budget has names: each one is its own series while it lives
    DroppedDatabaseMetrics.remove("db0");
    for (int i = 0; i < MicrometerQueryMetricsRecorder.MAX_DB_TAG_VALUES + 50; i++) {
      final String name = "tenant" + i;
      final Meter.Id id = MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, name, "sql", "query").getId();
      assertThat(id.getTag("db")).isEqualTo(name);
      // and the registry-side filter agrees with the recorder: the series it chose is registered, not denied
      Timer.builder(id.getName()).tags(id.getTags()).register(registry);
      assertThat(registry.find("arcadedb.query.duration").tag("db", name).timer()).isNotNull();
      DroppedDatabaseMetrics.remove(name);
    }

    // The budget is full again once the freed slot is taken
    assertThat(MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "taker", "sql", "query").getId().getTag("db"))
        .isEqualTo("taker");
    assertThat(MicrometerQueryMetricsRecorder.queryTimer(OVERFLOW_PROTOCOL, "one-too-many", "sql", "query").getId().getTag("db"))
        .isEqualTo("other");
  }
}
