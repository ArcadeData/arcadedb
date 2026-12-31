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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.Profiler;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.PageManager;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.monitor.QueryProfile;
import com.arcadedb.server.monitor.ServerQueryProfiler;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

class ServerQueryProfilerTest extends StaticBaseServerTest {
  private static final String CONSISTENCY_QUERY = "UNWIND $data AS row"
      + " MATCH (source:`Entity` {id: row.source_id})"
      + " MATCH (target:`Entity` {id: row.target_id})"
      + " MERGE (source)-[:`RELATES` {name: row.name}]->(target)";

  private ArcadeDBServer server;

  @BeforeEach
  public void beginTest() {
    super.beginTest();

    final ContextConfiguration config = new ContextConfiguration();
    config.setValue(GlobalConfiguration.SERVER_ROOT_PATH, "./target");
    config.setValue(GlobalConfiguration.SERVER_ROOT_PASSWORD, DEFAULT_PASSWORD_FOR_TESTS);
    config.setValue(GlobalConfiguration.SERVER_HTTP_IO_THREADS, 2);
    config.setValue(GlobalConfiguration.TYPE_DEFAULT_BUCKETS, 2);

    server = new ArcadeDBServer(config);
    server.start();
  }

  @AfterEach
  public void endTest() {
    if (server != null && server.isStarted())
      server.stop();

    // Clean profiler files
    FileUtils.deleteRecursively(new File("./target/profiler"));

    super.endTest();
  }

  @Test
  void startStopRecording() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    assertThat(profiler).isNotNull();
    assertThat(profiler.isRecording()).isFalse();

    profiler.start();
    assertThat(profiler.isRecording()).isTrue();

    final JSONObject results = profiler.stop();
    assertThat(profiler.isRecording()).isFalse();
    assertThat(results).isNotNull();
    assertThat(results.has("recording")).isTrue();
    assertThat(results.getBoolean("recording")).isFalse();
    assertThat(results.has("totalQueries")).isTrue();
    assertThat(results.has("summary")).isTrue();
    assertThat(results.has("queries")).isTrue();
  }

  @Test
  void reset() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();
    profiler.recordQuery("testdb", "sql", "SELECT 1", 1_000_000, null);
    profiler.reset();

    assertThat(profiler.isRecording()).isFalse();
    final JSONObject results = profiler.getResults();
    assertThat(results.getInt("totalQueries")).isEqualTo(0);
  }

  @Test
  void recordAndAggregate() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();

    // Record the same query multiple times with different execution times
    profiler.recordQuery("testdb", "sql", "SELECT FROM Person", 1_000_000, null);
    profiler.recordQuery("testdb", "sql", "SELECT FROM Person", 2_000_000, null);
    profiler.recordQuery("testdb", "sql", "SELECT FROM Person", 3_000_000, null);

    // Record a different query
    profiler.recordQuery("testdb", "sql", "SELECT FROM Order", 5_000_000, null);

    final JSONObject results = profiler.stop();
    assertThat(results.getInt("totalQueries")).isEqualTo(4);

    final JSONArray queries = results.getJSONArray("queries");
    assertThat(queries.length()).isEqualTo(2);

    // Queries should be sorted by total time descending
    // SELECT FROM Order: 5ms total vs SELECT FROM Person: 6ms total
    final JSONObject first = queries.getJSONObject(0);
    assertThat(first.getString("queryText")).isEqualTo("SELECT FROM Person");
    assertThat(first.getInt("executionCount")).isEqualTo(3);

    final JSONObject second = queries.getJSONObject(1);
    assertThat(second.getString("queryText")).isEqualTo("SELECT FROM Order");
    assertThat(second.getInt("executionCount")).isEqualTo(1);
  }

  @Test
  void snapshotsCapture() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();
    final JSONObject results = profiler.stop();

    final JSONObject summary = results.getJSONObject("summary");
    assertThat(summary.has("snapshotStart")).isTrue();
    assertThat(summary.has("snapshotStop")).isTrue();

    final JSONObject startSnapshot = summary.getJSONObject("snapshotStart");
    assertThat(startSnapshot.has("profiler")).isTrue();

    final JSONObject stopSnapshot = summary.getJSONObject("snapshotStop");
    assertThat(stopSnapshot.has("profiler")).isTrue();
  }

  @Test
  void persistenceAndList() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();
    profiler.recordQuery("testdb", "sql", "SELECT 1", 1_000_000, null);
    profiler.stop();

    final JSONArray savedRuns = profiler.listSavedRuns();
    assertThat(savedRuns.length()).isGreaterThanOrEqualTo(1);

    final JSONObject firstRun = savedRuns.getJSONObject(0);
    assertThat(firstRun.has("fileName")).isTrue();
    assertThat(firstRun.getString("fileName")).startsWith("profiler-run-");
    assertThat(firstRun.getString("fileName")).endsWith(".json");
  }

  @Test
  void runsStoppedWithinTheSameSecondAreAllSaved() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    // Back to back: the file name of a run has a resolution of one second
    final int[] recorded = { 3, 1, 2 };
    for (final int queries : recorded) {
      profiler.start();
      for (int i = 0; i < queries; i++)
        profiler.recordQuery("testdb", "sql", "SELECT " + queries + " /* " + i + " */", 1_000_000, null);
      profiler.stop();
    }

    final JSONArray savedRuns = profiler.listSavedRuns();
    assertThat(savedRuns.length()).as("one saved run per recording").isEqualTo(recorded.length);

    final List<Integer> totals = new ArrayList<>();
    for (int i = 0; i < savedRuns.length(); i++)
      totals.add(profiler.loadSavedRun(savedRuns.getJSONObject(i).getString("fileName")).getInt("totalQueries"));
    assertThat(totals).as("every run keeps its own queries, listed newest first").containsExactly(2, 1, 3);
  }

  @Test
  void loadSavedRun() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();
    profiler.recordQuery("testdb", "sql", "SELECT 1", 1_000_000, null);
    profiler.stop();

    final JSONArray savedRuns = profiler.listSavedRuns();
    assertThat(savedRuns.length()).isGreaterThanOrEqualTo(1);

    final String fileName = savedRuns.getJSONObject(0).getString("fileName");
    final JSONObject loaded = profiler.loadSavedRun(fileName);
    assertThat(loaded).isNotNull();
    assertThat(loaded.has("totalQueries")).isTrue();
    assertThat(loaded.getInt("totalQueries")).isEqualTo(1);
  }

  @Test
  void profilerWithRealQueries() {
    // Create a test database
    server.createDatabase("profiler-test-db", ComponentFile.MODE.READ_WRITE);
    final ServerDatabase db = server.getDatabaseForOperator("profiler-test-db");

    // Create schema
    db.command("sql", "CREATE VERTEX TYPE Person");
    db.command("sql", "CREATE PROPERTY Person.name STRING");

    // Start profiler
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();

    // Execute some queries — consume results to trigger recording via close()
    try (final ResultSet rs1 = db.command("sql", "INSERT INTO Person SET name = 'Alice'")) {
      while (rs1.hasNext())
        rs1.next();
    }
    try (final ResultSet rs2 = db.command("sql", "INSERT INTO Person SET name = 'Bob'")) {
      while (rs2.hasNext())
        rs2.next();
    }
    try (final ResultSet rs3 = db.query("sql", "SELECT FROM Person")) {
      while (rs3.hasNext())
        rs3.next();
    }

    final JSONObject results = profiler.stop();
    assertThat(results.getInt("totalQueries")).isGreaterThanOrEqualTo(3);

    final JSONArray queries = results.getJSONArray("queries");
    assertThat(queries.length()).isGreaterThanOrEqualTo(2);

    // Verify database stats in snapshots
    final JSONObject summary = results.getJSONObject("summary");
    if (summary.has("snapshotStart")) {
      final JSONObject startSnap = summary.getJSONObject("snapshotStart");
      if (startSnap.has("databases")) {
        final JSONObject dbStats = startSnap.getJSONObject("databases");
        assertThat(dbStats.has("profiler-test-db")).isTrue();
      }
    }

    // Clean up
    db.getEmbedded().drop();
    server.removeDatabase("profiler-test-db");
  }

  @Test
  void recordThreePhasesAndAggregate() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();

    // deser=1ms, engine=2ms, ser=0.5ms twice for same query text
    profiler.recordQuery("testdb", "sql", "SELECT FROM Person", 1_000_000L, 2_000_000L, 500_000L, null);
    profiler.recordQuery("testdb", "sql", "SELECT FROM Person", 1_000_000L, 4_000_000L, 500_000L, null);

    final JSONObject results = profiler.stop();
    assertThat(results.getInt("totalQueries")).isEqualTo(2);

    final JSONObject q = results.getJSONArray("queries").getJSONObject(0);
    assertThat(q.getString("queryText")).isEqualTo("SELECT FROM Person");

    // Total time is (deser+engine+ser) per execution, summed
    assertThat(q.getDouble("totalTimeMs")).isEqualTo(9.0);

    // Phase aggregates
    assertThat(q.getDouble("deserializationTotalTimeMs")).isEqualTo(2.0);
    assertThat(q.getDouble("engineTotalTimeMs")).isEqualTo(6.0);
    assertThat(q.getDouble("serializationTotalTimeMs")).isEqualTo(1.0);
    assertThat(q.getDouble("engineAvgTimeMs")).isEqualTo(3.0);
  }

  @Test
  void legacyRecordQueryStoresInEnginePhase() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();

    // Legacy 5-argument overload: time is treated as engine nanos, deser/ser stay zero.
    profiler.recordQuery("testdb", "sql", "SELECT 1", 3_000_000L, null);

    final JSONObject results = profiler.stop();
    final JSONObject q = results.getJSONArray("queries").getJSONObject(0);
    assertThat(q.getDouble("totalTimeMs")).isEqualTo(3.0);
    assertThat(q.getDouble("engineTotalTimeMs")).isEqualTo(3.0);
    assertThat(q.getDouble("deserializationTotalTimeMs")).isEqualTo(0.0);
    assertThat(q.getDouble("serializationTotalTimeMs")).isEqualTo(0.0);
  }

  @Test
  void threadLocalQueryProfileCapturesEngineFromProfilingResultSet() {
    server.createDatabase("profiler-thread-db", ComponentFile.MODE.READ_WRITE);
    final ServerDatabase db = server.getDatabaseForOperator("profiler-thread-db");
    db.command("sql", "CREATE VERTEX TYPE Person");

    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();

    // Push a per-request profile on the thread. ProfilingResultSet must not auto-record
    // (the handler owns the record) but it must still populate profile.engineNanos.
    final QueryProfile profile = new QueryProfile();
    QueryProfile.pushCurrent(profile);
    // Use values large enough to survive 2-decimal-place rounding in the results JSON.
    profile.addDeserializationNanos(1_500_000L); // 1.5 ms
    try (final ResultSet rs = db.command("sql", "INSERT INTO Person SET name = 'ThreadLocal'")) {
      while (rs.hasNext())
        rs.next();
    } finally {
      profile.addSerializationNanos(800_000L); // 0.8 ms
      QueryProfile.popCurrent();
    }

    assertThat(profile.getEngineNanos()).isPositive();
    assertThat(profile.getDeserializationNanos()).isEqualTo(1_500_000L);
    assertThat(profile.getSerializationNanos()).isEqualTo(800_000L);

    // ProfilingResultSet deferred recording to the caller, so the profiler must still be empty.
    // The caller then records the full 3-phase entry.
    profiler.recordQuery(db.getName(), "sql", "INSERT INTO Person SET name = 'ThreadLocal'", profile, null);

    final JSONObject results = profiler.stop();
    assertThat(results.getInt("totalQueries")).isEqualTo(1);
    final JSONObject q = results.getJSONArray("queries").getJSONObject(0);
    // Phase aggregates are rounded to two decimals so fast queries can surface as 0.0 in ms
    // while being strictly positive in nanoseconds. The Java-side asserts above cover the nanos.
    assertThat(q.has("deserializationTotalTimeMs")).isTrue();
    assertThat(q.has("engineTotalTimeMs")).isTrue();
    assertThat(q.has("serializationTotalTimeMs")).isTrue();
    assertThat(q.getDouble("deserializationTotalTimeMs")).isGreaterThanOrEqualTo(0.0);
    assertThat(q.getDouble("engineTotalTimeMs")).isGreaterThanOrEqualTo(0.0);
    assertThat(q.getDouble("serializationTotalTimeMs")).isGreaterThanOrEqualTo(0.0);

    db.getEmbedded().drop();
    server.removeDatabase("profiler-thread-db");
  }

  @Test
  void normalizeQuery() {
    assertThat(ServerQueryProfiler.normalizeQuery("SELECT  FROM   Person")).isEqualTo("SELECT FROM Person");
    assertThat(ServerQueryProfiler.normalizeQuery("  SELECT FROM Person  ")).isEqualTo("SELECT FROM Person");
    assertThat(ServerQueryProfiler.normalizeQuery("SELECT\nFROM\tPerson")).isEqualTo("SELECT FROM Person");
  }

  @Test
  void doubleStartIsIdempotent() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();
    assertThat(profiler.isRecording()).isTrue();

    // Second start should be a no-op
    profiler.start();
    assertThat(profiler.isRecording()).isTrue();

    profiler.stop();
    assertThat(profiler.isRecording()).isFalse();
  }

  @Test
  void stopWhenNotRecordingReturnsLastResults() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();
    profiler.recordQuery("testdb", "sql", "SELECT 1", 1_000_000, null);
    final JSONObject firstStop = profiler.stop();

    // Second stop should return cached results
    final JSONObject secondStop = profiler.stop();
    assertThat(secondStop).isNotNull();
    assertThat(secondStop.getInt("totalQueries")).isEqualTo(firstStop.getInt("totalQueries"));
  }

  @Test
  void autoStopTimeout() throws Exception {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start(2); // 2-second timeout
    assertThat(profiler.isRecording()).isTrue();

    profiler.recordQuery("testdb", "sql", "SELECT 1", 500_000, null);

    // Wait for auto-stop (2s + margin)
    Thread.sleep(3000);

    assertThat(profiler.isRecording()).isFalse();
    final JSONObject results = profiler.getResults();
    assertThat(results).isNotNull();
    assertThat(results.getInt("totalQueries")).isEqualTo(1);
    assertThat(results.getInt("timeoutSeconds")).isEqualTo(2);
  }

  @Test
  void startWithCustomTimeout() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start(120);
    assertThat(profiler.isRecording()).isTrue();

    final JSONObject results = profiler.stop();
    assertThat(results.getInt("timeoutSeconds")).isEqualTo(120);
  }

  @Test
  void profiledDatabasesIsEmptyWhenNoQueries() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();
    final JSONObject results = profiler.stop();

    assertThat(results.has("profiledDatabases")).isTrue();
    assertThat(results.getJSONArray("profiledDatabases").length()).isEqualTo(0);
  }

  @Test
  void profiledDatabasesListsAllRecordedDatabases() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();

    profiler.recordQuery("dbA", "sql", "SELECT 1", 1_000_000, null);
    profiler.recordQuery("dbA", "sql", "SELECT 2", 1_000_000, null);
    profiler.recordQuery("dbB", "sql", "SELECT 3", 1_000_000, null);
    profiler.recordQuery("dbC", "cypher", "RETURN 1", 1_000_000, null);

    final JSONObject results = profiler.stop();
    final JSONArray profiledDbs = results.getJSONArray("profiledDatabases");
    assertThat(profiledDbs.length()).isEqualTo(3);

    final Set<String> names = new HashSet<>();
    for (int i = 0; i < profiledDbs.length(); i++)
      names.add(profiledDbs.getString(i));
    assertThat(names).containsExactlyInAnyOrder("dbA", "dbB", "dbC");
  }

  @Test
  void concurrentRecordingCountsExactly() throws Exception {
    // recordQuery() is an unsynchronized hot path called from many Undertow workers. The total
    // count must be exact under concurrency: a plain int++ loses updates. The number of records
    // exceeds MAX_ENTRIES (10_000) so the ring buffer wraps, but the grand total must still be exact.
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();

    final int threads = 8;
    final int perThread = 2_000;
    final ExecutorService pool = Executors.newFixedThreadPool(threads);
    final CountDownLatch startGate = new CountDownLatch(1);
    final CountDownLatch doneGate = new CountDownLatch(threads);

    for (int t = 0; t < threads; t++) {
      pool.submit(() -> {
        try {
          startGate.await();
          for (int i = 0; i < perThread; i++)
            profiler.recordQuery("testdb", "sql", "SELECT FROM Person", 1_000_000L, null);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        } finally {
          doneGate.countDown();
        }
      });
    }

    startGate.countDown();
    assertThat(doneGate.await(60, TimeUnit.SECONDS)).isTrue();
    pool.shutdownNow();

    final JSONObject results = profiler.stop();
    assertThat(results.getInt("totalQueries")).isEqualTo(threads * perThread);
  }

  @Test
  void ringBufferIndexDoesNotOverflow() throws Exception {
    // The ring-buffer slot is writeIndex % MAX_ENTRIES. Once the counter overflows Integer.MAX_VALUE
    // a signed int modulo goes negative, producing a negative array index and an
    // ArrayIndexOutOfBoundsException that kills recording. Seed the counter near the overflow point
    // and assert recording keeps working. Reflection is type-agnostic so this test both reproduces
    // the bug (AtomicInteger) and validates the fix (overflow-safe counter).
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();

    final Field writeIndexField = ServerQueryProfiler.class.getDeclaredField("writeIndex");
    writeIndexField.setAccessible(true);
    final Object writeIndex = writeIndexField.get(profiler);
    // Seed each counter type at its own overflow boundary: a long wraps at Long.MAX_VALUE, while the
    // pre-fix int counter wrapped at Integer.MAX_VALUE. Either way the next getAndIncrement produces a
    // negative sequence value and, without an overflow-safe modulo, a negative array index.
    if (writeIndex instanceof AtomicLong al)
      al.set(Long.MAX_VALUE);
    else if (writeIndex instanceof AtomicInteger ai)
      ai.set(Integer.MAX_VALUE);
    else
      throw new IllegalStateException("Unexpected writeIndex type: " + writeIndex.getClass());

    assertThatCode(() -> {
      // The first record uses index MAX_VALUE % MAX_ENTRIES (still positive); the next records
      // cross the overflow boundary and previously produced negative indices.
      for (int i = 0; i < 10; i++)
        profiler.recordQuery("testdb", "sql", "SELECT FROM Person", 1_000_000L, null);
    }).doesNotThrowAnyException();

    assertThat(profiler.stop()).isNotNull();
  }

  @Test
  void pageManagerStatsAreNotMultipliedByDatabaseCount() {
    // PageManager is a JVM-wide singleton, so its counters must appear once in the
    // aggregate profiler JSON regardless of how many databases are registered. Previously
    // they were summed inside the per-DB loop, multiplying cache hits / pages read by N.
    server.createDatabase("profiler-pm-db1", ComponentFile.MODE.READ_WRITE);
    server.createDatabase("profiler-pm-db2", ComponentFile.MODE.READ_WRITE);
    try {
      final JSONObject snapshot = Profiler.INSTANCE.toJSON();
      final long maxRam = snapshot.getJSONObject("cacheMax").getLong("space");
      // The singleton PageManager has one maxRAM value. With 2 DBs registered, the buggy
      // code would have reported 2*maxRAM. The fix reads PageManager.INSTANCE.getStats()
      // once and exposes the singleton value as-is, so this must equal the configured cap.
      final long configuredMaxRam = PageManager.INSTANCE.getStats().maxRAM;
      assertThat(maxRam).isEqualTo(configuredMaxRam);
    } finally {
      server.getDatabaseForOperator("profiler-pm-db1").getEmbedded().drop();
      server.getDatabaseForOperator("profiler-pm-db2").getEmbedded().drop();
      server.removeDatabase("profiler-pm-db1");
      server.removeDatabase("profiler-pm-db2");
    }
  }

  /**
   * Issue #7291: the query total reported by the profiler must cover the whole engine execution, so it can never
   * come out below the timings of the steps that ran inside it.
   * <p>
   * The wrapper that records the entry used to start its clock in its own constructor, which runs only after the
   * engine call has returned. Everything a non-streaming plan does had already happened by then - and while the
   * profiler is recording, an OpenCypher statement is always non-streaming, because the recorder asks for per-step
   * timings and that routes the statement through the plan's profiling path, which drains it eagerly. The recorded
   * total was therefore the cost of walking an already-materialized iterator: microseconds, next to step rows
   * reporting seconds.
   * <p>
   * The assertions are relational rather than wall-clock bounds: the defect is an inconsistency between two numbers
   * measured in the same run, so a GC pause moves both and cannot make this flake.
   */
  @Test
  void queryTotalCoversTheStepsItContains() {
    server.createDatabase("profiler-consistency-db", ComponentFile.MODE.READ_WRITE);
    final ServerDatabase db = server.getDatabaseForOperator("profiler-consistency-db");
    try {
      db.command("sql", "CREATE VERTEX TYPE Entity");
      db.command("sql", "CREATE PROPERTY Entity.id STRING");
      db.command("sql", "CREATE INDEX ON Entity (id) UNIQUE");
      db.command("sql", "CREATE EDGE TYPE RELATES");
      for (int i = 0; i < 20; i++)
        db.command("sql", "INSERT INTO Entity SET id = '" + i + "'");

      final List<Map<String, Object>> rows = new ArrayList<>();
      for (int i = 0; i < 15; i++)
        rows.add(Map.of("source_id", String.valueOf(i), "target_id", String.valueOf(i + 1), "name", "r" + i));
      final Map<String, Object> params = Map.of("data", rows);

      final ServerQueryProfiler profiler = server.getQueryProfiler();
      profiler.start();
      try {
        for (int run = 0; run < 3; run++)
          try (final ResultSet rs = db.command("cypher", CONSISTENCY_QUERY, params)) {
            while (rs.hasNext())
              rs.next();
          }
      } finally {
        if (profiler.isRecording())
          profiler.stop();
      }

      final JSONObject query = findQuery(profiler.getResults(), CONSISTENCY_QUERY);
      assertThat(query).as("the profiled Cypher statement must be in the results").isNotNull();
      assertThat(query.getInt("executionCount")).isEqualTo(3);

      final JSONArray steps = query.getJSONArray("steps");
      assertThat(steps.length()).as("the plan of a profiled Cypher statement must carry its steps").isGreaterThan(0);

      double stepsTotalMs = 0;
      double slowestStepMs = 0;
      for (int i = 0; i < steps.length(); i++) {
        final JSONObject step = steps.getJSONObject(i);

        // A never-timed step reports the -1 "not calculated" sentinel; the aggregation must not sum it as a duration.
        assertThat(step.getDouble("totalCostMs")).as("step %s total", step.getString("name")).isGreaterThanOrEqualTo(0);
        assertThat(step.getDouble("minCostMs")).as("step %s min", step.getString("name")).isGreaterThanOrEqualTo(0);

        // An anonymous step class has an empty simple name, which used to surface as a nameless row.
        assertThat(step.getString("name")).as("every step row must be named").isNotBlank();

        stepsTotalMs += step.getDouble("totalCostMs");
        slowestStepMs = Math.max(slowestStepMs, step.getDouble("maxCostMs"));
      }

      assertThat(stepsTotalMs).as("the profiled run must have timed at least one step").isGreaterThan(0);

      // The reported inconsistency, expressed exactly: the engine total is the wall time of the executions the steps
      // ran inside, so it cannot be smaller than what those steps spent.
      assertThat(query.getDouble("engineTotalTimeMs")).as("engine total vs. summed step cost").isGreaterThanOrEqualTo(stepsTotalMs);
      assertThat(query.getDouble("totalTimeMs")).as("query total vs. summed step cost").isGreaterThanOrEqualTo(stepsTotalMs);
      assertThat(query.getDouble("maxTimeMs")).as("slowest execution vs. slowest step").isGreaterThanOrEqualTo(slowestStepMs);
    } finally {
      db.getEmbedded().drop();
      server.removeDatabase("profiler-consistency-db");
    }
  }

  /**
   * Issue #7291: a step the engine never timed reports cost -1 ("not calculated"). Summing that sentinel as a
   * duration produced negative step costs, so it is excluded from the statistics while still being counted as an
   * occurrence. A step whose class is anonymous has an empty simple name and must not surface as a nameless row.
   */
  @Test
  void untimedAndUnnamedStepsAreReportedHonestly() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();

    final JSONObject plan = new JSONObject();
    plan.put("steps", new JSONArray()
        .put(new JSONObject().put("name", "TimedStep").put("cost", 4_000_000L))
        .put(new JSONObject().put("name", "UntimedStep").put("cost", -1L))
        .put(new JSONObject().put("name", "NoCostStep"))
        .put(new JSONObject().put("name", "").put("cost", -1L)));

    profiler.recordQuery("testdb", "sql", "SELECT FROM Person", 10_000_000L, plan);

    final JSONArray steps = findQuery(profiler.stop(), "SELECT FROM Person").getJSONArray("steps");

    final JSONObject timed = findStep(steps, "TimedStep");
    assertThat(timed.getInt("executionCount")).isEqualTo(1);
    assertThat(timed.getInt("measuredCount")).isEqualTo(1);
    assertThat(timed.getDouble("totalCostMs")).isEqualTo(4.0);

    final JSONObject untimed = findStep(steps, "UntimedStep");
    assertThat(untimed.getInt("executionCount")).isEqualTo(1);
    assertThat(untimed.getInt("measuredCount")).isEqualTo(0);
    assertThat(untimed.getDouble("totalCostMs")).isEqualTo(0.0);
    assertThat(untimed.getDouble("minCostMs")).isEqualTo(0.0);
    assertThat(untimed.getDouble("p99CostMs")).isEqualTo(0.0);

    // A plan that omits the field entirely is untimed too, not a step that measurably took no time at all.
    final JSONObject noCost = findStep(steps, "NoCostStep");
    assertThat(noCost.getInt("measuredCount")).isEqualTo(0);
    assertThat(noCost.getDouble("totalCostMs")).isEqualTo(0.0);

    assertThat(findStep(steps, "unknown")).as("a blank step name must be labelled, not left empty").isNotNull();
  }

  /**
   * Issue #7332: a run saved by a build older than #7291 carries no {@code measuredCount}, so every step in it read
   * as fully timed and the negative costs that build produced rendered as written. A saved run is exactly what
   * somebody compares a later one against, so it says what it is on load instead.
   */
  @Test
  void aRunSavedBeforeMeasuredCountIsMarkedAndItsNegativeCostsAreNeutralised() throws Exception {
    final ServerQueryProfiler profiler = server.getQueryProfiler();

    final File dir = new File("./target/profiler");
    dir.mkdirs();
    final String fileName = "profiler-run-19700101-000000.json";
    Files.writeString(new File(dir, fileName).toPath(), new JSONObject()
        .put("totalQueries", 1)
        .put("queries", new JSONArray().put(new JSONObject()
            .put("queryText", "SELECT FROM Person")
            .put("steps", new JSONArray()
                .put(legacyStep("PlausibleStep", 2, 4.0))
                .put(legacyStep("SentinelSummedStep", 2, -0.000001)))))
        .toString(), StandardCharsets.UTF_8);

    final JSONObject loaded = profiler.loadSavedRun(fileName);

    assertThat(loaded.getBoolean("stepTimingComplete"))
        .as("nothing in the file says which occurrences were timed, and inventing a coverage would be worse")
        .isFalse();

    final JSONArray steps = loaded.getJSONArray("queries").getJSONObject(0).getJSONArray("steps");

    final JSONObject sentinel = findStep(steps, "SentinelSummedStep");
    assertThat(sentinel.getInt("measuredCount"))
        .as("a negative cost can only be the -1 'not calculated' sentinel summed as a duration, so it is untimed")
        .isZero();
    assertThat(sentinel.getDouble("totalCostMs")).isZero();
    assertThat(sentinel.getDouble("minCostMs")).isZero();
    assertThat(sentinel.getDouble("p99CostMs")).isZero();

    final JSONObject plausible = findStep(steps, "PlausibleStep");
    assertThat(plausible.has("measuredCount"))
        .as("a positive total may still be partly measured, and nothing in the file can tell - so it is left alone "
            + "and the recording-level flag is what says so")
        .isFalse();
    assertThat(plausible.getDouble("totalCostMs")).isEqualTo(4.0);
  }

  /** A run this build saves says its step coverage is complete, and re-loading it changes nothing. */
  @Test
  void aRunSavedByThisBuildIsCompleteAndSurvivesARoundTrip() {
    final ServerQueryProfiler profiler = server.getQueryProfiler();
    profiler.start();
    profiler.recordQuery("testdb", "sql", "SELECT 1", 1_000_000,
        new JSONObject().put("steps", new JSONArray().put(new JSONObject().put("name", "S").put("cost", -1L))));

    assertThat(profiler.stop().getBoolean("stepTimingComplete")).isTrue();

    final String fileName = profiler.listSavedRuns().getJSONObject(0).getString("fileName");
    final JSONObject loaded = profiler.loadSavedRun(fileName);

    assertThat(loaded.getBoolean("stepTimingComplete")).isTrue();
    assertThat(findStep(findQuery(loaded, "SELECT 1").getJSONArray("steps"), "S").getInt("measuredCount")).isZero();
  }

  /** One step of a recording written before {@code measuredCount} existed. */
  private static JSONObject legacyStep(final String name, final int executionCount, final double costMs) {
    return new JSONObject().put("name", name).put("executionCount", executionCount)
        .put("totalCostMs", costMs).put("minCostMs", costMs).put("avgCostMs", costMs)
        .put("maxCostMs", costMs).put("p99CostMs", costMs);
  }

  /**
   * Issue #7329: a container step's cost used to be the sum of its children's, emitted as the container's own
   * {@code cost} in the very node that also carries each child with its own {@code cost}. The recorder records the
   * container and then recurses, so the same nanoseconds landed in the table twice and a plain type scan was
   * counted twice over - which is what made the Studio caption ("contained in the Engine total") false.
   * <p>
   * A container has no self time, so it is now recorded as an occurrence with nothing measured, and the roll-up it
   * used to claim travels separately as {@code totalCost}, which this table deliberately does not read.
   */
  @Test
  void aContainerStepDoesNotDoubleCountItsChildrensTime() {
    server.createDatabase("profiler-container-db", ComponentFile.MODE.READ_WRITE);
    final ServerDatabase db = server.getDatabaseForOperator("profiler-container-db");
    try {
      db.command("sql", "CREATE DOCUMENT TYPE Item");
      db.transaction(() -> {
        for (int i = 0; i < 200; i++)
          db.command("sql", "INSERT INTO Item SET idx = " + i);
      });

      final ServerQueryProfiler profiler = server.getQueryProfiler();
      profiler.start();
      try (final ResultSet rs = db.query("sql", "SELECT FROM Item", Map.of())) {
        while (rs.hasNext())
          rs.next();
      }

      final JSONObject query = findQuery(profiler.stop(), "SELECT FROM Item");
      assertThat(query).as("the profiled scan must have been recorded").isNotNull();
      final JSONArray steps = query.getJSONArray("steps");

      final JSONObject container = findStep(steps, "FetchFromTypeExecutionStep");
      assertThat(container).as("the type scan container step must be in the aggregated table").isNotNull();
      assertThat(container.getInt("executionCount")).as("the container is still an occurrence").isEqualTo(1);
      assertThat(container.getInt("measuredCount")).as("but it times nothing of its own").isZero();
      assertThat(container.getDouble("totalCostMs")).isZero();

      final JSONObject buckets = findStep(steps, "FetchFromClusterExecutionStep");
      assertThat(buckets).as("the bucket steps are the ones that carry the scan's time").isNotNull();
      assertThat(buckets.getInt("measuredCount")).isPositive();

      // The invariant the Studio caption states: the rows add up to at most the Engine total, never more. Before the
      // fix the container claimed its children's time as well as the children, so the table came out roughly twice
      // the scan's real cost and could exceed the total it is supposed to be contained in.
      double stepsTotalMs = 0;
      for (int i = 0; i < steps.length(); i++)
        stepsTotalMs += steps.getJSONObject(i).getDouble("totalCostMs");

      assertThat(stepsTotalMs).isGreaterThan(0d);
      assertThat(query.getDouble("engineTotalTimeMs"))
          .as("the summed step costs must be contained in the Engine total")
          .isGreaterThanOrEqualTo(stepsTotalMs);
    } finally {
      db.getEmbedded().drop();
      server.removeDatabase("profiler-container-db");
    }
  }

  /**
   * Issue #7330: while the profiler is recording, an OpenCypher statement used to be rerouted onto
   * {@code CypherExecutionPlan.profile()}, which drains the whole plan into heap before returning. The reported
   * cost then described a materialising execution the statement never performs otherwise, and every Cypher read on
   * the server was materialised for the length of the recording window.
   * <p>
   * Probed by consuming exactly one row of many: a streaming run has produced one row at that point, a drained one
   * had already produced them all before {@code query()} returned.
   */
  @Test
  void recordingDoesNotTurnACypherReadIntoAnEagerDrain() {
    server.createDatabase("profiler-cypher-streaming-db", ComponentFile.MODE.READ_WRITE);
    final ServerDatabase db = server.getDatabaseForOperator("profiler-cypher-streaming-db");
    try {
      db.command("sql", "CREATE VERTEX TYPE Item");
      db.transaction(() -> {
        for (int i = 0; i < 100; i++)
          db.command("sql", "INSERT INTO Item SET idx = " + i);
      });

      final ServerQueryProfiler profiler = server.getQueryProfiler();
      profiler.start();
      try (final ResultSet rs = db.query("opencypher", "MATCH (i:Item) RETURN i.idx AS idx", Map.of())) {
        assertThat(rs.hasNext()).isTrue();
        rs.next();

        assertThat(rs.getExecutionPlan()).isPresent();
        assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2))
            .as("the profiled statement must describe the streaming run the caller drove, not a full drain")
            .contains("Rows Returned: 1");
      } finally {
        profiler.stop();
      }
    } finally {
      db.getEmbedded().drop();
      server.removeDatabase("profiler-cypher-streaming-db");
    }
  }

  private static JSONObject findQuery(final JSONObject results, final String queryText) {
    final JSONArray queries = results.getJSONArray("queries");
    for (int i = 0; i < queries.length(); i++) {
      final JSONObject query = queries.getJSONObject(i);
      if (ServerQueryProfiler.normalizeQuery(queryText).equals(ServerQueryProfiler.normalizeQuery(query.getString("queryText"))))
        return query;
    }
    return null;
  }

  private static JSONObject findStep(final JSONArray steps, final String name) {
    for (int i = 0; i < steps.length(); i++)
      if (name.equals(steps.getJSONObject(i).getString("name")))
        return steps.getJSONObject(i);
    return null;
  }
}
