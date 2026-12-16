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

import com.arcadedb.Profiler;
import com.arcadedb.log.LogManager;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.utility.DateUtils;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.logging.Level;
import java.util.regex.Pattern;

public class ServerQueryProfiler {
  private static final int     DEFAULT_TIMEOUT_SECONDS = 60;
  private static final int     MAX_ENTRIES             = 10_000;
  private static final int     MAX_PROFILER_FILES      = 50;
  private static final Pattern WHITESPACE              = Pattern.compile("\\s+");

  private final ArcadeDBServer server;

  private volatile boolean recording;
  private long    startTimeMs;
  private long    stopTimeMs;
  private int     timeoutSeconds;
  private Timer   autoStopTimer;

  // The recording hot path (recordQuery) is intentionally unsynchronized and can run concurrently on
  // many Undertow workers. Visibility to the synchronized readers (stop/buildResults) is established
  // through the AtomicReferenceArray element writes and the AtomicLong counter. writeIndex is a long
  // so the ring-buffer slot (floorMod) never goes negative even after 2^31 records, and it doubles as
  // the exact grand total of recorded queries (one atomic increment per record, no lost updates).
  private final AtomicReferenceArray<ProfiledQueryEntry> entries    = new AtomicReferenceArray<>(MAX_ENTRIES);
  private final AtomicLong                               writeIndex = new AtomicLong(0);

  private JSONObject snapshotStartProfiler;
  private JSONObject snapshotStartDatabases;
  private JSONObject snapshotStopProfiler;
  private JSONObject snapshotStopDatabases;

  private JSONObject lastResults;

  public ServerQueryProfiler(final ArcadeDBServer server) {
    this.server = server;
  }

  public boolean isRecording() {
    return recording;
  }

  /**
   * The timeout the current (or most recent) recording is running under, in seconds - always the effective
   * value, never the one that was asked for: {@link #start(int)} substitutes
   * {@value #DEFAULT_TIMEOUT_SECONDS} for a non-positive request, and a start against an already-recording
   * profiler is a no-op that leaves the live recording's timeout in place. Callers report this rather than
   * their own argument so what they tell the client is when the recording will actually end (issue #7394).
   */
  public synchronized int getTimeoutSeconds() {
    return timeoutSeconds;
  }

  /** Records for {@value #DEFAULT_TIMEOUT_SECONDS} seconds, the same bound {@link #start(int)} applies to a non-positive request. */
  public void start() {
    start(DEFAULT_TIMEOUT_SECONDS);
  }

  /**
   * Starts recording, for {@code timeoutSec} seconds or - when that is not positive - for
   * {@value #DEFAULT_TIMEOUT_SECONDS}. There is deliberately no way to ask for an unbounded recording: while
   * one is running every server query is wrapped in a {@code ProfilingResultSet}, so a capture nobody
   * remembers to stop is a cost nobody sees. {@link #getTimeoutSeconds()} answers which bound applied.
   */
  public synchronized void start(final int timeoutSec) {
    if (recording)
      return;

    // Clear previous data
    clearEntries();
    writeIndex.set(0);
    lastResults = null;
    stopTimeMs = 0;
    timeoutSeconds = timeoutSec > 0 ? timeoutSec : DEFAULT_TIMEOUT_SECONDS;

    // Capture start snapshots
    snapshotStartProfiler = Profiler.INSTANCE.toJSON();
    snapshotStartDatabases = captureDatabaseStats();

    startTimeMs = System.currentTimeMillis();
    recording = true;

    // Schedule auto-stop
    autoStopTimer = new Timer("ProfilerAutoStop", true);
    autoStopTimer.schedule(new TimerTask() {
      @Override
      public void run() {
        LogManager.instance().log(ServerQueryProfiler.this, Level.INFO, "Query profiler auto-stopping after %d seconds", timeoutSeconds);
        stop();
      }
    }, timeoutSeconds * 1000L);

    LogManager.instance().log(this, Level.INFO, "Query profiler started (timeout: %ds)", timeoutSeconds);
  }

  public synchronized JSONObject stop() {
    if (!recording)
      return lastResults;

    recording = false;
    cancelAutoStopTimer();
    stopTimeMs = System.currentTimeMillis();

    // Capture stop snapshots
    snapshotStopProfiler = Profiler.INSTANCE.toJSON();
    snapshotStopDatabases = captureDatabaseStats();

    LogManager.instance().log(this, Level.INFO, "Query profiler stopped (%d queries recorded)", writeIndex.get());

    lastResults = buildResults();
    persistResults(lastResults);
    return lastResults;
  }

  public synchronized void reset() {
    recording = false;
    cancelAutoStopTimer();
    clearEntries();
    writeIndex.set(0);
    startTimeMs = 0;
    stopTimeMs = 0;
    snapshotStartProfiler = null;
    snapshotStartDatabases = null;
    snapshotStopProfiler = null;
    snapshotStopDatabases = null;
    lastResults = null;

    LogManager.instance().log(this, Level.INFO, "Query profiler reset");
  }

  public void recordQuery(final String database, final String language, final String queryText,
      final long executionTimeNanos, final JSONObject executionPlan) {
    recordQuery(database, language, queryText, 0L, executionTimeNanos, 0L, executionPlan);
  }

  public void recordQuery(final String database, final String language, final String queryText,
      final long deserializationNanos, final long engineNanos, final long serializationNanos,
      final JSONObject executionPlan) {
    if (!recording)
      return;

    final ProfiledQueryEntry entry = new ProfiledQueryEntry(database, language, queryText,
        System.currentTimeMillis(), deserializationNanos, engineNanos, serializationNanos, executionPlan);

    // floorMod on the long sequence stays non-negative even after the counter passes Integer.MAX_VALUE.
    final int idx = (int) Math.floorMod(writeIndex.getAndIncrement(), MAX_ENTRIES);
    entries.set(idx, entry);
  }

  public void recordQuery(final String database, final String language, final String queryText,
      final QueryProfile profile, final JSONObject executionPlan) {
    if (profile == null) {
      recordQuery(database, language, queryText, 0L, 0L, 0L, executionPlan);
      return;
    }
    recordQuery(database, language, queryText, profile.getDeserializationNanos(), profile.getEngineNanos(),
        profile.getSerializationNanos(), executionPlan);
  }

  public synchronized JSONObject getResults() {
    if (lastResults != null)
      return lastResults;
    return buildResults();
  }

  public JSONArray listSavedRuns() {
    final JSONArray result = new JSONArray();
    final File dir = getProfilerDirectory();
    if (!dir.exists())
      return result;

    final File[] files = dir.listFiles(f -> f.getName().startsWith("profiler-run-") && f.getName().endsWith(".json"));
    if (files == null)
      return result;

    // Newest first by modification time, for the reason cleanOldFiles gives
    Arrays.sort(files, Comparator.comparingLong(File::lastModified).thenComparing(File::getName).reversed());

    for (final File f : files) {
      final JSONObject entry = new JSONObject();
      entry.put("fileName", f.getName());
      entry.put("size", f.length());
      entry.put("lastModified", f.lastModified());
      result.put(entry);
    }
    return result;
  }

  public JSONObject loadSavedRun(final String fileName) {
    if (fileName.contains("..") || fileName.contains("/") || fileName.contains("\\"))
      throw new IllegalArgumentException("Invalid file name: " + fileName);

    final File file = new File(getProfilerDirectory(), fileName);
    if (!file.exists())
      throw new IllegalArgumentException("Profiler run file not found: " + fileName);

    try {
      final String content = Files.readString(file.toPath());
      return migrateLoadedRun(new JSONObject(content));
    } catch (final IOException e) {
      throw new RuntimeException("Error reading profiler run file: " + fileName, e);
    }
  }

  /**
   * Brings a recording saved by a build older than #7291 up to the shape this one produces (issue #7332).
   * <p>
   * A saved run is exactly what somebody compares a later one against, so a file written before per-step timing
   * distinguished "measured 0 ns" from "never measured" must not read as if it had. Two things are done to it, and
   * only two, because only two are recoverable:
   * <ul>
   * <li>The recording is stamped {@code stepTimingComplete=false}. Every step in it lacks {@code measuredCount},
   * and nothing in the file says which occurrences were timed, so a partially measured step whose total happens to
   * be positive cannot be told from a fully measured one. The flag is the honest answer: the reader is told the
   * whole recording's step statistics are of unknown coverage rather than being shown a made-up coverage.</li>
   * <li>A step whose aggregate cost came out NEGATIVE is marked untimed ({@code measuredCount=0}, costs zeroed).
   * That one IS decidable: a timed cost is never negative, so a negative total can only be the {@code -1}
   * "not calculated" sentinel summed as if it were a duration - the defect #7291 fixed. Rendering it as written
   * shows a negative millisecond count, which is not a slower measurement but no measurement at all.</li>
   * </ul>
   * A recording already carrying {@code measuredCount} is returned untouched, flag included, so re-saving and
   * re-loading a current run is a no-op.
   */
  private static JSONObject migrateLoadedRun(final JSONObject run) {
    final JSONArray queries = run.has("queries") && run.get("queries") instanceof JSONArray array ? array : null;
    if (queries == null)
      return run;

    boolean complete = true;
    for (int q = 0; q < queries.length(); q++) {
      final JSONObject query = queries.getJSONObject(q);
      if (!(query.opt("steps") instanceof JSONArray steps))
        continue;

      for (int s = 0; s < steps.length(); s++) {
        final JSONObject step = steps.getJSONObject(s);
        if (step.has("measuredCount"))
          continue;

        complete = false;
        // getDouble with a default, so a step that carries no total at all is left alone rather than
        // being classified from a value that was never there
        if (step.getDouble("totalCostMs", 0d) < 0d) {
          step.put("measuredCount", 0);
          step.put("totalCostMs", 0d);
          step.put("minCostMs", 0d);
          step.put("maxCostMs", 0d);
          step.put("avgCostMs", 0d);
          step.put("p99CostMs", 0d);
        }
      }
    }

    run.put("stepTimingComplete", complete);
    return run;
  }

  private JSONObject buildResults() {
    final JSONObject result = new JSONObject();
    result.put("recording", recording);
    result.put("startTime", startTimeMs);
    result.put("stopTime", stopTimeMs > 0 ? stopTimeMs : System.currentTimeMillis());
    result.put("durationMs", (stopTimeMs > 0 ? stopTimeMs : System.currentTimeMillis()) - startTimeMs);
    result.put("timeoutSeconds", timeoutSeconds);
    result.put("totalQueries", writeIndex.get());

    // Names of databases that have at least one recorded query in this window.
    // The Studio summary cards use this to scope DB-specific deltas (queries, commands,
    // writeTx, records, ...) to only the databases that were actually exercised, instead
    // of summing across every database registered with the server.
    final JSONArray profiledDbs = new JSONArray();
    for (final String name : collectProfiledDatabaseNames())
      profiledDbs.put(name);
    result.put("profiledDatabases", profiledDbs);

    // Summary with snapshots
    final JSONObject summary = new JSONObject();
    if (snapshotStartProfiler != null) {
      final JSONObject startSnapshot = new JSONObject();
      startSnapshot.put("profiler", snapshotStartProfiler);
      if (snapshotStartDatabases != null)
        startSnapshot.put("databases", snapshotStartDatabases);
      summary.put("snapshotStart", startSnapshot);
    }
    if (snapshotStopProfiler != null) {
      final JSONObject stopSnapshot = new JSONObject();
      stopSnapshot.put("profiler", snapshotStopProfiler);
      if (snapshotStopDatabases != null)
        stopSnapshot.put("databases", snapshotStopDatabases);
      summary.put("snapshotStop", stopSnapshot);
    }
    result.put("summary", summary);

    // Aggregate queries
    result.put("queries", aggregateQueries());

    // Every step of a run this build produces carries measuredCount, so its step statistics say their own
    // coverage. The flag is written here as well as by migrateLoadedRun() so a reader never has to tell an
    // absent flag from a false one (issue #7332).
    result.put("stepTimingComplete", true);

    return result;
  }

  private Set<String> collectProfiledDatabaseNames() {
    final LinkedHashSet<String> names = new LinkedHashSet<>();
    final int count = (int) Math.min(writeIndex.get(), MAX_ENTRIES);
    for (int i = 0; i < count; i++) {
      final ProfiledQueryEntry entry = entries.get(i);
      if (entry != null && entry.database != null)
        names.add(entry.database);
    }
    return names;
  }

  private JSONArray aggregateQueries() {
    final Map<String, List<ProfiledQueryEntry>> groups = new HashMap<>();

    final int count = (int) Math.min(writeIndex.get(), MAX_ENTRIES);
    for (int i = 0; i < count; i++) {
      final ProfiledQueryEntry entry = entries.get(i);
      if (entry == null)
        continue;
      final String key = entry.database + "|" + entry.language + "|" + entry.groupingKey();
      groups.computeIfAbsent(key, k -> new ArrayList<>()).add(entry);
    }

    final JSONArray queriesArray = new JSONArray();
    for (final Map.Entry<String, List<ProfiledQueryEntry>> group : groups.entrySet()) {
      final List<ProfiledQueryEntry> entries = group.getValue();
      final ProfiledQueryEntry first = entries.getFirst();

      final JSONObject queryObj = new JSONObject();
      queryObj.put("queryText", first.queryText);
      queryObj.put("language", first.language);
      queryObj.put("database", first.database);
      queryObj.put("executionCount", entries.size());

      // Compute per-phase and total time stats
      final long[] deserTimes = new long[entries.size()];
      final long[] engineTimes = new long[entries.size()];
      final long[] serTimes = new long[entries.size()];
      final long[] totalTimes = new long[entries.size()];
      for (int i = 0; i < entries.size(); i++) {
        final ProfiledQueryEntry e = entries.get(i);
        deserTimes[i] = e.deserializationNanos;
        engineTimes[i] = e.engineNanos;
        serTimes[i] = e.serializationNanos;
        totalTimes[i] = e.getTotalNanos();
      }
      Arrays.sort(deserTimes);
      Arrays.sort(engineTimes);
      Arrays.sort(serTimes);
      Arrays.sort(totalTimes);

      // Keep totalTimeMs/engineTimeMs backward compatible: "totalTimeMs" is now the end-to-end time
      // (deser+engine+ser) so the Studio query table can sort by slowest request, while the engine
      // breakdown stays available for users who only want the query-engine cost.
      putTimeStats(queryObj, "", totalTimes);
      putTimeStats(queryObj, "engine", engineTimes);
      putTimeStats(queryObj, "deserialization", deserTimes);
      putTimeStats(queryObj, "serialization", serTimes);

      // Aggregate execution plan steps
      queryObj.put("steps", aggregateSteps(entries));

      queriesArray.put(queryObj);
    }

    // Sort by totalTimeMs descending
    final List<JSONObject> sorted = new ArrayList<>();
    for (int i = 0; i < queriesArray.length(); i++)
      sorted.add(queriesArray.getJSONObject(i));
    sorted.sort((a, b) -> Double.compare(b.getDouble("totalTimeMs"), a.getDouble("totalTimeMs")));

    final JSONArray sortedArray = new JSONArray();
    for (final JSONObject obj : sorted)
      sortedArray.put(obj);
    return sortedArray;
  }

  private JSONArray aggregateSteps(final List<ProfiledQueryEntry> entries) {
    final Map<String, List<Long>> stepCosts = new HashMap<>();

    // The steps were read from the plan when the query was recorded (see ProfiledQueryEntry)
    for (final ProfiledQueryEntry entry : entries)
      for (int i = 0; i < entry.stepNames.length; i++)
        stepCosts.computeIfAbsent(entry.stepNames[i], k -> new ArrayList<>()).add(entry.stepCosts[i]);

    final JSONArray result = new JSONArray();
    for (final Map.Entry<String, List<Long>> stepEntry : stepCosts.entrySet()) {
      final List<Long> costs = stepEntry.getValue();

      // A step reports cost -1 when it was never timed: per-step timing only runs when the command context has
      // profiling on, which is not the case on every path that reaches the recorder. Summing that sentinel as if
      // it were a duration turned "not measured" into a negative cost (issue #7291), so the statistics below are
      // computed over the timed occurrences only, while executionCount still counts every occurrence.
      final long[] costArray = costs.stream().mapToLong(Long::longValue).filter(c -> c >= 0).sorted().toArray();

      final JSONObject stepObj = new JSONObject();
      stepObj.put("name", stepEntry.getKey());
      stepObj.put("executionCount", costs.size());
      stepObj.put("measuredCount", costArray.length);

      if (costArray.length == 0) {
        // Nothing timed: report zeros rather than a made-up cost.
        stepObj.put("totalCostMs", 0d);
        stepObj.put("minCostMs", 0d);
        stepObj.put("maxCostMs", 0d);
        stepObj.put("avgCostMs", 0d);
        stepObj.put("p99CostMs", 0d);
      } else {
        final double totalCost = sumNanos(costArray) / 1_000_000.0;
        stepObj.put("totalCostMs", round(totalCost));
        stepObj.put("minCostMs", round(costArray[0] / 1_000_000.0));
        stepObj.put("maxCostMs", round(costArray[costArray.length - 1] / 1_000_000.0));
        stepObj.put("avgCostMs", round(totalCost / costArray.length));
        stepObj.put("p99CostMs", round(percentile(costArray, 99) / 1_000_000.0));
      }

      result.put(stepObj);
    }
    return result;
  }

  private JSONObject captureDatabaseStats() {
    final JSONObject dbStats = new JSONObject();
    try {
      for (final String dbName : server.getDatabaseNames()) {
        try {
          // allowLoad=false: the stats are of the databases open now; one closed since getDatabaseNames() is skipped, never
          // reopened - which would also end a 'close database' mark (issue #10690)
          final Map<String, Object> stats = server.getDatabase(dbName, false, false).getStats();
          dbStats.put(dbName, new JSONObject(stats));
        } catch (final Exception e) {
          // Skip databases that can't be accessed
        }
      }
    } catch (final Exception e) {
      LogManager.instance().log(this, Level.WARNING, "Error capturing database stats", e);
    }
    return dbStats;
  }

  private void persistResults(final JSONObject results) {
    try {
      final File dir = getProfilerDirectory();
      if (!dir.exists())
        if (!dir.mkdirs())
          return;

      // The name has a resolution of one second, and a run is never allowed to replace another one: two runs stopped within the
      // same second (a script that profiles one statement after the other) get a sequence number after the timestamp
      final String timestamp = LocalDateTime.now().format(DateUtils.FILE_NAME_TIMESTAMP_SECONDS);
      final byte[] content = results.toString(2).getBytes(StandardCharsets.UTF_8);
      File file;
      for (int sequence = 0; ; sequence++) {
        file = new File(dir, runFileName(timestamp, sequence));
        try {
          Files.write(file.toPath(), content, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
          break;
        } catch (final FileAlreadyExistsException e) {
          // TAKEN BY AN EARLIER RUN OF THE SAME SECOND: TRY THE NEXT SEQUENCE
        }
      }

      // Enforce retention
      cleanOldFiles(dir);

      LogManager.instance().log(this, Level.INFO, "Profiler results saved to %s", file.getName());
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING, "Error saving profiler results to disk", e);
    }
  }

  /**
   * The name of the run saved at {@code timestamp} with the given sequence within that second (issue #15050): the first run
   * of a second has none, the next ones {@code _001}, {@code _002}, ... A run of one second can share its modification
   * time with the others on a filesystem with a coarse one, and {@link #listSavedRuns()} and {@link #cleanOldFiles(File)}
   * break that tie by name, so each name must sort after the one saved before it: '_' sorts after the '.' of the unsuffixed
   * name, and the zero padding puts the tenth after the ninth.
   */
  static String runFileName(final String timestamp, final int sequence) {
    if (sequence == 0)
      return "profiler-run-" + timestamp + ".json";
    return "profiler-run-" + timestamp + "_" + String.format(Locale.ROOT, "%03d", sequence) + ".json";
  }

  static void cleanOldFiles(final File dir) {
    final File[] files = dir.listFiles(f -> f.getName().startsWith("profiler-run-") && f.getName().endsWith(".json"));
    if (files == null || files.length <= MAX_PROFILER_FILES)
      return;

    // Oldest first by modification time, not by name: a name's timestamp was formatted with the default locale's
    // calendar and digits before issue #8301, so a Buddhist-year or Arabic-Indic-digit name sorts after every newer
    // one and name order would delete the newest runs while keeping those forever.
    Arrays.sort(files, Comparator.comparingLong(File::lastModified).thenComparing(File::getName));
    final int toDelete = files.length - MAX_PROFILER_FILES;
    for (int i = 0; i < toDelete; i++)
      files[i].delete();
  }

  private void cancelAutoStopTimer() {
    if (autoStopTimer != null) {
      autoStopTimer.cancel();
      autoStopTimer = null;
    }
  }

  private File getProfilerDirectory() {
    return new File(server.getRootPath() + File.separator + "profiler");
  }

  private static void putTimeStats(final JSONObject queryObj, final String prefix, final long[] sortedNanos) {
    // When prefix is empty we expose totalTimeMs/minTimeMs/... (end-to-end cost across all phases).
    // When prefix is a phase name (engine/deserialization/serialization) we emit engineTimeMs, etc.
    final String totalKey = prefix.isEmpty() ? "totalTimeMs" : prefix + "TotalTimeMs";
    final String minKey = prefix.isEmpty() ? "minTimeMs" : prefix + "MinTimeMs";
    final String maxKey = prefix.isEmpty() ? "maxTimeMs" : prefix + "MaxTimeMs";
    final String avgKey = prefix.isEmpty() ? "avgTimeMs" : prefix + "AvgTimeMs";
    final String p99Key = prefix.isEmpty() ? "p99TimeMs" : prefix + "P99TimeMs";

    final double totalMs = sumNanos(sortedNanos) / 1_000_000.0;
    queryObj.put(totalKey, round(totalMs));
    queryObj.put(minKey, round(sortedNanos[0] / 1_000_000.0));
    queryObj.put(maxKey, round(sortedNanos[sortedNanos.length - 1] / 1_000_000.0));
    queryObj.put(avgKey, round(totalMs / sortedNanos.length));
    queryObj.put(p99Key, round(percentile(sortedNanos, 99) / 1_000_000.0));
  }

  public static String normalizeQuery(final String query) {
    return WHITESPACE.matcher(query).replaceAll(" ").trim();
  }

  private void clearEntries() {
    for (int i = 0; i < MAX_ENTRIES; i++)
      entries.set(i, null);
  }

  private static long sumNanos(final long[] values) {
    long sum = 0;
    for (final long v : values)
      sum += v;
    return sum;
  }

  private static long percentile(final long[] sortedValues, final int percentile) {
    if (sortedValues.length == 1)
      return sortedValues[0];
    final int index = (int) Math.ceil(percentile / 100.0 * sortedValues.length) - 1;
    return sortedValues[Math.min(index, sortedValues.length - 1)];
  }

  private static double round(final double value) {
    return Math.round(value * 100.0) / 100.0;
  }
}
