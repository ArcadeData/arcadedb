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

import com.arcadedb.server.ArcadeDBServer;
import com.arcadedb.server.http.handler.AbstractServerHttpHandler;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Removes the meters that carry the name of a database as their {@code db} tag once that database is dropped (issue #15083).
 * <p>
 * Three caches register such meters in {@code Metrics.globalRegistry} and nothing removed them: {@code arcadedb.query.duration}
 * ({@link MicrometerQueryMetricsRecorder}), {@code arcadedb.http.requests} ({@link AbstractServerHttpHandler}) and
 * {@code arcadedb.timeseries.read.*} ({@link TimeSeriesReadMetrics}). A server that creates and drops databases therefore listed
 * every database it ever had in each scrape, for the life of the JVM.
 * <p>
 * Called for a database that is GONE, never for one that merely left the registry: a {@code close database}, an idle close and a
 * snapshot install deregister a database that is still there, or is reopened under the same name a moment later, and removing its
 * series would reset the histograms of a live database. So the callers are the drops, not {@code ArcadeDBServer.removeDatabase}.
 * <p>
 * Also remembers the dropped names, for the sample that arrives late: see {@link #isDropped(String, ArcadeDBServer)}.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class DroppedDatabaseMetrics {
  // The values the db tag carries that are not the name of a database: the overflow value of the three caches, and the two values
  // the HTTP timer gives a request with no database or an unknown one. Their series belong to no database, so no drop removes them
  // - and a database that really has one of these names keeps its series too, which is the safe side of a name the tag cannot tell
  // from the constant. One rule for the three caches: a cache with its own would skip a name the others remove.
  private static final Set<String> RESERVED_DB_TAGS = Set.of("other", "unknown", "none");
  // Ceiling on the dropped names remembered below: the budget of the db tag, far above the drops a request can be in flight
  // through.
  static final         int         MAX_DROPPED_NAMES = MicrometerQueryMetricsRecorder.MAX_DB_TAG_VALUES;
  // The names of the databases dropped since their meters were removed. A query, like a TimeSeries read, publishes in a finally,
  // by the name of its database, so one in flight while the database is dropped publishes AFTER the removal: without this it
  // registered the series again, and nothing removed them a second time. One set for the caches that publish by name, so a late
  // sample is refused by all of them or by none. Read on a cache miss only. A name leaves when a database is available under it
  // again. Memory: at most MAX_DROPPED_NAMES names (a database name is a directory name, 255 characters at most), because the
  // set starts over at the ceiling. Starting over forgets the names it held, which costs one late series for a request that
  // stayed in flight through a thousand drops; evicting the oldest instead would need an order this set has no other use for.
  private static final Set<String> DROPPED           = ConcurrentHashMap.newKeySet();
  // The servers of this JVM that publish metrics now: who is asked whether a dropped name is a database again. Every one of
  // them, and only while it runs: the caches are JVM-wide, so a single reference to "the" server was the last one started, and
  // once that one stopped beside a sibling it answered "not available" for every name, which kept a database created again on
  // the sibling under the overflow value, and kept the stopped server reachable. Written at a server's start and stop, read on
  // a cache miss for a dropped name only.
  private static final CopyOnWriteArrayList<ArcadeDBServer> SERVERS = new CopyOnWriteArrayList<>();

  private DroppedDatabaseMetrics() {
  }

  /** Whether {@code database} is a value of the {@code db} tag that names no database, or no name at all. */
  public static boolean isReservedDbTag(final String database) {
    return database == null || RESERVED_DB_TAGS.contains(database);
  }

  /** {@code server} publishes metrics from now on: it is asked whether a dropped name is a database again. */
  public static void serverStarted(final ArcadeDBServer server) {
    SERVERS.addIfAbsent(server);
  }

  /** {@code server} stopped publishing metrics: it is not asked any more, and nothing here keeps it reachable. */
  public static void serverStopped(final ArcadeDBServer server) {
    SERVERS.remove(server);
  }

  /**
   * Removes every meter tagged with {@code database} from the three caches and from the registries. Runs once per dropped
   * database and walks the caches (10,000 entries each at their ceiling); the paths that record are not touched. Each removal
   * takes the lock of the registry, so a caller that holds the lock of the databases calls this after leaving it.
   */
  public static void remove(final String database) {
    if (isReservedDbTag(database))
      return;
    // Before the meters go, so a sample that arrives once they are gone finds the name here. What is left is the sample that
    // missed its cache and passed isDropped before this line, and registers after the removal below: one series, which the next
    // drop of the name removes. Closing that too takes a lock shared with every miss of the three caches.
    if (DROPPED.size() >= MAX_DROPPED_NAMES)
      DROPPED.clear();
    DROPPED.add(database);
    MicrometerQueryMetricsRecorder.removeDatabase(database);
    AbstractServerHttpHandler.removeDatabaseTimers(database);
    TimeSeriesReadMetrics.removeDatabase(database);
  }

  /**
   * Whether {@code database} was dropped and is not a database again: its late samples are counted under the overflow value of
   * the cache that asks, instead of registering the series the drop removed. Asked on a cache miss only, and it costs one read of
   * an empty set on a server that dropped nothing. A name that is available again is forgotten here, so {@code server} is asked
   * once per re-created database and not once per sample.
   *
   * @param server the server asked whether the name is a database again; with {@code null} every server that publishes
   *               metrics now is asked ({@link #serverStarted}), and with none of them a dropped name stays dropped
   */
  public static boolean isDropped(final String database, final ArcadeDBServer server) {
    if (DROPPED.isEmpty() || database == null || !DROPPED.contains(database))
      return false;
    if (server != null ? server.isDatabaseAvailable(database) : isAvailableOnARunningServer(database)) {
      DROPPED.remove(database);
      return false;
    }
    return true;
  }

  private static boolean isAvailableOnARunningServer(final String database) {
    for (final ArcadeDBServer server : SERVERS)
      if (server.isDatabaseAvailable(database))
        return true;
    return false;
  }

  /** Forgets every dropped name: the server dismantles its metrics, and the next generation starts with no meter at all. */
  static void forgetDroppedNames() {
    DROPPED.clear();
  }

  /** Number of dropped names remembered. Package-private for direct unit testing of the ceiling. */
  static int droppedNameCount() {
    return DROPPED.size();
  }
}
