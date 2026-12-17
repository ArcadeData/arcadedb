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

import com.arcadedb.server.http.handler.AbstractServerHttpHandler;

import java.util.Set;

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
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class DroppedDatabaseMetrics {
  // The values the db tag carries that are not the name of a database: the overflow value of the three caches, and the two values
  // the HTTP timer gives a request with no database or an unknown one. Their series belong to no database, so no drop removes them
  // - and a database that really has one of these names keeps its series too, which is the safe side of a name the tag cannot tell
  // from the constant. One rule for the three caches: a cache with its own would skip a name the others remove.
  private static final Set<String> RESERVED_DB_TAGS = Set.of("other", "unknown", "none");

  private DroppedDatabaseMetrics() {
  }

  /** Whether {@code database} is a value of the {@code db} tag that names no database, or no name at all. */
  public static boolean isReservedDbTag(final String database) {
    return database == null || RESERVED_DB_TAGS.contains(database);
  }

  /**
   * Removes every meter tagged with {@code database} from the three caches and from the registries. Runs once per dropped
   * database and walks the caches (10,000 entries each at their ceiling); the paths that record are not touched.
   */
  public static void remove(final String database) {
    if (isReservedDbTag(database))
      return;
    MicrometerQueryMetricsRecorder.removeDatabase(database);
    AbstractServerHttpHandler.removeDatabaseTimers(database);
    TimeSeriesReadMetrics.removeDatabase(database);
  }
}
