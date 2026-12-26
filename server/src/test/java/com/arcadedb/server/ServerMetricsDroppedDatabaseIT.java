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

import com.arcadedb.database.QueryMetricsRecorder;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.timeseries.AggregationMetrics;
import com.arcadedb.server.monitor.TimeSeriesReadMetrics;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The {@code arcadedb.query.duration} and {@code arcadedb.http.requests} timers carry the database name as a tag and were never
 * removed: a server that creates and drops databases listed every one of them in each scrape for the life of the JVM (17.8 MB after
 * 1,100 create, query and drop cycles, two histograms of 69 buckets per database). A dropped database takes its series with it.
 */
class ServerMetricsDroppedDatabaseIT extends BaseGraphServerTest {
  private static final String PREFIX = "dropseries";

  @Override
  protected int getServerCount() {
    return 1;
  }

  @Test
  void aDroppedDatabaseLeavesNoSeriesBehindAndARecreatedOneRecordsAgain() throws Exception {
    final int baseline = seriesOfTheTestDatabases();
    assertThat(baseline).isZero();

    final int databases = 50;
    for (int i = 0; i < databases; i++) {
      final String name = PREFIX + i;
      getServer(0).createDatabase(name, ComponentFile.MODE.READ_WRITE).query("sql", "select 1 as x").close();
      httpQuery(name);
    }
    // one query timer and one HTTP timer for each database (the 200 of the query)
    assertThat(seriesOfTheTestDatabases()).as("the databases are visible while they exist").isGreaterThanOrEqualTo(2 * databases);

    for (int i = 0; i < databases; i++)
      drop(PREFIX + i);

    assertThat(seriesOfTheTestDatabases()).as("the series of the dropped databases are gone").isEqualTo(baseline);

    // The same name again: its timers register again, and start from zero
    final String name = PREFIX + "0";
    getServer(0).createDatabase(name, ComponentFile.MODE.READ_WRITE).query("sql", "select 1 as x").close();
    httpQuery(name);
    try {
      // one query through the embedded API (protocol internal) and one over HTTP: two series, one sample each, from zero
      assertThat(timerCount("arcadedb.query.duration", name)).as("a database created again under the name records again").isEqualTo(2L);
      assertThat(timerCount("arcadedb.http.requests", name)).isEqualTo(1L);
    } finally {
      drop(name);
    }
    assertThat(seriesOfTheTestDatabases()).isEqualTo(baseline);
  }

  /**
   * Only a drop removes the series. {@code removeDatabase} also deregisters a database that is still there: the snapshot
   * installer of the HA module closes one, swaps its files and opens it again under the same name, and removing the series there
   * reset the histograms of a live database on every install.
   */
  @Test
  void aDatabaseThatIsDeregisteredAndOpenedAgainKeepsItsSeries() throws Exception {
    final String name = PREFIX + "reopened";
    getServer(0).createDatabase(name, ComponentFile.MODE.READ_WRITE).query("sql", "select 1 as x").close();
    httpQuery(name);
    try {
      final int before = seriesOfTheTestDatabases();
      assertThat(before).isGreaterThanOrEqualTo(2);
      final long queries = timerCount("arcadedb.query.duration", name);
      final long requests = timerCount("arcadedb.http.requests", name);

      // what SnapshotInstaller.closeAndDeregister does, without the swap of the files
      getServer(0).getDatabaseForOperator(name).getEmbedded().closeForReopen();
      getServer(0).removeDatabase(name);

      assertThat(seriesOfTheTestDatabases()).as("a deregistration is not a drop").isEqualTo(before);

      // the next request opens it again, and adds to the same series
      httpQuery(name);
      assertThat(timerCount("arcadedb.query.duration", name)).as("the histogram of the database was not reset").isGreaterThan(queries);
      assertThat(timerCount("arcadedb.http.requests", name)).isEqualTo(requests + 1);
    } finally {
      drop(name);
    }
    assertThat(seriesOfTheTestDatabases()).isZero();
  }

  /**
   * The engine records a query in a finally, by the name of its database: a query in flight while the database is dropped
   * records after the series were removed. It must not register them again, nothing would remove them a second time. The
   * TimeSeries read meters carry the name too, and go with the database like the two timers.
   */
  @Test
  void aSampleRecordedAfterTheDropLeavesNoSeriesAndTheTimeSeriesMetersGoToo() {
    final String name = PREFIX + "late";
    getServer(0).createDatabase(name, ComponentFile.MODE.READ_WRITE).query("sql", "select 1 as x").close();
    final AggregationMetrics read = TimeSeriesReadMetrics.start();
    assertThat(read).as("the metrics of the server are on").isNotNull();
    read.addSkippedBlock();
    TimeSeriesReadMetrics.publish(read, name, "Readings", TimeSeriesReadMetrics.SURFACE_TS_QUERY);
    // the query timer and the twelve meters of the read
    assertThat(seriesOfTheTestDatabases()).isGreaterThanOrEqualTo(1 + 12);

    drop(name);
    assertThat(seriesOfTheTestDatabases()).isZero();

    // the sample of the query that was in flight
    QueryMetricsRecorder.Holder.get().record("internal", name, "sql", "query", 1_000L);
    assertThat(seriesOfTheTestDatabases()).as("a sample that arrives after the drop registers nothing").isZero();

    // and the read that was in flight: it publishes in a finally too
    TimeSeriesReadMetrics.publish(read, name, "Readings", TimeSeriesReadMetrics.SURFACE_TS_QUERY);
    assertThat(seriesOfTheTestDatabases()).as("a read published after the drop registers nothing").isZero();

    // The name is a database again: its samples are its own again, and go with it once more
    getServer(0).createDatabase(name, ComponentFile.MODE.READ_WRITE).query("sql", "select 1 as x").close();
    try {
      TimeSeriesReadMetrics.publish(read, name, "Readings", TimeSeriesReadMetrics.SURFACE_TS_QUERY);
      assertThat(seriesOfTheTestDatabases()).isGreaterThanOrEqualTo(1 + 12);
    } finally {
      drop(name);
    }
    assertThat(seriesOfTheTestDatabases()).isZero();
  }

  private void drop(final String name) {
    getServer(0).dropLocalDatabase(getServer(0).getDatabaseForOperator(name).getEmbedded(), name);
  }

  private void httpQuery(final String database) throws Exception {
    final long before = timerCount("arcadedb.http.requests", database);
    final HttpURLConnection c = (HttpURLConnection) new URL(getServerHttpUrl("/api/v1/query/" + database)).openConnection();
    c.setRequestMethod("POST");
    c.setDoOutput(true);
    c.setRequestProperty("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    c.setRequestProperty("Content-Type", "application/json");
    c.getOutputStream().write("{\"language\":\"sql\",\"command\":\"select 1 as x\"}".getBytes(StandardCharsets.UTF_8));
    assertThat(c.getResponseCode()).isEqualTo(200);
    c.getInputStream().readAllBytes();
    c.disconnect();
    // the request timer is recorded in the handler's finally block, after the response: wait for the sample of this request
    Awaitility.await().atMost(60, TimeUnit.SECONDS).until(() -> timerCount("arcadedb.http.requests", database) > before);
  }

  private static int seriesOfTheTestDatabases() {
    int count = 0;
    for (final Meter meter : Metrics.globalRegistry.getMeters()) {
      final String db = meter.getId().getTag("db");
      if (db != null && db.startsWith(PREFIX))
        count++;
    }
    return count;
  }

  private static long timerCount(final String meter, final String database) {
    long count = 0;
    for (final Timer timer : Metrics.globalRegistry.find(meter).tag("db", database).timers())
      count += timer.count();
    return count;
  }
}
