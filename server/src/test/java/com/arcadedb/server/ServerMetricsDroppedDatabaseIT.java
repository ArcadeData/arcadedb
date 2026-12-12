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

import com.arcadedb.engine.ComponentFile;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.Test;

import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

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

  private void drop(final String name) {
    getServer(0).dropLocalDatabase(getServer(0).getDatabaseForOperator(name).getEmbedded(), name);
  }

  private void httpQuery(final String database) throws Exception {
    final HttpURLConnection c = (HttpURLConnection) new URL(getServerHttpUrl("/api/v1/query/" + database)).openConnection();
    c.setRequestMethod("POST");
    c.setDoOutput(true);
    c.setRequestProperty("Authorization", "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    c.setRequestProperty("Content-Type", "application/json");
    c.getOutputStream().write("{\"language\":\"sql\",\"command\":\"select 1 as x\"}".getBytes(StandardCharsets.UTF_8));
    assertThat(c.getResponseCode()).isEqualTo(200);
    c.getInputStream().readAllBytes();
    c.disconnect();
    // the request timer is recorded in the handler's finally block, after the response: wait for it
    for (int attempt = 0; attempt < 200 && timerCount("arcadedb.http.requests", database) == 0; attempt++)
      Thread.sleep(10);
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
