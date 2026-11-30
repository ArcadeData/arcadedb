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
package com.arcadedb.server.http.handler;

import com.arcadedb.database.Database;
import com.arcadedb.log.WarningCapture;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.server.BaseGraphServerTest;
import com.sun.management.ThreadMXBean;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The sizing parameters of {@code POST /api/v1/batch} say when a load flushes and what to expect from it: the memory the
 * server takes follows the records of the payload.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class PostBatchBufferSizingTest extends BaseGraphServerTest {

  /** Well above what a request of one record allocates. */
  private static final long ALLOCATION_BUDGET = 128L * 1024 * 1024;

  @Test
  void requestedSizesAreNotSetAsideBeforeTheRecordsArrive() throws Exception {
    final Database database = createTypes();
    final String edge = edgeBetweenTwoNewVertices(database);

    // the first request pays for whatever the route loads once
    assertThat(post(edge, "parallelFlush=false")).isEqualTo(200);

    final List<String> requests = List.of("batchSize=5000000", "expectedEdgeCount=5000000", "expectedVertexCount=16777216",
        "refMode=ordinal&expectedVertexCount=16777216");
    for (final String sizes : requests) {
      final long before = allocatedByAllThreads();
      assertThat(post(edge, sizes + "&parallelFlush=false")).as(sizes).isEqualTo(200);
      assertThat(allocatedByAllThreads() - before).as("bytes allocated by the request with " + sizes)
          .isLessThan(ALLOCATION_BUDGET);
    }

    assertThat(database.countType("SizingE", false)).isEqualTo(requests.size() + 1);
  }

  @Test
  void theLargestSizesAreAccepted() throws Exception {
    final Database database = createTypes();
    final String edge = edgeBetweenTwoNewVertices(database);
    final int largest = Integer.MAX_VALUE;

    assertThat(post(edge, "batchSize=" + largest)).isEqualTo(200);
    assertThat(post(edge, "expectedEdgeCount=" + largest)).isEqualTo(200);
    assertThat(post(edge, "expectedVertexCount=" + largest)).isEqualTo(200);
    assertThat(post(edge, "refMode=ordinal&expectedVertexCount=" + largest)).isEqualTo(200);
    assertThat(post("{\"@type\":\"vertex\",\"@class\":\"SizingV\"}\n", "vertexBatchSize=" + largest)).isEqualTo(200);

    assertThat(database.countType("SizingE", false)).isEqualTo(4);
    assertThat(database.countType("SizingV", false)).isEqualTo(3);
  }

  @Test
  void aSizeAboveTheMaximumIsLoweredAndReported() {
    final Database database = createTypes();
    final String payload = """
        {"@type":"vertex","@class":"SizingV","@id":"a"}
        {"@type":"vertex","@class":"SizingV","@id":"b"}
        {"@type":"edge","@class":"SizingE","@from":"a","@to":"b"}
        """;

    final int[] status = new int[1];
    final List<String> warnings = WarningCapture.captureWarnings(() -> {
      try {
        status[0] = post(payload, "batchSize=" + Integer.MAX_VALUE + "&vertexBatchSize=" + Integer.MAX_VALUE);
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    });

    assertThat(status[0]).isEqualTo(200);
    assertThat(warnings).anySatisfy(
        line -> assertThat(line).contains("requested batchSize " + Integer.MAX_VALUE).contains("maximum of 5000000"));
    assertThat(warnings).anySatisfy(
        line -> assertThat(line).contains("requested vertexBatchSize " + Integer.MAX_VALUE).contains("maximum of 1000000"));
    assertThat(database.countType("SizingV", false)).isEqualTo(2);
    assertThat(database.countType("SizingE", false)).isEqualTo(1);
  }

  private Database createTypes() {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE VERTEX TYPE SizingV");
    database.command("sql", "CREATE EDGE TYPE SizingE");
    return database;
  }

  /** The payload of one edge between two vertices created here, named by their RIDs. */
  private static String edgeBetweenTwoNewVertices(final Database database) {
    final String[] rids = new String[2];
    database.transaction(() -> {
      for (int i = 0; i < rids.length; i++)
        try (final ResultSet rs = database.command("sql", "CREATE VERTEX SizingV")) {
          rids[i] = rs.next().getIdentity().orElseThrow().toString();
        }
    });
    return "{\"@type\":\"edge\",\"@class\":\"SizingE\",\"@from\":\"" + rids[0] + "\",\"@to\":\"" + rids[1] + "\"}\n";
  }

  private int post(final String body, final String query) throws IOException {
    final HttpURLConnection connection = (HttpURLConnection) URI.create(
        getServerHttpUrl(0, "/api/v1/batch/" + getDatabaseName() + "?" + query)).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization",
        "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)));
    connection.setRequestProperty("Content-Type", "application/x-ndjson");
    connection.setDoOutput(true);
    try {
      try (final OutputStream out = connection.getOutputStream()) {
        out.write(body.getBytes(StandardCharsets.UTF_8));
      }
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  private static long allocatedByAllThreads() {
    return ((ThreadMXBean) ManagementFactory.getThreadMXBean()).getTotalThreadAllocatedBytes();
  }
}
