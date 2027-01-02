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

import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import org.junit.jupiter.api.Test;

import java.io.DataOutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14686 over HTTP: {@code POST /api/v1/batch} stored a second edge of a LIGHTWEIGHT UNIQUE type over a pair that
 * already had one, stored before the load or by an earlier load, and answered 200. Every other write path answers 409.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14686LightUniqueEdgeBatchHttpTest extends BaseGraphServerTest {

  @Test
  void aBatchEdgeTheSourceAlreadyHoldsIsAConflict() throws Exception {
    final Database database = getServerDatabase(0, getDatabaseName());
    database.command("sql", "CREATE VERTEX TYPE V14686");
    database.command("sql", "CREATE EDGE TYPE UL14686 LIGHTWEIGHT UNIQUE");
    final RID[] v = new RID[3];
    database.transaction(() -> {
      for (int i = 0; i < v.length; i++)
        v[i] = database.newVertex("V14686").save().getIdentity();
    });
    database.command("sql", "CREATE EDGE UL14686 FROM " + v[0] + " TO " + v[1]);

    // stored before the load
    assertThat(postEdges(edge(v[0], v[1]))).isEqualTo(409);
    assertThat(outDegree(database, v[0])).isEqualTo(1);

    // stored by an earlier load
    assertThat(postEdges(edge(v[0], v[2]))).isEqualTo(200);
    assertThat(postEdges(edge(v[0], v[2]))).isEqualTo(409);
    assertThat(outDegree(database, v[0])).isEqualTo(2);

    // stored by an earlier flush of the same load: that flush is committed, the one that repeats it is refused
    assertThat(postEdges(edge(v[1], v[2]) + edge(v[1], v[2]), "?batchSize=1")).isEqualTo(409);
    assertThat(outDegree(database, v[1])).isEqualTo(1);
  }

  private static String edge(final RID from, final RID to) {
    return "{\"@type\":\"edge\",\"@class\":\"UL14686\",\"@from\":\"" + from + "\",\"@to\":\"" + to + "\"}\n";
  }

  private int postEdges(final String body) throws Exception {
    return postEdges(body, "");
  }

  private int postEdges(final String body, final String queryString) throws Exception {
    final byte[] payload = body.getBytes(StandardCharsets.UTF_8);
    final HttpURLConnection connection = (HttpURLConnection) new URL(
        getServerHttpUrl(0, "/api/v1/batch/" + getDatabaseName() + queryString)).openConnection();
    try {
      connection.setRequestMethod("POST");
      connection.setRequestProperty("Authorization",
          "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes()));
      connection.setRequestProperty("Content-Type", "application/x-ndjson");
      connection.setDoOutput(true);
      connection.setFixedLengthStreamingMode(payload.length);
      try (final DataOutputStream out = new DataOutputStream(connection.getOutputStream())) {
        out.write(payload);
      }
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  private static long outDegree(final Database database, final RID vertex) {
    return database.query("sql", "SELECT outE('UL14686').size() AS n FROM " + vertex).next().<Number>getProperty("n").longValue();
  }
}
