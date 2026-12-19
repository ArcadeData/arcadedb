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

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.event.ServerEventLog;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The {@code metrics.events} summary of {@code GET /api/v1/server} counts the entries of the server event log by type. The log
 * writes the names of {@link ServerEventLog.EVENT_TYPE}, and the summary has to read exactly those: the {@code errors} counter
 * Studio shows is the count of CRITICAL entries, such as the one a failed automatic backup reports.
 */
class GetServerEventsSummaryIT extends BaseGraphServerTest {
  @Test
  void everyEventTypeIsCountedUnderItsOwnCounter() throws Exception {
    final JSONObject before = summary();

    final ServerEventLog log = getServer(0).getEventLog();
    log.reportEvent(ServerEventLog.EVENT_TYPE.CRITICAL, "Test", null, "a critical event");
    log.reportEvent(ServerEventLog.EVENT_TYPE.WARNING, "Test", null, "a warning");
    log.reportEvent(ServerEventLog.EVENT_TYPE.INFO, "Test", null, "an information");
    log.reportEvent(ServerEventLog.EVENT_TYPE.HINT, "Test", null, "a hint");

    final JSONObject after = summary();

    assertThat(after.getInt("errors")).as("one CRITICAL event was reported").isEqualTo(before.getInt("errors") + 1);
    assertThat(after.getInt("warnings")).isEqualTo(before.getInt("warnings") + 1);
    assertThat(after.getInt("info")).isEqualTo(before.getInt("info") + 1);
    assertThat(after.getInt("hints")).isEqualTo(before.getInt("hints") + 1);
  }

  private JSONObject summary() throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl("/api/v1/server?mode=default")))
        .GET()
        .setHeader("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
        .build();
    try (final HttpClient client = HttpClient.newHttpClient()) {
      final HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
      assertThat(response.statusCode()).isEqualTo(200);
      return new JSONObject(response.body()).getJSONObject("metrics").getJSONObject("events");
    }
  }
}
