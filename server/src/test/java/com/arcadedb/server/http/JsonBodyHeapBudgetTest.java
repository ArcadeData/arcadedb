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
package com.arcadedb.server.http;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.http.handler.batch.JsonlBatchRecordStream;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A large JSON request reserves the heap of its parsed form from the budget of {@code arcadedb.queryMaxHeapRAM}, and is refused
 * when it does not fit. The budget is lowered to 32 MB here.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class JsonBodyHeapBudgetTest extends BaseGraphServerTest {
  /** 1.5 MB of text, about 64 MB once parsed. */
  private static final String EMPTY_OBJECTS = "[" + "{},".repeat(500_000) + "{}]";

  private Object previousBudget;

  @BeforeEach
  void lowerTheBudget() {
    previousBudget = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValue();
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(32L);
  }

  @AfterEach
  void restoreTheBudget() {
    GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(previousBudget);
  }

  @Test
  void aBodyWhoseParsedFormDoesNotFitIsRefused() throws Exception {
    final String body = "{\"language\":\"sql\",\"command\":\"select 1\",\"params\":{\"p\":" + EMPTY_OBJECTS + "}}";

    for (final String path : new String[] { "command/" + getDatabaseName(), "server", "server/users" }) {
      final HttpURLConnection connection = post(path, body);
      assertThat(connection.getResponseCode()).as(path).isEqualTo(413);
      assertThat(errorOf(connection)).as(path).contains(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    }
    assertNothingIsHeld();
  }

  @Test
  void aBatchLineWhoseParsedFormDoesNotFitIsRefused() throws Exception {
    final HttpURLConnection connection = post("batch/" + getDatabaseName(),
        "{\"@type\":\"vertex\",\"@class\":\"V1\",\"@id\":\"t1\",\"a\":" + EMPTY_OBJECTS + "}\n");

    assertThat(connection.getResponseCode()).isEqualTo(413);
    assertThat(errorOf(connection)).contains(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    assertNothingIsHeld();
  }

  /** Once records are written the answer carries their counts, and does not invite the client to send them again. */
  @Test
  void aBatchRefusedAfterAWriteAnswersTheCounts() throws Exception {
    final HttpURLConnection connection = post("batch/" + getDatabaseName(),
        "{\"@type\":\"vertex\",\"@class\":\"V1\",\"id\":1000}\n{\"@type\":\"vertex\",\"@class\":\"V2\",\"id\":1001}\n"
            + "{\"@type\":\"vertex\",\"@class\":\"V2\",\"a\":" + EMPTY_OBJECTS + "}\n");

    assertThat(connection.getResponseCode()).isEqualTo(413);
    assertThat(errorOf(connection)).contains("\"partialCommit\":true").contains("\"verticesCreated\":1")
        .contains(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
    assertNothingIsHeld();
  }

  /** The reservation of a large line is given back once its record is written, whatever the size of the lines after it. */
  @Test
  void theReservationOfAWrittenBatchLineIsGivenBack() throws Exception {
    final String lines = "{\"@type\":\"vertex\",\"@class\":\"V1\",\"a\":\"" + "x".repeat(2_000_000) + "\"}\n"
        + "{\"@type\":\"vertex\",\"@class\":\"V1\"}\n";

    try (final var stream = new JsonlBatchRecordStream(new ByteArrayInputStream(lines.getBytes(StandardCharsets.UTF_8)))) {
      assertThat(stream.hasNext()).isTrue();
      stream.next();
      assertThat(QueryHeapBudget.getReservedBytes()).isPositive();
      assertThat(stream.hasNext()).isTrue();
      stream.releaseEarlierRecords();
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    }
  }

  @Test
  void aLargeBodyThatFitsIsServed() throws Exception {
    final String body = "{\"language\":\"sql\",\"command\":\"select :p.length() as n\",\"params\":{\"p\":\"" + "x".repeat(2_000_000)
        + "\"}}";

    final HttpURLConnection connection = post("command/" + getDatabaseName(), body);
    assertThat(connection.getResponseCode()).isEqualTo(200);
    try (final var in = connection.getInputStream()) {
      assertThat(new String(in.readAllBytes(), StandardCharsets.UTF_8)).contains("2000000");
    }
    assertNothingIsHeld();
  }

  @Test
  void aWebSocketFrameWhoseParsedFormDoesNotFitIsRefused() throws Exception {
    final var configuration = getServer(0).getConfiguration();
    final Object previousFrame = configuration.getValue(GlobalConfiguration.SERVER_WS_MAX_CONTROL_FRAME_SIZE);
    configuration.setValue(GlobalConfiguration.SERVER_WS_MAX_CONTROL_FRAME_SIZE, 8 * 1024 * 1024);
    try {
      final CompletableFuture<String> answer = new CompletableFuture<>();
      final WebSocket socket = HttpClient.newHttpClient().newWebSocketBuilder()
          .header("Authorization", basicAuth())
          .buildAsync(URI.create("ws://127.0.0.1:" + getServerHttpPort(0) + "/ws"), new WebSocket.Listener() {
            private final StringBuilder text = new StringBuilder();

            @Override
            public CompletionStage<?> onText(final WebSocket webSocket, final CharSequence data, final boolean last) {
              text.append(data);
              if (last)
                answer.complete(text.toString());
              webSocket.request(1);
              return null;
            }
          }).get(30, TimeUnit.SECONDS);

      socket.sendText("{\"action\":\"subscribe\",\"database\":\"" + getDatabaseName() + "\",\"p\":" + EMPTY_OBJECTS + "}", true)
          .get(30, TimeUnit.SECONDS);

      assertThat(answer.get(30, TimeUnit.SECONDS)).contains("\"error\"").contains(GlobalConfiguration.QUERY_MAX_HEAP_RAM.getKey());
      socket.abort();
      assertNothingIsHeld();
    } finally {
      configuration.setValue(GlobalConfiguration.SERVER_WS_MAX_CONTROL_FRAME_SIZE, previousFrame);
    }
  }

  private static void assertNothingIsHeld() {
    Awaitility.await().atMost(10, TimeUnit.SECONDS)
        .untilAsserted(() -> assertThat(QueryHeapBudget.getReservedBytes()).isZero());
  }

  private HttpURLConnection post(final String path, final String body) throws Exception {
    final HttpURLConnection connection = (HttpURLConnection) new URI(
        "http://127.0.0.1:" + getServerHttpPort(0) + "/api/v1/" + path).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setRequestProperty("Authorization", basicAuth());
    connection.setRequestProperty("Content-Type", "application/json");
    connection.setDoOutput(true);
    try (final OutputStream out = connection.getOutputStream()) {
      out.write(body.getBytes(StandardCharsets.UTF_8));
    }
    return connection;
  }

  private static String basicAuth() {
    return "Basic " + Base64.getEncoder()
        .encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8));
  }

  private static String errorOf(final HttpURLConnection connection) throws Exception {
    try (final var error = connection.getErrorStream()) {
      return error == null ? "" : new String(error.readAllBytes(), StandardCharsets.UTF_8);
    }
  }
}
