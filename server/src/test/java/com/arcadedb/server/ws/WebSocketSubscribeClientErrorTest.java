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
package com.arcadedb.server.ws;

import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14118: a SUBSCRIBE frame that carries a field the server cannot use was answered
 * "Internal error", so the client was told the server broke for a mistake in its own frame.
 * <p>
 * The refusals of the caller's own frame are an {@link IllegalArgumentException} (a database name that is not one,
 * a change type that is not one) and a {@link NullPointerException} (a null element of {@code changeTypes}), and
 * {@code WebSocketReceiveListener} had no arm for either: both reached its catch-all, which answers "Internal
 * error" and logs the failure SEVERE with a stack trace. The insert half of the SAME protocol answers a wrongly
 * typed field as an "Insert session error" exactly so a client is not told the server broke.
 */
// Regression: #14118 a SUBSCRIBE frame with a bad field is the caller's mistake, not an "Internal error"
class WebSocketSubscribeClientErrorTest extends BaseGraphServerTest {

  @Test
  void anInvalidChangeTypeIsAClientError() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      final JSONObject json = answer(client, "{\"action\":\"subscribe\",\"database\":\"" + getDatabaseName()
          + "\",\"changeTypes\":[\"BOGUS\"]}");

      assertThat(json.getString("result", "")).isEqualTo("error");
      assertClientError(json);
      assertThat(json.getString("detail", "")).contains("is not a valid change type");
      // the Java enum class is not the client's business
      assertThat(json.getString("detail", "")).doesNotContain("ChangeEvent.TYPE");
    }
  }

  @Test
  void aNullChangeTypeIsAClientError() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      final JSONObject json = answer(client, "{\"action\":\"subscribe\",\"database\":\"" + getDatabaseName()
          + "\",\"changeTypes\":[null]}");

      assertThat(json.getString("result", "")).isEqualTo("error");
      assertClientError(json);
      assertThat(json.getString("detail", "")).contains("must not contain a null value");
    }
  }

  @Test
  void anInvalidDatabaseNameIsAClientError() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      final JSONObject json = answer(client, "{\"action\":\"subscribe\",\"database\":\"\"}");

      assertThat(json.getString("result", "")).isEqualTo("error");
      assertClientError(json);
      assertThat(json.getString("detail", "")).contains("Invalid database name");
    }
  }

  @Test
  void aBlankDatabaseNameIsAClientError() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      final JSONObject json = answer(client, "{\"action\":\"subscribe\",\"database\":\"   \"}");

      assertThat(json.getString("result", "")).isEqualTo("error");
      assertClientError(json);
      assertThat(json.getString("detail", "")).contains("Invalid database name");
    }
  }

  @Test
  void aValidSubscriptionIsStillAccepted() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      final JSONObject json = answer(client, "{\"action\":\"subscribe\",\"database\":\"" + getDatabaseName()
          + "\",\"changeTypes\":[\"CREATE\"]}");

      assertThat(json.getString("result", "")).isEqualTo("ok");
    }
  }

  /**
   * The exact label, not merely "anything but an internal error": the protocol already answers a frame it cannot use
   * as a "Message error", and a refusal that is the caller's own carries no Java exception class.
   */
  private static void assertClientError(final JSONObject json) {
    assertThat(json.getString("error", "")).as("the mistake is the caller's, not the server's").isEqualTo("Message error");
    assertThat(json.has("exception")).as("a client error names no Java exception").isFalse();
  }

  private JSONObject answer(final WebSocketClientHelper client, final String frame) throws Exception {
    final String answer = client.send(frame);
    assertThat(answer).as("the server must answer the frame").isNotNull();
    return new JSONObject(answer);
  }

  private WebSocketClientHelper client() throws Exception {
    return new WebSocketClientHelper(getServerWsUrl("/ws"), "root", DEFAULT_PASSWORD_FOR_TESTS);
  }
}
