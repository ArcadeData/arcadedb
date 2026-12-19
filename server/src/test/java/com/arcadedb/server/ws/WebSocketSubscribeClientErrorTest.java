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

import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.security.ServerSecurity;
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
// Regression: #14608 nor is it accepted through a lenient read, or answered "Unable to parse JSON"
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

  // Regression: #14608 a change type is a JSON string, and changeTypes an array of them
  @Test
  void aChangeTypeThatIsNotAStringOrChangeTypesThatIsNotAnArrayIsAClientError() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      for (final String changeTypes : new String[] { "[[\"create\"]]", "[5]", "[true]", "\"create\"", "7", "{\"create\":true}" }) {
        final JSONObject json = answer(client, "{\"action\":\"subscribe\",\"database\":\"" + getDatabaseName()
            + "\",\"changeTypes\":" + changeTypes + "}");

        assertThat(json.getString("result", "")).as(changeTypes).isEqualTo("error");
        assertClientError(json);
        assertThat(json.getString("detail", "")).as(changeTypes).contains("changeTypes").contains("CREATE");
      }
    }
  }

  @Test
  void changeTypesInAnyCaseAreAccepted() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      final JSONObject json = answer(client, "{\"action\":\"subscribe\",\"database\":\"" + getDatabaseName()
          + "\",\"changeTypes\":[\"create\",\"Update\",\"DELETE\"]}");

      assertThat(json.getString("result", "")).isEqualTo("ok");
    }
  }

  @Test
  void aNullChangeTypesOrTypeStillMeansAll() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      final JSONObject json = answer(client, "{\"action\":\"subscribe\",\"database\":\"" + getDatabaseName()
          + "\",\"type\":null,\"changeTypes\":null}");

      assertThat(json.getString("result", "")).isEqualTo("ok");
    }
  }

  // Regression: #14608 getString turned ["graph"] and 5 into a name, so these frames subscribed
  @Test
  void aDatabaseThatIsNotAStringIsAClientError() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      for (final String database : new String[] { "[\"" + getDatabaseName() + "\"]", "5", "true", "{}" }) {
        final JSONObject json = answer(client, "{\"action\":\"subscribe\",\"database\":" + database + "}");

        assertThat(json.getString("result", "")).as(database).isEqualTo("error");
        assertClientError(json);
        assertThat(json.getString("detail", "")).as(database).contains("'database' must be a string");
      }
    }
  }

  @Test
  void aTypeThatIsNotAStringIsAClientError() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      for (final String type : new String[] { "5", "[\"V1\"]" }) {
        final JSONObject json = answer(client, "{\"action\":\"subscribe\",\"database\":\"" + getDatabaseName()
            + "\",\"type\":" + type + "}");

        assertThat(json.getString("result", "")).as(type).isEqualTo("error");
        assertClientError(json);
        assertThat(json.getString("detail", "")).as(type).contains("'type' must be a string");
      }
    }
  }

  // Regression: #14608 a missing database answered "Unable to parse JSON" and named JSONException
  @Test
  void aMissingDatabaseIsAClientError() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      for (final String frame : new String[] { "{\"action\":\"subscribe\"}", "{\"action\":\"subscribe\",\"database\":null}",
          "{\"action\":\"unsubscribe\"}" }) {
        final JSONObject json = answer(client, frame);

        assertThat(json.getString("result", "")).as(frame).isEqualTo("error");
        assertClientError(json);
        assertThat(json.getString("detail", "")).as(frame).contains("'database' is required");
      }
    }
  }

  @Test
  void anUnsubscribeDatabaseThatIsNotAStringIsAClientError() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      for (final String database : new String[] { "[\"" + getDatabaseName() + "\"]", "5" }) {
        final JSONObject json = answer(client, "{\"action\":\"unsubscribe\",\"database\":" + database + "}");

        assertThat(json.getString("result", "")).as(database).isEqualTo("error");
        assertClientError(json);
        assertThat(json.getString("detail", "")).as(database).contains("'database' must be a string");
      }
    }
  }

  @Test
  void aRefusedFrameLeavesTheConnectionUsable() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      assertThat(answer(client, "{\"action\":\"subscribe\",\"database\":[\"" + getDatabaseName() + "\"]}").getString("result", ""))
          .isEqualTo("error");
      assertThat(answer(client, "{\"action\":\"subscribe\",\"database\":\"" + getDatabaseName() + "\"}").getString("result", ""))
          .isEqualTo("ok");
      assertThat(answer(client, "{\"action\":\"unsubscribe\",\"database\":\"" + getDatabaseName() + "\"}").getString("result", ""))
          .isEqualTo("ok");
    }
  }

  /**
   * The principal is revalidated before the frame is read: a principal that was dropped is told so, and closed, whatever its
   * frame holds. Refusing the frame first would answer "Message error" and leave the connection of a revoked principal open.
   */
  @Test
  void aRevokedPrincipalIsRefusedBeforeItsFrameIsRead() throws Exception {
    final String revoked = "revoked14608";
    final ServerSecurity security = getServer(0).getSecurity();
    if (security.existsUser(revoked))
      security.dropUser(revoked);
    security.createUser(new JSONObject().put("name", revoked).put("password", security.encodePassword(DEFAULT_PASSWORD_FOR_TESTS))
        .put("databases", new JSONObject().put(getDatabaseName(), new JSONArray().put("admin"))));
    try (final WebSocketClientHelper client = new WebSocketClientHelper(getServerWsUrl("/ws"), revoked, DEFAULT_PASSWORD_FOR_TESTS)) {
      security.dropUser(revoked);

      final JSONObject json = answer(client, "{\"action\":\"subscribe\",\"database\":5}");

      assertThat(json.getString("result", "")).isEqualTo("error");
      assertThat(json.getString("error", "")).isEqualTo("Security error");
    } finally {
      if (security.existsUser(revoked))
        security.dropUser(revoked);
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
