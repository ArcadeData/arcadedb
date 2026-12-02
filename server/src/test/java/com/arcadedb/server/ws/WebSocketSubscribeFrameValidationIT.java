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
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A subscribe or unsubscribe frame with a property the protocol does not accept is answered with a {@code Message error} frame that
 * says what is wrong, and subscribes nothing. A change type that is not one answered "Internal error" with the text of the failed
 * {@code Enum.valueOf} (and a NullPointerException for a null item), and {@code database} and {@code type} were read with
 * {@code getString}, which turns a one-element array or a number into a name: {@code "database": ["graph"]} subscribed.
 */
class WebSocketSubscribeFrameValidationIT extends BaseGraphServerTest {

  @Test
  void aChangeTypeThatIsNotOneIsAMessageErrorNotAnInternalError() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      for (final Object changeTypes : new Object[] { new JSONArray().put("bogus"), new JSONArray("[null]"),
          new JSONArray().put(new JSONArray().put("create")), new JSONArray().put(5), "create", 7 }) {
        final JSONObject answer = new JSONObject(client.send(subscribe(getDatabaseName(), null, changeTypes)));

        assertThat(answer.getString("result")).as(String.valueOf(changeTypes)).isEqualTo("error");
        assertThat(answer.getString("error")).as(String.valueOf(changeTypes)).isEqualTo("Message error");
        assertThat(answer.getString("detail")).as(String.valueOf(changeTypes)).contains("changeTypes").contains("CREATE");
        // A client mistake names no exception class
        assertThat(answer.has("exception")).isFalse();
      }
    }
  }

  @Test
  void changeTypesInAnyCaseAreAccepted() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      final JSONObject answer = new JSONObject(
          client.send(subscribe(getDatabaseName(), null, new JSONArray().put("create").put("Update").put("DELETE"))));
      assertThat(answer.getString("result")).isEqualTo("ok");
    }
  }

  @Test
  void databaseAndTypeMustBeStrings() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      final JSONObject arrayDatabase = new JSONObject(
          client.send(subscribe(new JSONArray().put(getDatabaseName()), null, null)));
      assertThat(arrayDatabase.getString("error")).isEqualTo("Message error");
      assertThat(arrayDatabase.getString("detail")).contains("'database' must be a string");

      final JSONObject numberType = new JSONObject(client.send(subscribe(getDatabaseName(), 5, null)));
      assertThat(numberType.getString("error")).isEqualTo("Message error");
      assertThat(numberType.getString("detail")).contains("'type' must be a string");

      final JSONObject missingDatabase = new JSONObject(client.send(new JSONObject().put("action", "subscribe").toString()));
      assertThat(missingDatabase.getString("error")).isEqualTo("Message error");
      assertThat(missingDatabase.getString("detail")).contains("'database' is required");

      final JSONObject unsubscribeNumber = new JSONObject(
          client.send(new JSONObject().put("action", "unsubscribe").put("database", 5).toString()));
      assertThat(unsubscribeNumber.getString("error")).isEqualTo("Message error");
    }
  }

  @Test
  void aRefusedFrameLeavesTheConnectionUsable() throws Exception {
    try (final WebSocketClientHelper client = client()) {
      assertThat(new JSONObject(client.send(subscribe(getDatabaseName(), null, new JSONArray().put("bogus")))).getString("result"))
          .isEqualTo("error");
      assertThat(new JSONObject(client.send(subscribe(getDatabaseName(), null, null))).getString("result")).isEqualTo("ok");
      // Unsubscribing a database that was never subscribed is not an error
      assertThat(new JSONObject(client.send(new JSONObject().put("action", "unsubscribe").put("database", "neverSubscribed")
          .toString())).getString("result")).isEqualTo("ok");
    }
  }

  private WebSocketClientHelper client() throws Exception {
    return new WebSocketClientHelper(getServerWsUrl("/ws"), "root", DEFAULT_PASSWORD_FOR_TESTS);
  }

  private static String subscribe(final Object database, final Object type, final Object changeTypes) {
    final JSONObject message = new JSONObject().put("action", "subscribe").put("database", database);
    if (type != null)
      message.put("type", type);
    if (changeTypes != null)
      message.put("changeTypes", changeTypes);
    return message.toString();
  }
}
